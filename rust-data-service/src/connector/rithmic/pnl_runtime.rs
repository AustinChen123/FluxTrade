use super::{
    codec, config,
    ledger::{self, AccountIdentity, AccountSummarySnapshot, InstrumentPositionSnapshot},
    ledger_runtime::{accept_pnl_event, wait_for_heartbeat, PNL_SNAPSHOT_KEY, SNAPSHOT_TIMEOUT},
    logout_finisher, protocol,
    session::{self, LineStop, LoginParameters, Plant},
    session_registry::{check_latch, Refusal},
    transport::{self, ConnectionEvent, RithmicConnection},
};
use anyhow::{Context, Result};
use chrono::{DateTime, Utc};
use std::collections::{HashSet, VecDeque};
use std::future::Future;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{mpsc as std_mpsc, Arc, Mutex, OnceLock};
use std::thread::{self, JoinHandle};
use std::time::Duration;
use tokio::sync::mpsc;
use tracing::warn;

const RESPONSE_TIMEOUT: Duration = Duration::from_secs(10);
const DROP_JOIN_BOUND: Duration = Duration::from_secs(3);
const RECONNECT_INITIAL: Duration = Duration::from_secs(1);
const RECONNECT_MAX: Duration = Duration::from_secs(30);
const HOURLY_LOGINS: usize = 8;

#[derive(Debug)]
#[allow(dead_code)]
pub(crate) struct PnlPositions {
    pub(crate) account: AccountIdentity,
    pub(crate) positions: Vec<InstrumentPositionSnapshot>,
    pub(crate) account_summary: Option<AccountSummarySnapshot>,
}

type Reply = std_mpsc::SyncSender<Result<PnlPositions>>;

enum Command {
    Position(Reply),
}

pub(crate) struct PnlRuntimeHandle {
    commands: mpsc::Sender<Command>,
    connected: Arc<AtomicBool>,
    stopped: Arc<OnceLock<String>>,
    closed: AtomicBool,
    stop: Arc<LineStop>,
    thread: Option<JoinHandle<()>>,
    done: Mutex<std_mpsc::Receiver<()>>,
}

impl PnlRuntimeHandle {
    #[allow(dead_code)]
    pub(crate) fn start(profile: String, account: AccountIdentity) -> Result<Self> {
        Self::spawn(
            account,
            SNAPSHOT_TIMEOUT,
            move |stop| {
                let profile = profile.clone();
                async move { connect(config::load(&profile, Plant::Pnl)?, stop).await }
            },
            Utc::now,
        )
    }

    fn spawn<C, F, N>(
        account: AccountIdentity,
        timeout: Duration,
        mut connect: C,
        now: N,
    ) -> Result<Self>
    where
        C: FnMut(Arc<LineStop>) -> F + Send + 'static,
        F: Future<Output = Result<RithmicConnection>>,
        N: Fn() -> DateTime<Utc> + Send + 'static,
    {
        let (commands, receiver) = mpsc::channel(8);
        let connected = Arc::new(AtomicBool::new(false));
        let thread_connected = Arc::clone(&connected);
        let stopped = Arc::new(OnceLock::new());
        let thread_stopped = Arc::clone(&stopped);
        let stop = Arc::<LineStop>::default();
        let thread_stop = Arc::clone(&stop);
        let unbuilt = Arc::clone(&stopped);
        let (done_tx, done) = std_mpsc::channel::<()>();
        let thread = thread::Builder::new()
            .name("rithmic-pnl-runtime".to_string())
            .spawn(move || {
                let _done = done_tx;
                let finisher = logout_finisher::global();
                let stop = &thread_stop;
                let line = run(
                    account,
                    timeout,
                    receiver,
                    Arc::clone(&thread_connected),
                    thread_stopped,
                    finisher,
                    move || stop.watch_login(connect(Arc::clone(stop))),
                    now,
                );
                let task = async {
                    tokio::select! {
                        biased;
                        () = stop.end_line() => thread_connected.store(false, Ordering::Release),
                        () = line => {}
                    }
                };
                if let Some(finisher) = finisher {
                    finisher.handle().block_on(task);
                    return;
                }
                match tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                {
                    Ok(runtime) => runtime.block_on(task),
                    Err(error) => {
                        warn!(%error, "Rithmic PNL runtime could not be built");
                        let _ = unbuilt.set(format!("runtime could not be built: {error}"));
                    }
                }
            })
            .context("failed to start Rithmic PNL runtime thread")?;
        Ok(Self {
            commands,
            connected,
            stopped,
            closed: AtomicBool::new(false),
            stop,
            thread: Some(thread),
            done: Mutex::new(done),
        })
    }

    #[allow(dead_code)]
    pub(crate) fn is_connected(&self) -> bool {
        self.connected.load(Ordering::Acquire)
    }

    #[allow(dead_code)]
    pub(crate) fn stopped_reason(&self) -> Option<&str> {
        self.stopped.get().map(String::as_str)
    }

    #[allow(dead_code)]
    pub(crate) fn position(&self, limit: Duration) -> Result<PnlPositions> {
        self.ensure_running()?;
        anyhow::ensure!(
            self.is_connected(),
            "Rithmic PNL session is disconnected; reconnecting"
        );
        let (reply, answer) = std_mpsc::sync_channel(1);
        if self
            .commands
            .blocking_send(Command::Position(reply))
            .is_err()
        {
            self.ensure_running()?;
            anyhow::bail!("Rithmic PNL session stopped");
        }
        match answer.recv_timeout(limit) {
            Ok(result) => result,
            Err(error) => {
                self.ensure_running()?;
                Err(error).context("Rithmic PNL position request got no answer")
            }
        }
    }

    fn ensure_running(&self) -> Result<()> {
        match self.stopped_reason() {
            Some(cause) => anyhow::bail!("Rithmic PNL session stopped for good: {cause}"),
            None => {
                anyhow::ensure!(
                    !self.closed.load(Ordering::Acquire),
                    "Rithmic PNL session was stopped by the caller"
                );
                Ok(())
            }
        }
    }

    #[allow(dead_code)]
    pub(crate) fn stop(&self) {
        self.closed.store(true, Ordering::Release);
        self.stop.ask();
        let done = self.done.lock().unwrap_or_else(|error| error.into_inner());
        if let Err(std_mpsc::RecvTimeoutError::Timeout) = done.recv_timeout(DROP_JOIN_BOUND) {
            warn!(
                bound = ?DROP_JOIN_BOUND,
                "Rithmic PNL runtime did not stop within the bound"
            );
        }
    }

    #[cfg(test)]
    #[allow(dead_code)]
    pub(crate) fn scripted(
        connected: bool,
    ) -> (
        Self,
        impl FnMut() -> Box<dyn std::any::Any + Send> + Send,
        std_mpsc::Sender<()>,
    ) {
        let (commands, mut receiver) = mpsc::channel(8);
        let (done_tx, done) = std_mpsc::channel();
        let stop = Arc::<LineStop>::default();
        let handle = Self {
            commands,
            connected: Arc::new(AtomicBool::new(connected)),
            stopped: Arc::default(),
            closed: AtomicBool::new(false),
            stop: Arc::clone(&stop),
            thread: Some(thread::spawn(|| {})),
            done: Mutex::new(done),
        };
        let next = move || {
            let runtime = tokio::runtime::Builder::new_current_thread().build();
            Box::new(runtime.expect("test runtime").block_on(async {
                tokio::select! {
                    command = receiver.recv() => command,
                    () = stop.end_line() => None,
                }
            })) as Box<dyn std::any::Any + Send>
        };
        (handle, next, done_tx)
    }

    #[cfg(test)]
    #[allow(dead_code)]
    pub(crate) fn failing_for_test(message: &'static str) -> Result<Self> {
        Self::spawn(
            AccountIdentity {
                fcm_id: "FCM".into(),
                ib_id: "IB".into(),
                account_id: "ACCOUNT".into(),
            },
            SNAPSHOT_TIMEOUT,
            move |_| async move { Err(anyhow::anyhow!(message)) },
            || "2026-09-21T16:00:00Z".parse().expect("fixed time"),
        )
    }
}

impl Drop for PnlRuntimeHandle {
    fn drop(&mut self) {
        self.stop();
        if let Some(thread) = self.thread.take().filter(JoinHandle::is_finished) {
            let _ = thread.join();
        }
    }
}

async fn connect(runtime: config::RuntimeConfig, stop: Arc<LineStop>) -> Result<RithmicConnection> {
    let login = runtime
        .login
        .with_hourly_login_cap(HOURLY_LOGINS)
        .with_stop(stop);
    let mut connection = transport::connect_with_maintenance_guard(
        &runtime.url,
        login.clone(),
        RESPONSE_TIMEOUT,
        transport::maintenance_guard(),
    )
    .await
    .map_err(|error| with_latch_path(error, &login))?;
    wait_for_heartbeat(&mut connection, "PNL").await?;
    Ok(connection)
}

fn with_latch_path(error: anyhow::Error, login: &LoginParameters) -> anyhow::Error {
    if session::login_rejection(&error).is_none() {
        return error;
    }
    let Some((dir, _)) = login.session_registry() else {
        return error;
    };
    match check_latch(dir, login.user(), login.system_name()) {
        Err(refusal @ Refusal::LoginRejectedLatched(_)) => error.context(refusal.to_string()),
        _ => error,
    }
}

fn retryable(error: &anyhow::Error) -> bool {
    transport::is_retryable_connection_error(error)
        || session::is_forced_logout(error)
        || matches!(
            error
                .chain()
                .find_map(|source| source.downcast_ref::<Refusal>()),
            Some(
                Refusal::LoginQuotaExhausted
                    | Refusal::PlantCapReached { .. }
                    | Refusal::SameProfilePlantLive
                    | Refusal::RegistryUnavailable(_)
            )
        )
}

fn refused_answer(payload: &[u8], key: &str) -> Result<Option<String>> {
    if codec::template_id(payload)? != 403 {
        return Ok(None);
    }
    let response: protocol::ResponsePnLPositionSnapshot = codec::decode(payload)?;
    if response.user_msg.first().map(String::as_str) != Some(key) {
        return Ok(None);
    }
    Ok(response
        .rp_code
        .first()
        .filter(|code| *code != "0")
        .cloned())
}

async fn refuse_for(commands: &mut mpsc::Receiver<Command>, delay: Duration) -> bool {
    let sleep = tokio::time::sleep(delay);
    tokio::pin!(sleep);
    loop {
        tokio::select! {
            () = &mut sleep => return false,
            command = commands.recv() => match command {
                Some(Command::Position(reply)) => {
                    let _ = reply.send(Err(anyhow::anyhow!(
                        "Rithmic PNL session is reconnecting; ask again"
                    )));
                }
                None => return true,
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn run<C, F, N>(
    account: AccountIdentity,
    timeout: Duration,
    mut commands: mpsc::Receiver<Command>,
    connected: Arc<AtomicBool>,
    stopped: Arc<OnceLock<String>>,
    finisher: Option<&'static logout_finisher::Finisher>,
    mut connect: C,
    now: N,
) where
    C: FnMut() -> F,
    F: Future<Output = Result<RithmicConnection>>,
    N: Fn() -> DateTime<Utc>,
{
    let mut backoff = RECONNECT_INITIAL;
    loop {
        if let Some(delay) = transport::maintenance_retry_delay(now()) {
            if refuse_for(&mut commands, delay).await {
                return;
            }
            continue;
        }
        match connect().await {
            Ok(mut connection) => {
                connected.store(true, Ordering::Release);
                let mut questions = VecDeque::new();
                let mut heartbeats = 0;
                let ended = serve(
                    &mut connection,
                    &account,
                    timeout,
                    &mut commands,
                    &mut questions,
                    &mut heartbeats,
                    &now,
                )
                .await;
                connected.store(false, Ordering::Release);
                let Err(error) = ended else {
                    let logging_out = connection.send_logout(transport::LOGOUT_BUDGET).await;
                    if let Some(finisher) = finisher {
                        finisher.spawn_tracked(async move {
                            logging_out.finish().await;
                        });
                    } else {
                        logging_out.finish().await;
                    }
                    return;
                };
                warn!(%error, "Rithmic PNL line dropped");
                for reply in questions {
                    let _ = reply.send(Err(anyhow::anyhow!(
                        "Rithmic PNL line dropped; ask again: {error:#}"
                    )));
                }
                connection.close(transport::LOGOUT_BUDGET).await;
                if transport::heartbeat_establishes_stability(heartbeats) {
                    backoff = RECONNECT_INITIAL;
                }
            }
            Err(error) if retryable(&error) => {
                warn!(%error, "Rithmic PNL connect failed; retrying");
            }
            Err(error) => {
                warn!(%error, "Rithmic PNL connect failed fatally; stopping the PNL session");
                let _ = stopped.set(format!("{error:#}"));
                return;
            }
        }
        if refuse_for(&mut commands, backoff).await {
            return;
        }
        backoff = backoff.saturating_mul(2).min(RECONNECT_MAX);
    }
}

async fn serve<N>(
    connection: &mut RithmicConnection,
    account: &AccountIdentity,
    timeout: Duration,
    commands: &mut mpsc::Receiver<Command>,
    questions: &mut VecDeque<Reply>,
    heartbeats: &mut u32,
    now: &N,
) -> Result<()>
where
    N: Fn() -> DateTime<Utc>,
{
    let maintenance = || transport::maintenance_active(now());
    let mut asked: Option<(tokio::time::Instant, String)> = None;
    let mut asked_count = 0_u64;
    let mut positions = Vec::new();
    let mut instruments = HashSet::new();
    let mut account_summary = None;
    loop {
        if asked.is_none() && !questions.is_empty() {
            asked_count += 1;
            let key = format!("{PNL_SNAPSHOT_KEY}-{asked_count}");
            let request = ledger::pnl_position_snapshot_request(&key, account)?;
            connection.send_payload(request).await?;
            asked = Some((tokio::time::Instant::now() + timeout, key));
        }
        tokio::select! {
            command = commands.recv() => match command {
                Some(Command::Position(reply)) => questions.push_back(reply),
                None => return Ok(()),
            },
            event = connection.next_event_guarded(maintenance) => match event? {
                ConnectionEvent::HeartbeatConfirmed => *heartbeats = heartbeats.saturating_add(1),
                ConnectionEvent::Payload(payload) => {
                    if let Some((_, key)) = asked.as_ref() {
                        let outcome = if let Some(code) = refused_answer(&payload, key)? {
                            positions.clear();
                            account_summary = None;
                            Err(anyhow::anyhow!(
                                "Rithmic PNL position request refused with code {code}"
                            ))
                        } else if accept_pnl_event(
                            &mut positions,
                            &mut instruments,
                            &mut account_summary,
                            ledger::decode_pnl_snapshot_event(&payload, key, account)?,
                        )? {
                            Ok(PnlPositions {
                                account: account.clone(),
                                positions: std::mem::take(&mut positions),
                                account_summary: account_summary.take(),
                            })
                        } else {
                            continue;
                        };
                        asked = None;
                        instruments.clear();
                        if let Some(reply) = questions.pop_front() {
                            let _ = reply.send(outcome);
                        }
                    }
                }
            },
            () = tokio::time::sleep_until(asked.as_ref().map_or_else(tokio::time::Instant::now, |asked| asked.0)),
                if asked.is_some() => anyhow::bail!("Rithmic PnL snapshot timed out"),
        }
    }
}

#[cfg(test)]
#[path = "pnl_runtime/tests.rs"]
mod tests;

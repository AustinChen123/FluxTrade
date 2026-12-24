use super::{
    codec, config,
    ledger::{self, AccountIdentity, AccountSummarySnapshot, InstrumentPositionSnapshot},
    ledger_runtime::{accept_pnl_event, wait_for_heartbeat, PNL_SNAPSHOT_KEY, SNAPSHOT_TIMEOUT},
    logout_finisher, protocol,
    session::{self, Plant},
    session_registry::Refusal,
    transport::{self, ConnectionEvent, RithmicConnection},
};
use anyhow::{Context, Result};
use chrono::{DateTime, Utc};
use std::collections::{HashSet, VecDeque};
use std::future::Future;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{mpsc as std_mpsc, Arc, Mutex};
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
    Shutdown,
}

pub(crate) struct PnlRuntimeHandle {
    commands: mpsc::Sender<Command>,
    connected: Arc<AtomicBool>,
    timeout: Duration,
    thread: Option<JoinHandle<()>>,
    done: Mutex<std_mpsc::Receiver<()>>,
}

impl PnlRuntimeHandle {
    #[allow(dead_code)]
    pub(crate) fn start(profile: String, account: AccountIdentity) -> Result<Self> {
        Self::spawn(
            account,
            SNAPSHOT_TIMEOUT,
            move || {
                let profile = profile.clone();
                async move { connect(config::load(&profile, Plant::Pnl)?).await }
            },
            Utc::now,
        )
    }

    fn spawn<C, F, N>(
        account: AccountIdentity,
        timeout: Duration,
        connect: C,
        now: N,
    ) -> Result<Self>
    where
        C: FnMut() -> F + Send + 'static,
        F: Future<Output = Result<RithmicConnection>>,
        N: Fn() -> DateTime<Utc> + Send + 'static,
    {
        let (commands, receiver) = mpsc::channel(8);
        let connected = Arc::new(AtomicBool::new(false));
        let thread_connected = Arc::clone(&connected);
        let (done_tx, done) = std_mpsc::channel::<()>();
        let thread = thread::Builder::new()
            .name("rithmic-pnl-runtime".to_string())
            .spawn(move || {
                let _done = done_tx;
                let finisher = logout_finisher::global();
                let task = run(
                    account,
                    timeout,
                    receiver,
                    thread_connected,
                    finisher,
                    connect,
                    now,
                );
                if let Some(finisher) = finisher {
                    finisher.handle().block_on(task);
                    return;
                }
                match tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                {
                    Ok(runtime) => runtime.block_on(task),
                    Err(error) => warn!(%error, "Rithmic PNL runtime could not be built"),
                }
            })
            .context("failed to start Rithmic PNL runtime thread")?;
        Ok(Self {
            commands,
            connected,
            timeout,
            thread: Some(thread),
            done: Mutex::new(done),
        })
    }

    #[allow(dead_code)]
    pub(crate) fn is_connected(&self) -> bool {
        self.connected.load(Ordering::Acquire)
    }

    #[allow(dead_code)]
    pub(crate) fn position(&self) -> Result<PnlPositions> {
        anyhow::ensure!(self.is_connected(), "Rithmic PNL session is disconnected");
        let (reply, answer) = std_mpsc::sync_channel(1);
        self.commands
            .blocking_send(Command::Position(reply))
            .map_err(|_| anyhow::anyhow!("Rithmic PNL session stopped"))?;
        answer
            .recv_timeout(self.timeout)
            .context("Rithmic PNL position request got no answer")?
    }
}

impl Drop for PnlRuntimeHandle {
    fn drop(&mut self) {
        let _ = self.commands.try_send(Command::Shutdown);
        if let Some(thread) = self.thread.take() {
            let done = self
                .done
                .get_mut()
                .unwrap_or_else(|error| error.into_inner());
            match done.recv_timeout(DROP_JOIN_BOUND) {
                Err(std_mpsc::RecvTimeoutError::Timeout) => warn!(
                    bound = ?DROP_JOIN_BOUND,
                    "Rithmic PNL runtime did not stop within the bound; detaching its thread"
                ),
                _ => {
                    let _ = thread.join();
                }
            }
        }
    }
}

async fn connect(runtime: config::RuntimeConfig) -> Result<RithmicConnection> {
    let mut connection = transport::connect_with_maintenance_guard(
        &runtime.url,
        runtime.login.with_hourly_login_cap(HOURLY_LOGINS),
        RESPONSE_TIMEOUT,
        transport::maintenance_guard(),
    )
    .await?;
    wait_for_heartbeat(&mut connection, "PNL").await?;
    Ok(connection)
}

fn retryable(error: &anyhow::Error) -> bool {
    transport::is_retryable_connection_error(error)
        || session::failure_diagnostics(error).0 == "forced_logout"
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

fn refused_answer(payload: &[u8]) -> Result<Option<String>> {
    if codec::template_id(payload)? != 403 {
        return Ok(None);
    }
    let response: protocol::ResponsePnLPositionSnapshot = codec::decode(payload)?;
    if response.user_msg.first().map(String::as_str) != Some(PNL_SNAPSHOT_KEY) {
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
                Some(Command::Shutdown) | None => return true,
            }
        }
    }
}

async fn run<C, F, N>(
    account: AccountIdentity,
    timeout: Duration,
    mut commands: mpsc::Receiver<Command>,
    connected: Arc<AtomicBool>,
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
    let mut asked = None;
    let mut positions = Vec::new();
    let mut instruments = HashSet::new();
    let mut account_summary = None;
    loop {
        if asked.is_none() && !questions.is_empty() {
            let request = ledger::pnl_position_snapshot_request(PNL_SNAPSHOT_KEY, account)?;
            connection.send_payload(request).await?;
            asked = Some(tokio::time::Instant::now() + timeout);
        }
        tokio::select! {
            command = commands.recv() => match command {
                Some(Command::Position(reply)) => questions.push_back(reply),
                Some(Command::Shutdown) | None => return Ok(()),
            },
            event = connection.next_event_guarded(maintenance) => match event? {
                ConnectionEvent::HeartbeatConfirmed => *heartbeats = heartbeats.saturating_add(1),
                ConnectionEvent::Payload(payload) => {
                    if asked.is_some() {
                        let outcome = if let Some(code) = refused_answer(&payload)? {
                            positions.clear();
                            account_summary = None;
                            Err(anyhow::anyhow!(
                                "Rithmic PNL position request refused with code {code}"
                            ))
                        } else if accept_pnl_event(
                            &mut positions,
                            &mut instruments,
                            &mut account_summary,
                            ledger::decode_pnl_snapshot_event(&payload, PNL_SNAPSHOT_KEY, account)?,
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
            () = tokio::time::sleep_until(asked.unwrap_or_else(tokio::time::Instant::now)),
                if asked.is_some() => anyhow::bail!("Rithmic PnL snapshot timed out"),
        }
    }
}

#[cfg(test)]
#[path = "pnl_runtime/tests.rs"]
mod tests;

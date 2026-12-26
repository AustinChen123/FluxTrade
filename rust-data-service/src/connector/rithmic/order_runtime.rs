use super::{
    ledger::{AccountIdentity, OrderSnapshot, UserType},
    ledger_runtime::{FillWindow, OrderStage},
    logout_finisher,
    order::{self, TradeRoute},
    order_command::{BracketOrder, ExitPosition, NewOrder, OrderAck, ProtectionModification},
    order_dispatch::{begin_command, reject_command, Command, Reply},
    order_event::{self, OrderEvent},
    order_pending::{self, fail_pending, pending_expired, Pending},
    order_session::{connect_and_prepare, is_retried},
    profile_lock::ProfileLease,
    session::{is_forced_logout, LineState, LineStop},
    transport::{
        self, heartbeat_establishes_stability, is_retryable_connection_error, maintenance_active,
        maintenance_retry_delay, ConnectionEvent, RithmicConnection,
    },
};
use anyhow::{bail, ensure, Context, Result};
use chrono::Utc;
use std::{
    collections::VecDeque,
    future::Future,
    sync::{
        atomic::{AtomicBool, AtomicU64, Ordering},
        mpsc as std_mpsc, Arc, Mutex,
    },
    thread::{self, JoinHandle},
    time::{Duration, Instant},
};
use tokio::sync::mpsc;
use tracing::warn;

#[cfg(test)]
use super::order_command;
#[cfg(test)]
use super::order_dispatch::select_trade_route;
#[cfg(test)]
use super::order_pending::{
    complete_lookup, complete_or_restore_cancel, update_pending_from_event,
    update_pending_from_snapshot, SubmitKind,
};
#[cfg(test)]
use super::order_session::{
    connect_and_prepare_runtime, connect_and_prepare_runtime_with_capture, failed_start_state,
    retryable_order_session_failure, SUBSCRIBE_KEY, TRADE_ROUTES_KEY,
};

const STARTUP_TIMEOUT: Duration = Duration::from_secs(45);
const COMMAND_TIMEOUT: Duration = Duration::from_secs(30);
// LOGOUT_BUDGET (2 s) + 1 s.
const DROP_JOIN_BOUND: Duration = Duration::from_secs(3);
const RECONNECT_INITIAL: Duration = Duration::from_secs(1);
const RECONNECT_MAX: Duration = Duration::from_secs(30);
const MAINTENANCE_UNKNOWN: &str =
    "Rithmic order runtime paused for maintenance; result is ambiguous";
pub(crate) const UNDECODABLE_MESSAGE: &str = "Rithmic order message could not be decoded";

pub(crate) struct OrderRuntimeHandle {
    commands: mpsc::Sender<Command>,
    events: Mutex<std_mpsc::Receiver<Result<OrderEvent>>>,
    connected: Arc<AtomicBool>,
    // Monotonic counter incremented on every successful (re)connect. Lets the
    // Python owned-order recovery detect a reconnect without missing a fast
    // disconnect/reconnect flap the way a momentary `connected` bool would.
    generation: Arc<AtomicU64>,
    stop: Arc<LineStop>,
    thread: Option<JoinHandle<()>>,
    done: Mutex<std_mpsc::Receiver<()>>,
    command_timeout: Duration,
}

fn spawn_runtime_thread(
    body: impl FnOnce() + Send + 'static,
) -> std::io::Result<(JoinHandle<()>, std_mpsc::Receiver<()>)> {
    let (done_tx, done_rx) = std_mpsc::channel::<()>();
    let thread = thread::Builder::new()
        .name("rithmic-order-runtime".to_string())
        .spawn(move || {
            let _done = done_tx;
            body();
        })?;
    Ok((thread, done_rx))
}

impl OrderRuntimeHandle {
    pub(crate) fn start(profile: String, account_id: Option<String>) -> Result<Self> {
        let lease = ProfileLease::acquire(&profile)?;
        Self::spawn(
            lease,
            move |stop| {
                let profile = profile.clone();
                let account_id = account_id.clone();
                async move { connect_and_prepare(&profile, account_id.as_deref(), stop).await }
            },
            Utc::now,
            STARTUP_TIMEOUT,
        )
    }

    fn spawn<C, F, N>(
        lease: ProfileLease,
        mut connect: C,
        now: N,
        startup_timeout: Duration,
    ) -> Result<Self>
    where
        C: FnMut(Arc<LineStop>) -> F + Send + 'static,
        F: Future<
            Output = Result<(
                RithmicConnection,
                AccountIdentity,
                UserType,
                Vec<TradeRoute>,
            )>,
        >,
        N: Fn() -> chrono::DateTime<Utc> + Send + 'static,
    {
        let (command_tx, command_rx) = mpsc::channel(8);
        let (event_tx, event_rx) = std_mpsc::channel();
        let (ready_tx, ready_rx) = std_mpsc::sync_channel(1);
        let connected = Arc::new(AtomicBool::new(false));
        let thread_connected = Arc::clone(&connected);
        let generation = Arc::new(AtomicU64::new(0));
        let thread_generation = Arc::clone(&generation);
        let stop = Arc::<LineStop>::default();
        let thread_stop = Arc::clone(&stop);
        let (thread, done) = spawn_runtime_thread(move || {
            let build_error = ready_tx.clone();
            let stop = &thread_stop;
            let task = |finisher| async move {
                let line = run_with_connector(
                    lease,
                    command_rx,
                    event_tx,
                    Arc::clone(&thread_connected),
                    thread_generation,
                    ready_tx,
                    finisher,
                    Arc::clone(stop),
                    move || stop.watch_login(connect(Arc::clone(stop)), is_retried),
                    now,
                );
                tokio::select! {
                    biased;
                    () = stop.end_line() => thread_connected.store(false, Ordering::Release),
                    () = line => {}
                }
            };
            // Sockets bind to the runtime that creates them, so a handed-off logout can finish there.
            if let Some(finisher) = logout_finisher::global() {
                finisher.handle().block_on(task(Some(finisher)));
                return;
            }
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build();
            match runtime {
                Ok(runtime) => runtime.block_on(task(None)),
                Err(error) => {
                    let _ = build_error.send(Err(error.into()));
                }
            }
        })
        .context("failed to start Rithmic order runtime thread")?;

        match ready_rx.recv_timeout(startup_timeout) {
            Ok(Ok(())) => {}
            Ok(Err(error)) => {
                let _ = thread.join();
                return Err(error);
            }
            Err(error) => {
                let _ = command_tx.blocking_send(Command::Shutdown);
                stop.ask();
                let _ = thread.join();
                return Err(error).context("Rithmic order runtime startup timed out");
            }
        }
        Ok(Self {
            commands: command_tx,
            events: Mutex::new(event_rx),
            connected,
            generation,
            stop,
            thread: Some(thread),
            done: Mutex::new(done),
            command_timeout: COMMAND_TIMEOUT,
        })
    }

    pub(crate) fn is_connected(&self) -> bool {
        self.connected.load(Ordering::Acquire)
    }

    /// Number of successful (re)connects so far. A strictly increasing value
    /// between two observations means the session reconnected in between.
    pub(crate) fn connection_generation(&self) -> u64 {
        self.generation.load(Ordering::Acquire)
    }

    pub(crate) fn line_state(&self) -> Option<LineState> {
        self.stop.state()
    }

    pub(crate) fn stop(&self) {
        self.stop.ask();
        let done = self.done.lock().unwrap_or_else(|error| error.into_inner());
        if let Err(std_mpsc::RecvTimeoutError::Timeout) = done.recv_timeout(DROP_JOIN_BOUND) {
            warn!(bound = ?DROP_JOIN_BOUND, "Rithmic order runtime did not stop within the bound");
        }
    }

    pub(crate) fn resume_submissions(&self, generation: u64, sequence: u64) -> Result<bool> {
        self.request(|_, reply| Command::ResumeSubmissions {
            generation,
            sequence,
            reply,
        })
    }

    pub(crate) fn submit(&self, order: NewOrder) -> Result<OrderAck> {
        self.request(|deadline, reply| Command::Submit {
            order,
            close: false,
            deadline,
            reply,
        })
    }

    pub(crate) fn submit_bracket(&self, order: BracketOrder) -> Result<OrderAck> {
        self.request(|deadline, reply| Command::SubmitBracket {
            order,
            deadline,
            reply,
        })
    }

    pub(crate) fn modify(&self, modification: ProtectionModification) -> Result<()> {
        self.request(|deadline, reply| Command::Modify {
            modification,
            deadline,
            reply,
        })
    }

    pub(crate) fn cancel(&self, basket_id: String) -> Result<()> {
        self.request(|deadline, reply| Command::Cancel {
            basket_id,
            deadline,
            reply,
        })
    }

    pub(crate) fn exit_position(&self, position: ExitPosition) -> Result<()> {
        self.request(|deadline, reply| Command::ExitPosition {
            position,
            deadline,
            reply,
        })
    }

    pub(crate) fn lookup(
        &self,
        client_order_id: String,
        exchange: String,
        symbol: String,
    ) -> Result<Vec<OrderSnapshot>> {
        self.request(|deadline, reply| Command::Lookup {
            client_order_id,
            exchange,
            symbol,
            deadline,
            reply,
        })
    }

    /// D11-D2b2: the ORDER half of a ledger snapshot over this runtime's own connection.
    pub(crate) fn ledger_snapshot(
        &self,
        account_id: Option<String>,
        fills: Option<FillWindow>,
        limit: Option<Duration>,
    ) -> Result<(OrderStage, u64)> {
        let answer = self.begin_request(|deadline, reply| Command::Snapshot {
            account_id,
            fills,
            deadline,
            reply,
        })?;
        match limit {
            None => answer.recv().context("Rithmic order runtime stopped")?,
            Some(limit) => answer
                .recv_timeout(limit)
                .context("Rithmic ledger snapshot got no answer")?,
        }
    }

    pub(crate) fn try_next_event(&self) -> Result<Option<OrderEvent>> {
        let events = self
            .events
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        match events.try_recv() {
            Ok(event) => event.map(Some),
            Err(std_mpsc::TryRecvError::Empty) => Ok(None),
            Err(std_mpsc::TryRecvError::Disconnected) => {
                bail!("Rithmic order event stream disconnected")
            }
        }
    }

    fn request<T>(&self, command: impl FnOnce(Instant, Reply<T>) -> Command) -> Result<T> {
        self.begin_request(command)?
            .recv_timeout(self.command_timeout)
            .map_err(|error| {
                let message = match error {
                    std_mpsc::RecvTimeoutError::Timeout => "Rithmic order command timed out",
                    std_mpsc::RecvTimeoutError::Disconnected => "Rithmic order runtime stopped",
                };
                anyhow::Error::new(error).context(message)
            })?
    }

    fn begin_request<T>(
        &self,
        command: impl FnOnce(Instant, Reply<T>) -> Command,
    ) -> Result<std_mpsc::Receiver<Result<T>>> {
        ensure!(self.is_connected(), "Rithmic order runtime is disconnected");
        let deadline = Instant::now() + self.command_timeout;
        let (reply_tx, reply_rx) = std_mpsc::sync_channel(1);
        self.commands
            .blocking_send(command(deadline, reply_tx))
            .map_err(|_| anyhow::anyhow!("Rithmic order runtime stopped"))?;
        ensure!(!self.commands.is_closed(), "Rithmic order runtime stopped");
        Ok(reply_rx)
    }
}

#[cfg(test)]
pub(crate) type ScriptedCommands =
    Box<dyn FnMut(Vec<OrderSnapshot>) -> Box<dyn std::any::Any + Send> + Send>;

#[cfg(test)]
pub(crate) struct ScriptedSnapshot {
    pub(crate) fill_window: Option<(i32, i32)>,
    _command: Command,
}

#[cfg(test)]
impl OrderRuntimeHandle {
    pub(crate) fn scripted(command_timeout: Duration) -> (Self, ScriptedCommands) {
        let (commands, mut receiver) = mpsc::channel(8);
        let (running, done) = std_mpsc::channel();
        let handle = Self {
            commands,
            events: Mutex::new(std_mpsc::channel().1),
            connected: Arc::new(AtomicBool::new(true)),
            generation: Arc::default(),
            stop: Arc::default(),
            thread: None,
            done: Mutex::new(done),
            command_timeout,
        };
        let next = move |attempts| {
            let _: &std_mpsc::Sender<()> = &running;
            match receiver.blocking_recv() {
                Some(Command::Lookup { reply, .. }) => {
                    let _ = reply.send(Ok(attempts));
                    Box::new(()) as Box<dyn std::any::Any + Send>
                }
                Some(command) => match &command {
                    Command::Snapshot { fills, .. } => Box::new(ScriptedSnapshot {
                        fill_window: fills
                            .as_ref()
                            .map(|fills| (fills.start_index, fills.finish_index)),
                        _command: command,
                    })
                        as Box<dyn std::any::Any + Send>,
                    _ => Box::new(command),
                },
                None => Box::new(()),
            }
        };
        (handle, Box::new(next))
    }
}

impl Drop for OrderRuntimeHandle {
    fn drop(&mut self) {
        // Never block or panic while requesting shutdown from Drop.
        let _ = self.commands.try_send(Command::Shutdown);
        self.stop.ask();
        if let Some(thread) = self.thread.take() {
            let done = self
                .done
                .get_mut()
                .unwrap_or_else(|error| error.into_inner());
            match done.recv_timeout(DROP_JOIN_BOUND) {
                Err(std_mpsc::RecvTimeoutError::Timeout) => warn!(
                    bound = ?DROP_JOIN_BOUND,
                    "Rithmic order runtime did not stop within the bound; detaching its thread (its session counts as residual if the process exits first)"
                ),
                _ => {
                    let _ = thread.join();
                }
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn run_with_connector<C, F, N>(
    _lease: ProfileLease,
    mut commands: mpsc::Receiver<Command>,
    events: std_mpsc::Sender<Result<OrderEvent>>,
    connected: Arc<AtomicBool>,
    generation: Arc<AtomicU64>,
    ready: Reply<()>,
    finisher: Option<&'static logout_finisher::Finisher>,
    line: Arc<LineStop>,
    mut connect: C,
    maintenance_now: N,
) where
    C: FnMut() -> F,
    F: Future<
        Output = Result<(
            RithmicConnection,
            AccountIdentity,
            UserType,
            Vec<TradeRoute>,
        )>,
    >,
    N: Fn() -> chrono::DateTime<Utc>,
{
    let mut ready = Some(ready);
    let event_sequence = AtomicU64::new(0);
    let mut backoff = RECONNECT_INITIAL;
    loop {
        if let Some(delay) = maintenance_retry_delay(maintenance_now()) {
            connected.store(false, Ordering::Release);
            if let Some(ready) = ready.take() {
                let _ = ready.send(Ok(()));
            }
            tokio::select! {
                () = tokio::time::sleep(delay) => {}
                command = commands.recv() => match command {
                    Some(Command::Shutdown) | None => return,
                    Some(command) => reject_command(
                        command,
                        "Rithmic order runtime is paused for maintenance",
                    ),
                }
            }
            continue;
        }
        match connect().await {
            Ok((mut connection, account, user_type, routes)) => {
                connected.store(true, Ordering::Release);
                let ready_pending = ready.is_some();
                let previous_generation = generation.fetch_add(1, Ordering::Release);
                let submissions_allowed =
                    submissions_allowed_for_connection(ready_pending, previous_generation);
                if let Some(ready) = ready.take() {
                    let _ = ready.send(Ok(()));
                }
                let connected_exit = run_connected(
                    &mut connection,
                    &account,
                    user_type,
                    &routes,
                    &mut commands,
                    &events,
                    ConnectedPolicy {
                        submissions_allowed,
                        maintenance_now: &maintenance_now,
                        generation: &generation,
                        event_sequence: &event_sequence,
                        line: &line,
                    },
                )
                .await;
                connected.store(false, Ordering::Release);
                if matches!(connected_exit, ConnectedExit::Shutdown) {
                    // G-1: the finisher waits for ResponseLogout, so the lease is released now.
                    let logging_out = connection.send_logout(transport::LOGOUT_BUDGET).await;
                    if let Some(finisher) = finisher {
                        finisher.spawn_tracked(async move {
                            logging_out.finish().await;
                        });
                    } else {
                        logging_out.finish().await;
                    }
                    return;
                }
                connection.close(transport::LOGOUT_BUDGET).await;
                match connected_exit {
                    ConnectedExit::Shutdown => {
                        return;
                    }
                    ConnectedExit::Maintenance => {}
                    ConnectedExit::Retry { connection_stable } => {
                        if connection_stable {
                            backoff = RECONNECT_INITIAL;
                        }
                    }
                }
            }
            Err(error) => {
                connected.store(false, Ordering::Release);
                if !is_retried(&error) {
                    warn!(%error, "Rithmic order runtime preparation failed fatally; stopping runtime");
                    if let Some(ready) = ready.take() {
                        let _ = ready.send(Err(error));
                    } else {
                        let _ = events.send(Err(error));
                    }
                    return;
                }
                warn!(%error, "Rithmic order runtime disconnected; reconnecting");
                if let Some(ready) = ready.take() {
                    let _ = ready.send(Ok(()));
                }
            }
        }

        tokio::select! {
            () = tokio::time::sleep(backoff) => {}
            command = commands.recv() => {
                match command {
                    Some(Command::Shutdown) | None => return,
                    Some(command) => reject_command(command, "Rithmic order runtime is reconnecting"),
                }
            }
        }
        backoff = backoff.saturating_mul(2).min(RECONNECT_MAX);
    }
}

fn submissions_allowed_for_connection(ready_pending: bool, previous_generation: u64) -> bool {
    ready_pending && previous_generation == 0
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ConnectedExit {
    Shutdown,
    Retry { connection_stable: bool },
    Maintenance,
}

fn retry_exit(heartbeat_confirmations: u32) -> ConnectedExit {
    ConnectedExit::Retry {
        connection_stable: heartbeat_establishes_stability(heartbeat_confirmations),
    }
}

struct ConnectedPolicy<'a, N> {
    submissions_allowed: bool,
    maintenance_now: &'a N,
    generation: &'a AtomicU64,
    event_sequence: &'a AtomicU64,
    line: &'a LineStop,
}

async fn run_connected<N>(
    connection: &mut RithmicConnection,
    account: &AccountIdentity,
    user_type: UserType,
    routes: &[TradeRoute],
    commands: &mut mpsc::Receiver<Command>,
    events: &std_mpsc::Sender<Result<OrderEvent>>,
    mut policy: ConnectedPolicy<'_, N>,
) -> ConnectedExit
where
    N: Fn() -> chrono::DateTime<Utc>,
{
    let sequence = AtomicU64::new(1);
    let mut in_flight = InFlight::default();
    let mut lists = list_queue::ListQueue::default();
    let mut heartbeat_confirmations = 0_u32;
    let mut unreadable_at = 0;
    let mut expiry = tokio::time::interval(Duration::from_millis(100));
    expiry.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let maintenance = || maintenance_active((policy.maintenance_now)());
    loop {
        if maintenance_active((policy.maintenance_now)()) {
            in_flight.fail(MAINTENANCE_UNKNOWN);
            return ConnectedExit::Maintenance;
        }
        tokio::select! {
            command = commands.recv() => match command {
                Some(Command::Shutdown) | None => {
                    in_flight.fail("Rithmic order runtime stopped");
                    return ConnectedExit::Shutdown;
                }
                Some(command) => {
                    if maintenance_active((policy.maintenance_now)()) {
                        reject_command(command, "Rithmic order runtime entered maintenance");
                        in_flight.fail(MAINTENANCE_UNKNOWN);
                        return ConnectedExit::Maintenance;
                    }
                    if let Command::ResumeSubmissions { generation, sequence, reply } = command {
                        let current = generation == policy.generation.load(Ordering::Acquire)
                            && sequence >= unreadable_at;
                        policy.submissions_allowed |= current;
                        let _ = reply.send(Ok(current));
                        continue;
                    }
                    if !policy.submissions_allowed && command.is_submission() {
                        reject_command(
                            command,
                            "Rithmic order submission is blocked until reconciliation",
                        );
                        continue;
                    }
                    if let Command::Snapshot { account_id, fills, deadline, reply } = command {
                        let limit = deadline.saturating_duration_since(Instant::now());
                        in_flight.waiting.push_back((account_id, fills, deadline, limit, reply));
                        in_flight.start_stage();
                        continue;
                    }
                    match begin_command(
                        connection,
                        account,
                        user_type,
                        routes,
                        &sequence,
                        command,
                    )
                    .await
                    {
                        Ok(Some(next)) => {
                            if let order_pending::Pending::Lookup { request_key, .. } = &next {
                                lists.sent_lookup(request_key);
                            }
                            in_flight.pending.push(next);
                        }
                        Ok(None) => {}
                        Err(error) => {
                            return write_failure(error, heartbeat_confirmations, &mut in_flight);
                        }
                    }
                }
            },
            step = list_queue::next_step(in_flight.stage.as_mut()), if in_flight.stage.is_some() => {
                match step {
                    list_queue::Step::Send(payload) => {
                        let sent = match lists.sent_stage(&payload) {
                            Ok(asks_order_list) => {
                                if let Some(stage) = in_flight.stage.as_mut() {
                                    stage.deadline = Instant::now() + stage.limit;
                                    if asks_order_list {
                                        stage.event_sequence = policy.event_sequence.load(Ordering::Acquire);
                                    }
                                }
                                connection.send_payload(payload).await
                            }
                            Err(error) => Err(error),
                        };
                        if let Err(error) = sent {
                            return write_failure(error, heartbeat_confirmations, &mut in_flight);
                        }
                    }
                    list_queue::Step::Done(result) => {
                        let silent = matches!(&result, Err(error) if error.chain().any(|cause| cause.is::<tokio::time::error::Elapsed>()));
                        if let Some(stage) = in_flight.stage.take() {
                            let sequence = stage.event_sequence;
                            let _ = stage.reply.send(result.map(|result| (result, sequence)));
                        }
                        lists.stage_ended();
                        if silent {
                            in_flight.fail("Rithmic order command result is ambiguous");
                            return retry_exit(heartbeat_confirmations);
                        }
                        in_flight.start_stage();
                    }
                }
            },
            event = connection.next_event_guarded(maintenance) => {
                let handled = match event {
                    Ok(ConnectionEvent::HeartbeatConfirmed) => {
                        heartbeat_confirmations = heartbeat_confirmations.saturating_add(1);
                        Ok(())
                    }
                    Ok(ConnectionEvent::Payload(payload)) => {
                        lists.handle(payload, account, &mut in_flight, policy.event_sequence, events)
                    }
                    Err(error) if transport::is_undecodable_message(&error) => {
                        lists.unreadable(Vec::new(), in_flight.stage.as_ref());
                        Err(error)
                    }
                    Err(error) => {
                        return read_failure(error, maintenance(), heartbeat_confirmations, &mut in_flight, events, policy.line);
                    }
                };
                if let Err(error) = handled {
                    warn!(%error, "undecodable Rithmic order message; entries stopped until reconciliation");
                    policy.submissions_allowed = false;
                    unreadable_at = policy.event_sequence.fetch_add(1, Ordering::AcqRel) + 1;
                    if events.send(Err(error.context(UNDECODABLE_MESSAGE))).is_err() {
                        in_flight.fail("Rithmic order command result is ambiguous");
                        return ConnectedExit::Shutdown;
                    }
                }
            },
            _ = expiry.tick(), if !in_flight.pending.is_empty() => {
                if let Some(exit) = expired_exit(&mut in_flight, heartbeat_confirmations, policy.generation) {
                    return exit;
                }
            },
        }
    }
}

type Waiting = (
    Option<String>,
    Option<FillWindow>,
    Instant,
    Duration,
    Reply<(OrderStage, u64)>,
);

#[derive(Default)]
struct InFlight {
    pending: Vec<Pending>,
    stage: Option<list_queue::Stage>,
    waiting: VecDeque<Waiting>,
}

impl InFlight {
    fn start_stage(&mut self) {
        while self.stage.is_none() {
            let Some((account_id, fills, deadline, limit, reply)) = self.waiting.pop_front() else {
                return;
            };
            if Instant::now() >= deadline {
                let _ = reply.send(Err(anyhow::anyhow!(
                    "Rithmic ledger snapshot command expired"
                )));
                continue;
            }
            self.stage = Some(list_queue::Stage::new(account_id, fills, limit, reply));
        }
    }

    fn fail(&mut self, message: &str) {
        for entry in self.pending.drain(..) {
            fail_pending(&mut Some(entry), message);
        }
        let stage = self.stage.take().map(|stage| stage.reply);
        let waiting = self.waiting.drain(..).map(|(_, _, _, _, reply)| reply);
        for reply in stage.into_iter().chain(waiting) {
            let _ = reply.send(Err(anyhow::anyhow!(message.to_string())));
        }
    }
}

fn expired_exit(
    in_flight: &mut InFlight,
    heartbeat_confirmations: u32,
    generation: &AtomicU64,
) -> Option<ConnectedExit> {
    let (expired, waiting): (Vec<_>, Vec<_>) = std::mem::take(&mut in_flight.pending)
        .into_iter()
        .partition(pending_expired);
    in_flight.pending = waiting;
    if expired.is_empty() {
        return None;
    }
    let silent_list = expired
        .iter()
        .any(|entry| matches!(entry, Pending::Lookup { .. }));
    if !silent_list {
        generation.fetch_add(1, Ordering::Release);
    }
    for entry in expired {
        fail_pending(
            &mut Some(entry),
            "Rithmic order command timed out; result is ambiguous",
        );
    }
    silent_list.then(|| {
        in_flight.fail("Rithmic order command result is ambiguous");
        retry_exit(heartbeat_confirmations)
    })
}

fn write_failure(
    error: anyhow::Error,
    heartbeat_confirmations: u32,
    in_flight: &mut InFlight,
) -> ConnectedExit {
    warn!(%error, "Rithmic order command write failed; reconnecting");
    in_flight.fail("Rithmic order command result is ambiguous");
    retry_exit(heartbeat_confirmations)
}

fn read_failure(
    error: anyhow::Error,
    maintenance: bool,
    heartbeat_confirmations: u32,
    in_flight: &mut InFlight,
    events: &std_mpsc::Sender<Result<OrderEvent>>,
    line: &LineStop,
) -> ConnectedExit {
    if maintenance {
        in_flight.fail(MAINTENANCE_UNKNOWN);
        return ConnectedExit::Maintenance;
    }
    in_flight.fail("Rithmic order command result is ambiguous");
    if is_retryable_connection_error(&error) || is_forced_logout(&error) {
        warn!(%error, "Rithmic order connection lost; reconnecting");
        return retry_exit(heartbeat_confirmations);
    }
    warn!(%error, "Rithmic order session failed fatally; stopping runtime");
    line.stopped_for_good(&error);
    let _ = events.send(Err(
        error.context("Rithmic order session terminated without reconnect")
    ));
    ConnectedExit::Shutdown
}

pub(super) fn handle_payload(
    payload: Vec<u8>,
    account: &AccountIdentity,
    pending: &mut Vec<Pending>,
    event_sequence: &AtomicU64,
    events: &std_mpsc::Sender<Result<OrderEvent>>,
) -> Result<()> {
    let template_id = order::template_id(&payload)?;
    if order_event::is_order_event(template_id) {
        if order_event::notification_is_snapshot(&payload)? {
            let lookup = pending
                .iter()
                .find(|entry| matches!(entry, order_pending::Pending::Lookup { .. }))
                .map(|entry| entry.request_key().to_string());
            return order_pending::with_pending(pending, lookup.as_deref(), |entry| {
                order_pending::update_pending_from_snapshot(entry, &payload, account)
            });
        }
        let mut event = order_event::decode_order_event(&payload, account)?;
        event.sequence = event_sequence.fetch_add(1, Ordering::AcqRel) + 1;
        for mut entry in std::mem::take(pending).into_iter().map(Some) {
            order_pending::update_pending_from_event(&mut entry, &event)?;
            pending.extend(entry);
        }
        events
            .send(Ok(event))
            .map_err(|_| anyhow::anyhow!("Rithmic order event receiver stopped"))?;
        return Ok(());
    }
    let request_key = list_queue::payload_key(&payload)?.or_else(|| match pending.as_slice() {
        [only] => Some(only.request_key().to_string()),
        _ => None,
    });
    order_pending::with_pending(pending, request_key.as_deref(), |entry| {
        order_pending::handle_response(&payload, template_id, account, entry)
    })
}

#[cfg(test)]
pub(super) fn handle_one(
    payload: Vec<u8>,
    account: &AccountIdentity,
    pending: &mut Option<Pending>,
    events: &std_mpsc::Sender<Result<OrderEvent>>,
) -> Result<()> {
    let mut entries: Vec<Pending> = pending.take().into_iter().collect();
    let result = handle_payload(payload, account, &mut entries, &AtomicU64::new(0), events);
    *pending = entries.pop();
    result
}

mod list_queue {
    use super::super::{
        codec,
        ledger_runtime::{self, FillWindow, OrderLine, RecoveryQuery, StageRead},
    };
    use super::*;
    use std::{collections::HashSet, pin::Pin};
    use tokio::sync::mpsc::{unbounded_channel, UnboundedReceiver, UnboundedSender};

    const RITHMIC_ORDER_NOTIFICATION: i32 = 351;
    const SHOW_ORDERS_REQUEST: i32 = 320;
    const SHOW_ORDER_HISTORY_REQUEST: i32 = 322;

    /// The fields the line routes on: every request and reply carries user_msg and rp_code
    /// under the same tags, and 351 and 352 share the snapshot and account tags.
    #[derive(Clone, PartialEq, prost::Message)]
    struct Envelope {
        #[prost(int32, required, tag = "154467")]
        template_id: i32,
        #[prost(string, repeated, tag = "132760")]
        user_msg: Vec<String>,
        #[prost(string, repeated, tag = "132766")]
        rp_code: Vec<String>,
        #[prost(bool, optional, tag = "110121")]
        is_snapshot: Option<bool>,
        #[prost(string, optional, tag = "154013")]
        fcm_id: Option<String>,
        #[prost(string, optional, tag = "154014")]
        ib_id: Option<String>,
        #[prost(string, optional, tag = "154008")]
        account_id: Option<String>,
        #[prost(string, optional, tag = "110300")]
        basket_id: Option<String>,
        #[prost(string, optional, tag = "154119")]
        user_tag: Option<String>,
    }

    impl Envelope {
        fn is_notification(&self) -> bool {
            self.template_id == RITHMIC_ORDER_NOTIFICATION
                || order_event::is_order_event(self.template_id)
        }
    }

    pub(super) fn payload_key(payload: &[u8]) -> Result<Option<String>> {
        Ok(codec::decode::<Envelope>(payload)?
            .user_msg
            .into_iter()
            .next())
    }

    #[derive(Clone, Copy, PartialEq, Eq)]
    enum Asker {
        Stage,
        EndedStage,
        Lookup,
    }

    struct Question {
        key: String,
        lists_orders: bool,
        asker: Asker,
    }

    type RowKind = (i32, Option<String>);

    #[derive(Default)]
    pub(super) struct ListQueue {
        open: VecDeque<Question>,
        rows: Vec<(RowKind, Vec<u8>)>,
    }

    impl ListQueue {
        pub(super) fn sent_lookup(&mut self, key: &str) {
            self.open.push_back(Question {
                key: key.to_string(),
                lists_orders: true,
                asker: Asker::Lookup,
            });
        }

        pub(super) fn sent_stage(&mut self, payload: &[u8]) -> Result<bool> {
            let sent: Envelope = codec::decode(payload)?;
            let lists_orders = sent.template_id == SHOW_ORDERS_REQUEST;
            self.open.push_back(Question {
                key: sent.user_msg.into_iter().next().unwrap_or_default(),
                lists_orders,
                asker: Asker::Stage,
            });
            Ok(lists_orders)
        }

        pub(super) fn unreadable(&mut self, payload: Vec<u8>, stage: Option<&Stage>) {
            let asks_beside_the_list = self
                .open
                .iter()
                .any(|question| question.asker == Asker::Stage && !question.lists_orders);
            if let Some(stage) = stage.filter(|_| asks_beside_the_list) {
                let _ = stage.replies.send(payload.clone());
            }
            if self.open.iter().any(|question| question.lists_orders) {
                self.rows.push(((0, None), payload));
            }
        }

        pub(super) fn stage_ended(&mut self) {
            for question in &mut self.open {
                if question.asker == Asker::Stage {
                    question.asker = Asker::EndedStage;
                }
            }
        }

        pub(super) fn handle(
            &mut self,
            payload: Vec<u8>,
            account: &AccountIdentity,
            in_flight: &mut InFlight,
            event_sequence: &AtomicU64,
            events: &std_mpsc::Sender<Result<OrderEvent>>,
        ) -> Result<()> {
            if self.open.is_empty() {
                return handle_payload(
                    payload,
                    account,
                    &mut in_flight.pending,
                    event_sequence,
                    events,
                );
            }
            let reply: Envelope = match codec::decode(&payload) {
                Ok(reply) => reply,
                Err(error) => {
                    self.unreadable(payload, in_flight.stage.as_ref());
                    return Err(error);
                }
            };
            let index = if reply.is_notification() {
                if reply.is_snapshot == Some(true) {
                    if self.open.iter().any(|question| question.lists_orders) {
                        self.rows
                            .push(((reply.template_id, reply.basket_id), payload));
                        return Ok(());
                    }
                    None
                } else {
                    let reading_orders = self
                        .open
                        .iter()
                        .any(|question| question.asker == Asker::Stage && question.lists_orders);
                    if let Some(stage) = in_flight.stage.as_ref().filter(|_| reading_orders) {
                        if reply.fcm_id.as_deref() == Some(account.fcm_id.as_str())
                            && reply.ib_id.as_deref() == Some(account.ib_id.as_str())
                            && reply.account_id.as_deref() == Some(account.account_id.as_str())
                        {
                            stage.live_update.store(true, Ordering::Release);
                        }
                    }
                    None
                }
            } else {
                self.open
                    .iter()
                    .position(|question| reply.user_msg.first() == Some(&question.key))
            };
            let mut rows = if reply.template_id == 321 {
                std::mem::take(&mut self.rows)
            } else {
                Vec::new()
            };
            let mut seen = HashSet::new();
            rows.reverse();
            rows.retain(|(kind, _)| kind.1.is_none() || seen.insert(kind.clone()));
            rows.reverse();
            let Some(index) = index else {
                return handle_payload(
                    payload,
                    account,
                    &mut in_flight.pending,
                    event_sequence,
                    events,
                );
            };
            let question = &self.open[index];
            let (asker, key) = (question.asker, question.key.clone());
            if !reply.rp_code.is_empty() {
                self.open.remove(index);
            }
            match asker {
                Asker::Stage => {
                    if let Some(stage) = &in_flight.stage {
                        for payload in rows.into_iter().map(|(_, row)| row).chain([payload]) {
                            let _ = stage.replies.send(payload);
                        }
                    }
                    Ok(())
                }
                Asker::EndedStage => Ok(()),
                Asker::Lookup => {
                    let mut bad_row = Ok(());
                    for (_, row) in rows {
                        order_pending::with_pending(&mut in_flight.pending, Some(&key), |entry| {
                            let Some(order_pending::Pending::Lookup {
                                client_order_id, ..
                            }) = entry
                            else {
                                return;
                            };
                            let asked = client_order_id.clone();
                            if let Err(error) =
                                order_pending::update_pending_from_snapshot(entry, &row, account)
                            {
                                if !is_another_orders_row(&row, &asked) {
                                    fail_pending(entry, "Rithmic order lookup result is ambiguous");
                                }
                                if bad_row.is_ok() {
                                    bad_row = Err(error);
                                }
                            }
                        });
                    }
                    if in_flight
                        .pending
                        .iter()
                        .any(|entry| entry.request_key() == key)
                    {
                        handle_payload(
                            payload,
                            account,
                            &mut in_flight.pending,
                            event_sequence,
                            events,
                        )?;
                    }
                    bad_row
                }
            }
        }
    }

    fn is_another_orders_row(row: &[u8], asked: &str) -> bool {
        codec::decode::<Envelope>(row)
            .ok()
            .and_then(|row| row.user_tag)
            .is_some_and(|tag| {
                !tag.is_empty() && order_pending::attempt_number(asked, &tag).is_none()
            })
    }

    pub(super) struct Stage {
        future: Pin<Box<dyn Future<Output = Result<OrderStage>> + Send>>,
        requests: UnboundedReceiver<Vec<u8>>,
        replies: UnboundedSender<Vec<u8>>,
        live_update: Arc<AtomicBool>,
        pub(super) deadline: Instant,
        pub(super) limit: Duration,
        pub(super) event_sequence: u64,
        pub(super) reply: Reply<(OrderStage, u64)>,
    }

    impl Stage {
        pub(super) fn new(
            account_id: Option<String>,
            fills: Option<FillWindow>,
            limit: Duration,
            reply: Reply<(OrderStage, u64)>,
        ) -> Self {
            let (request_tx, requests) = unbounded_channel();
            let (replies, reply_rx) = unbounded_channel();
            let live_update = Arc::new(AtomicBool::new(false));
            let mut line = StageLine {
                requests: request_tx,
                replies: reply_rx,
                live_update: Arc::clone(&live_update),
            };
            let future = Box::pin(async move {
                let recovery = fills.map(|fills| RecoveryQuery {
                    basket_ids: &[],
                    fill_start_index: fills.start_index,
                    fill_finish_index: fills.finish_index,
                });
                let account_id = ledger_runtime::normalize_account_id(account_id.as_deref())
                    .context(ledger_runtime::LedgerSnapshotFailure::REQUEST_VALIDATION)?;
                ledger_runtime::order_stage(&mut line, account_id, recovery).await
            });
            Self {
                future,
                requests,
                replies,
                live_update,
                deadline: Instant::now() + limit,
                limit,
                event_sequence: 0,
                reply,
            }
        }
    }

    pub(super) enum Step {
        Send(Vec<u8>),
        Done(Result<OrderStage>),
    }

    pub(super) async fn next_step(stage: Option<&mut Stage>) -> Step {
        let Some(stage) = stage else {
            return std::future::pending().await;
        };
        tokio::select! {
            biased;
            Some(payload) = stage.requests.recv() => Step::Send(payload),
            result = tokio::time::timeout_at(stage.deadline.into(), &mut stage.future) => {
                Step::Done(result.unwrap_or_else(|elapsed| {
                    Err(anyhow::Error::new(elapsed).context("Rithmic ledger snapshot timed out"))
                }))
            }
        }
    }

    pub(super) struct StageLine {
        pub(super) requests: UnboundedSender<Vec<u8>>,
        pub(super) replies: UnboundedReceiver<Vec<u8>>,
        pub(super) live_update: Arc<AtomicBool>,
    }

    impl OrderLine for StageLine {
        async fn stage_send(&mut self, payload: Vec<u8>) -> Result<()> {
            ensure!(
                codec::decode::<Envelope>(&payload)?.template_id != SHOW_ORDER_HISTORY_REQUEST,
                "Rithmic order history is not supported on the shared ORDER line"
            );
            self.requests
                .send(payload)
                .context("Rithmic order line closed during the ledger snapshot")
        }

        async fn stage_next(&mut self, _read: StageRead) -> Result<Vec<u8>> {
            self.replies
                .recv()
                .await
                .context("Rithmic order line closed during the ledger snapshot")
        }

        fn take_live_update(&mut self) -> bool {
            self.live_update.swap(false, Ordering::AcqRel)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::super::capture::{
        self, CaptureHandle, CounterHandle, Direction as CaptureDirection, TestOwnerWriter,
        TestWriterState,
    };
    use super::super::ledger::TransactionType;
    use super::super::{
        codec,
        config::RuntimeConfig,
        protocol,
        session::{LoginParameters, Plant},
    };
    use super::*;
    use futures_util::{SinkExt, StreamExt};
    use prost::Message as _;
    use rust_decimal_macros::dec;
    use std::pin::Pin;
    use tokio::net::{TcpListener, TcpStream};
    use tokio::time::timeout;
    use tokio_tungstenite::{accept_async, tungstenite::protocol::Message, WebSocketStream};

    fn outside_maintenance() -> chrono::DateTime<Utc> {
        chrono::DateTime::parse_from_rfc3339("2026-09-21T16:00:00Z")
            .unwrap()
            .with_timezone(&Utc)
    }

    #[test]
    fn only_synchronous_first_connection_can_submit_before_reconciliation() {
        for (ready_pending, previous_generation, expected) in [
            (true, 0, true),
            (false, 0, false),
            (true, 1, false),
            (false, 1, false),
        ] {
            assert_eq!(
                submissions_allowed_for_connection(ready_pending, previous_generation),
                expected,
            );
        }
    }

    #[test]
    fn a_snapshot_caller_waits_past_the_command_time_unless_it_gives_a_limit() {
        let (commands, mut received) = mpsc::channel(2);
        let handle = OrderRuntimeHandle {
            commands,
            events: Mutex::new(std_mpsc::channel().1),
            connected: Arc::new(AtomicBool::new(true)),
            generation: Arc::default(),
            stop: Arc::default(),
            thread: None,
            done: Mutex::new(std_mpsc::channel().1),
            command_timeout: Duration::from_millis(100),
        };
        let actor = thread::spawn(move || {
            let Some(Command::Snapshot { reply, .. }) = received.blocking_recv() else {
                panic!("expected a snapshot");
            };
            thread::sleep(Duration::from_millis(400));
            let account = super::super::ledger::Account {
                identity: AccountIdentity {
                    fcm_id: "FCM".into(),
                    ib_id: "IB".into(),
                    account_id: "ACCOUNT".into(),
                },
                name: None,
                currency: None,
            };
            let _ = reply.send(Ok(((account, vec![], vec![], vec![]), 7)));
            received.blocking_recv()
        });
        assert_eq!(handle.ledger_snapshot(None, None, None).unwrap().1, 7);
        let started = Instant::now();
        let limit = Some(Duration::from_millis(100));
        let error = handle.ledger_snapshot(None, None, limit).err().unwrap();
        assert!(error.to_string().contains("got no answer"), "{error}");
        assert!(started.elapsed() < Duration::from_secs(2));
        drop(actor.join().unwrap());
    }

    #[test]
    fn polling_the_undecodable_report_leaves_the_generation() {
        let (events, received) = std_mpsc::channel();
        let handle = OrderRuntimeHandle {
            commands: mpsc::channel(1).0,
            events: Mutex::new(received),
            connected: Arc::new(AtomicBool::new(true)),
            generation: Arc::new(AtomicU64::new(1)),
            stop: Arc::default(),
            thread: None,
            done: Mutex::new(std_mpsc::channel().1),
            command_timeout: COMMAND_TIMEOUT,
        };
        events
            .send(Err(anyhow::anyhow!("cause").context(UNDECODABLE_MESSAGE)))
            .unwrap();
        assert!(handle.try_next_event().is_err());
        assert_eq!(handle.connection_generation(), 1);
    }

    #[test]
    fn any_write_failure_reconnects_and_reports_unknown() {
        let (reply, snapshot) = std_mpsc::sync_channel(1);
        let mut in_flight = InFlight::default();
        in_flight
            .waiting
            .push_back((None, None, Instant::now(), Duration::ZERO, reply));
        let exit = write_failure(anyhow::anyhow!("not retryable"), 0, &mut in_flight);
        assert_eq!(exit, retry_exit(0));
        assert_eq!(
            snapshot.recv().unwrap().unwrap_err().to_string(),
            "Rithmic order command result is ambiguous"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn order_retries_go_on_after_maintenance() {
        let _guard = crate::process_guard::flock();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}", listener.local_addr().unwrap());
        tokio::spawn(async move {
            loop {
                drop(serve_order_startup(&listener).await);
            }
        });
        let (registry, profile) = super::super::transport::tests::fresh_test_registry();
        let login = LoginParameters::new(
            "test-user".to_string(),
            "test-password".to_string(),
            "test-system".to_string(),
            "FluxTrade".to_string(),
            "0.1.0".to_string(),
            Plant::Order,
        )
        .unwrap()
        .with_session_registry(registry, profile);
        let calls = Arc::new(AtomicU64::new(0));
        let connect_calls = Arc::clone(&calls);
        let clock_reads = AtomicU64::new(0);
        let (command_tx, command_rx) = mpsc::channel(1);
        let (event_tx, event_rx) = std_mpsc::channel();
        let runtime = tokio::spawn(run_with_connector(
            ProfileLease::acquire("order-post-maintenance-retry").unwrap(),
            command_rx,
            event_tx,
            Arc::new(AtomicBool::new(false)),
            Arc::new(AtomicU64::new(0)),
            std_mpsc::sync_channel(1).0,
            None,
            Arc::default(),
            move || {
                connect_calls.fetch_add(1, Ordering::SeqCst);
                let runtime = RuntimeConfig {
                    url: url.clone(),
                    login: login.clone(),
                };
                async move { connect_and_prepare_runtime(runtime, Some("ACCOUNT")).await }
            },
            move || {
                let inside = clock_reads.fetch_add(1, Ordering::SeqCst) == 0;
                chrono::DateTime::parse_from_rfc3339(if inside {
                    "2026-09-20T21:59:59Z"
                } else {
                    "2026-09-21T16:00:00Z"
                })
                .unwrap()
                .with_timezone(&Utc)
            },
        ));

        timeout(Duration::from_secs(60), async {
            while calls.load(Ordering::SeqCst) < 5 && !runtime.is_finished() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        assert!(event_rx.try_recv().is_err());
        assert!(calls.load(Ordering::SeqCst) >= 5);
        command_tx.send(Command::Shutdown).await.unwrap();
        timeout(Duration::from_secs(5), runtime)
            .await
            .unwrap()
            .unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn initial_maintenance_starts_disconnected_without_provider_io() {
        let _guard = crate::process_guard::flock();
        let (command_tx, command_rx) = mpsc::channel(1);
        let (event_tx, _event_rx) = std_mpsc::channel();
        let connected = Arc::new(AtomicBool::new(false));
        let generation = Arc::new(AtomicU64::new(0));
        let (ready_tx, ready_rx) = std_mpsc::sync_channel(1);
        let connect_calls = Arc::new(AtomicU64::new(0));
        let runtime_calls = Arc::clone(&connect_calls);
        let lease = ProfileLease::acquire("order-initial-maintenance-loopback").unwrap();
        let runtime = tokio::spawn(run_with_connector(
            lease,
            command_rx,
            event_tx,
            Arc::clone(&connected),
            Arc::clone(&generation),
            ready_tx,
            None,
            Arc::default(),
            move || {
                runtime_calls.fetch_add(1, Ordering::SeqCst);
                async {
                    Err::<
                        (
                            RithmicConnection,
                            AccountIdentity,
                            UserType,
                            Vec<TradeRoute>,
                        ),
                        _,
                    >(anyhow::anyhow!("provider I/O must remain suppressed"))
                }
            },
            || {
                chrono::DateTime::parse_from_rfc3339("2026-09-20T16:00:00Z")
                    .unwrap()
                    .with_timezone(&Utc)
            },
        ));

        ready_rx
            .recv_timeout(Duration::from_secs(1))
            .unwrap()
            .unwrap();
        assert_eq!(connect_calls.load(Ordering::SeqCst), 0);
        assert!(!connected.load(Ordering::Acquire));
        assert_eq!(generation.load(Ordering::Acquire), 0);

        command_tx.send(Command::Shutdown).await.unwrap();
        timeout(Duration::from_secs(1), runtime)
            .await
            .unwrap()
            .unwrap();
    }

    async fn connected_runtime_cme_window_case(next_time: &'static str, expect_pause: bool) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}", listener.local_addr().unwrap());
        let (connected_tx, connected_rx) = tokio::sync::oneshot::channel();
        let (keep_open_tx, keep_open_rx) = tokio::sync::oneshot::channel();
        let server = tokio::spawn(async move {
            let mut socket = serve_order_startup(&listener).await;
            let _ = connected_tx.send(());
            let request = timeout(Duration::from_secs(2), socket.next())
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            assert_template(request, 312);
            if expect_pause {
                let logout = timeout(Duration::from_secs(3), socket.next())
                    .await
                    .unwrap()
                    .unwrap()
                    .unwrap();
                assert_template(logout, 12);
                send(
                    &mut socket,
                    codec::encode(&protocol::ResponseLogout {
                        template_id: 13,
                        rp_code: vec!["0".to_string()],
                        ..Default::default()
                    })
                    .unwrap(),
                )
                .await;
                let close = timeout(Duration::from_secs(1), socket.next())
                    .await
                    .unwrap()
                    .unwrap()
                    .unwrap();
                assert_normal_close(close);
                let closed = timeout(Duration::from_secs(1), async {
                    loop {
                        tokio::select! {
                            accepted = listener.accept() => {
                                let (stream, _) = accepted.unwrap();
                                panic!("unexpected reconnect: {stream:?}");
                            }
                            event = socket.next() => match event {
                                None | Some(Err(_)) | Some(Ok(Message::Close(_))) => break,
                                Some(Ok(_)) => {}
                            }
                        }
                    }
                })
                .await
                .is_ok();
                assert!(closed, "the runtime did not close its order session");
            } else {
                assert!(timeout(Duration::from_millis(150), socket.next())
                    .await
                    .is_err());
                assert!(timeout(Duration::from_millis(150), listener.accept())
                    .await
                    .is_err());
                let _ = keep_open_rx.await;
            }
        });

        let (registry, profile) = super::super::transport::tests::fresh_test_registry();
        let login = LoginParameters::new(
            "test-user".to_string(),
            "test-password".to_string(),
            "test-system".to_string(),
            "FluxTrade".to_string(),
            "0.1.0".to_string(),
            Plant::Order,
        )
        .unwrap()
        .with_session_registry(registry, profile);
        let (command_tx, command_rx) = mpsc::channel(1);
        let (event_tx, _event_rx) = std_mpsc::channel();
        let connected = Arc::new(AtomicBool::new(false));
        let generation = Arc::new(AtomicU64::new(0));
        let (ready_tx, ready_rx) = std_mpsc::sync_channel(1);
        let parse_time = |value: &str| {
            chrono::DateTime::parse_from_rfc3339(value)
                .unwrap()
                .with_timezone(&Utc)
        };
        let clock: Arc<std::sync::Mutex<chrono::DateTime<Utc>>> =
            Arc::new(std::sync::Mutex::new(parse_time("2026-09-21T20:00:00Z")));
        let runtime_clock = Arc::clone(&clock);
        let lease_name = if expect_pause {
            "order-cme-window-closed-loopback"
        } else {
            "order-cme-window-open-loopback"
        };
        let lease = ProfileLease::acquire(lease_name).unwrap();
        let runtime = tokio::spawn(run_with_connector(
            lease,
            command_rx,
            event_tx,
            Arc::clone(&connected),
            generation,
            ready_tx,
            None,
            Arc::default(),
            {
                let url = url.clone();
                let login = login.clone();
                move || {
                    let runtime = RuntimeConfig {
                        url: url.clone(),
                        login: login.clone(),
                    };
                    async move { connect_and_prepare_runtime(runtime, Some("ACCOUNT")).await }
                }
            },
            move || *runtime_clock.lock().unwrap(),
        ));

        ready_rx
            .recv_timeout(Duration::from_secs(2))
            .unwrap()
            .unwrap();
        connected_rx.await.unwrap();
        assert!(connected.load(Ordering::Acquire));
        let (reply_tx, reply_rx) = std_mpsc::sync_channel(1);
        command_tx
            .send(Command::Submit {
                order: test_order(),
                close: false,
                deadline: Instant::now() + Duration::from_secs(10),
                reply: reply_tx,
            })
            .await
            .unwrap();
        // Ensure the request reached the scripted server and became pending before the clock change.
        tokio::time::sleep(Duration::from_millis(30)).await;
        *clock.lock().unwrap() = parse_time(next_time);

        if expect_pause {
            let error = reply_rx
                .recv_timeout(Duration::from_secs(2))
                .unwrap()
                .unwrap_err();
            assert_eq!(
                error.to_string(),
                "Rithmic order runtime paused for maintenance; result is ambiguous"
            );
            timeout(Duration::from_secs(1), async {
                while connected.load(Ordering::Acquire) {
                    tokio::time::sleep(Duration::from_millis(1)).await;
                }
            })
            .await
            .unwrap();
            server.await.unwrap();
        } else {
            assert!(
                reply_rx.try_recv().is_err(),
                "open CME time must leave pending reply unresolved"
            );
            assert!(connected.load(Ordering::Acquire));
            tokio::time::sleep(Duration::from_millis(350)).await;
            assert!(connected.load(Ordering::Acquire));
            assert!(reply_rx.try_recv().is_err());
            let _ = keep_open_tx.send(());
            server.await.unwrap();
        }
        command_tx.send(Command::Shutdown).await.unwrap();
        timeout(Duration::from_secs(1), runtime)
            .await
            .unwrap()
            .unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn connected_order_runtime_fails_pending_command_at_cme_closed_instant() {
        let _guard = crate::process_guard::flock();
        connected_runtime_cme_window_case("2026-09-21T21:05:00Z", true).await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn connected_order_runtime_keeps_pending_command_at_cme_open_instant() {
        let _guard = crate::process_guard::flock();
        connected_runtime_cme_window_case("2026-09-21T20:59:00Z", false).await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn initial_connect_failure_keeps_local_runtime_alive_and_disconnected() {
        let _guard = crate::process_guard::flock();
        let (command_tx, command_rx) = mpsc::channel(1);
        let (event_tx, _event_rx) = std_mpsc::channel();
        let connected = Arc::new(AtomicBool::new(false));
        let generation = Arc::new(AtomicU64::new(0));
        let (ready_tx, ready_rx) = std_mpsc::sync_channel(1);
        let connect_calls = Arc::new(AtomicU64::new(0));
        let runtime_calls = Arc::clone(&connect_calls);
        let lease = ProfileLease::acquire("order-initial-failure-loopback").unwrap();
        let runtime = tokio::spawn(run_with_connector(
            lease,
            command_rx,
            event_tx,
            Arc::clone(&connected),
            Arc::clone(&generation),
            ready_tx,
            None,
            Arc::default(),
            move || {
                runtime_calls.fetch_add(1, Ordering::SeqCst);
                async {
                    Err::<
                        (
                            RithmicConnection,
                            AccountIdentity,
                            UserType,
                            Vec<TradeRoute>,
                        ),
                        _,
                    >(retryable_order_session_failure(anyhow::anyhow!(
                        "provider unavailable"
                    )))
                }
            },
            outside_maintenance,
        ));

        ready_rx
            .recv_timeout(Duration::from_secs(1))
            .unwrap()
            .unwrap();
        assert_eq!(connect_calls.load(Ordering::SeqCst), 1);
        assert!(!connected.load(Ordering::Acquire));
        assert_eq!(generation.load(Ordering::Acquire), 0);
        assert!(!runtime.is_finished());

        command_tx.send(Command::Shutdown).await.unwrap();
        timeout(Duration::from_secs(1), runtime)
            .await
            .unwrap()
            .unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn exit_after_failed_first_connect_reaches_provider() {
        let _guard = crate::process_guard::flock();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            let mut socket = serve_order_startup(&listener).await;
            let request = timeout(Duration::from_secs(2), socket.next())
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            let Message::Binary(payload) = request else {
                panic!("expected binary RequestExitPosition frame");
            };
            assert_eq!(codec::template_id(&payload).unwrap(), 3504);
            let decoded = protocol::RequestExitPosition::decode(payload.as_ref()).unwrap();
            send(
                &mut socket,
                codec::encode(&protocol::ResponseExitPosition {
                    template_id: 3505,
                    user_msg: decoded.user_msg.clone(),
                    rq_handler_rp_code: vec!["0".to_string()],
                    ..Default::default()
                })
                .unwrap(),
            )
            .await;
            send(
                &mut socket,
                codec::encode(&protocol::ResponseExitPosition {
                    template_id: 3505,
                    user_msg: decoded.user_msg,
                    rp_code: vec!["0".to_string()],
                    ..Default::default()
                })
                .unwrap(),
            )
            .await;
            let logout = timeout(Duration::from_secs(2), socket.next())
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            let Message::Binary(payload) = logout else {
                panic!("expected binary RequestLogout frame");
            };
            assert_eq!(codec::template_id(&payload).unwrap(), 12);
            send(
                &mut socket,
                codec::encode(&protocol::ResponseLogout {
                    template_id: 13,
                    rp_code: vec!["0".to_string()],
                    ..Default::default()
                })
                .unwrap(),
            )
            .await;
            assert_normal_close(
                timeout(Duration::from_secs(1), socket.next())
                    .await
                    .unwrap()
                    .unwrap()
                    .unwrap(),
            );
            (decoded.exchange.unwrap(), decoded.symbol.unwrap())
        });

        let (registry, profile) = super::super::transport::tests::fresh_test_registry();
        let login = LoginParameters::new(
            "test-user".to_string(),
            "test-password".to_string(),
            "test-system".to_string(),
            "FluxTrade".to_string(),
            "0.1.0".to_string(),
            Plant::Order,
        )
        .unwrap()
        .with_session_registry(registry, profile);
        let (command_tx, command_rx) = mpsc::channel(1);
        let (event_tx, _event_rx) = std_mpsc::channel();
        let connected = Arc::new(AtomicBool::new(false));
        let generation = Arc::new(AtomicU64::new(0));
        let (ready_tx, ready_rx) = std_mpsc::sync_channel(1);
        let connect_calls = Arc::new(AtomicU64::new(0));
        let runtime_calls = Arc::clone(&connect_calls);
        let runtime_generation = Arc::clone(&generation);
        let runtime_url = url.clone();
        let runtime_login = login.clone();
        let lease = ProfileLease::acquire("exit-after-failed-first-connect-loopback").unwrap();
        type ConnectOutput = Result<(
            RithmicConnection,
            AccountIdentity,
            UserType,
            Vec<TradeRoute>,
        )>;
        let runtime = tokio::spawn(run_with_connector(
            lease,
            command_rx,
            event_tx,
            Arc::clone(&connected),
            runtime_generation,
            ready_tx,
            None,
            Arc::default(),
            move || -> Pin<Box<dyn Future<Output = ConnectOutput> + Send>> {
                let attempt = runtime_calls.fetch_add(1, Ordering::SeqCst);
                if attempt == 0 {
                    return Box::pin(async {
                        Err(retryable_order_session_failure(anyhow::anyhow!(
                            "provider unavailable"
                        )))
                    });
                }
                let runtime = RuntimeConfig {
                    url: runtime_url.clone(),
                    login: runtime_login.clone(),
                };
                Box::pin(async move { connect_and_prepare_runtime(runtime, Some("ACCOUNT")).await })
            },
            outside_maintenance,
        ));

        ready_rx
            .recv_timeout(Duration::from_secs(2))
            .unwrap()
            .unwrap();
        timeout(Duration::from_secs(5), async {
            while generation.load(Ordering::Acquire) != 1 || !connected.load(Ordering::Acquire) {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();

        let (submit_tx, submit_rx) = std_mpsc::sync_channel(1);
        command_tx
            .send(Command::Submit {
                order: NewOrder {
                    client_order_id: "blocked-after-failed-first-connect".to_string(),
                    ..test_order()
                },
                close: false,
                deadline: Instant::now() + COMMAND_TIMEOUT,
                reply: submit_tx,
            })
            .await
            .unwrap();
        let error = submit_rx
            .recv_timeout(Duration::from_secs(1))
            .unwrap()
            .unwrap_err();
        assert!(error.to_string().contains("blocked until reconciliation"));

        let (exit_tx, exit_rx) = std_mpsc::sync_channel(1);
        command_tx
            .send(Command::ExitPosition {
                position: ExitPosition {
                    exchange: "CME".to_string(),
                    symbol: "NQU6".to_string(),
                    window_name: None,
                },
                deadline: Instant::now() + COMMAND_TIMEOUT,
                reply: exit_tx,
            })
            .await
            .unwrap();
        exit_rx
            .recv_timeout(Duration::from_secs(3))
            .unwrap()
            .unwrap();

        command_tx.send(Command::Shutdown).await.unwrap();
        timeout(Duration::from_secs(3), runtime)
            .await
            .unwrap()
            .unwrap();
        let (exchange, symbol) = timeout(Duration::from_secs(3), server)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(exchange, "CME");
        assert_eq!(symbol, "NQU6");
        assert_eq!(connect_calls.load(Ordering::SeqCst), 2);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn fatal_initial_connect_failure_stops_after_one_attempt() {
        let _guard = crate::process_guard::flock();
        let (_command_tx, command_rx) = mpsc::channel(1);
        let (event_tx, _event_rx) = std_mpsc::channel();
        let connected = Arc::new(AtomicBool::new(false));
        let generation = Arc::new(AtomicU64::new(0));
        let (ready_tx, ready_rx) = std_mpsc::sync_channel(1);
        let connect_calls = Arc::new(AtomicU64::new(0));
        let runtime_calls = Arc::clone(&connect_calls);
        let lease = ProfileLease::acquire("order-fatal-initial-failure-loopback").unwrap();
        let runtime = tokio::spawn(run_with_connector(
            lease,
            command_rx,
            event_tx,
            Arc::clone(&connected),
            Arc::clone(&generation),
            ready_tx,
            None,
            Arc::default(),
            move || {
                runtime_calls.fetch_add(1, Ordering::SeqCst);
                async {
                    Err::<
                        (
                            RithmicConnection,
                            AccountIdentity,
                            UserType,
                            Vec<TradeRoute>,
                        ),
                        _,
                    >(anyhow::anyhow!("permanent order configuration failure"))
                }
            },
            outside_maintenance,
        ));

        let error = ready_rx
            .recv_timeout(Duration::from_secs(1))
            .unwrap()
            .unwrap_err();
        assert_eq!(error.to_string(), "permanent order configuration failure");
        timeout(Duration::from_secs(1), runtime)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(connect_calls.load(Ordering::SeqCst), 1);
        assert!(!connected.load(Ordering::Acquire));
        assert_eq!(generation.load(Ordering::Acquire), 0);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn forced_logout_reconnects_with_one_more_login_and_no_latch() {
        let _guard = crate::process_guard::flock();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            let mut socket = serve_order_startup(&listener).await;
            send(
                &mut socket,
                codec::encode(&protocol::ForcedLogout { template_id: 77 }).unwrap(),
            )
            .await;
            drop(socket);
            let socket = serve_order_startup(&listener).await;
            assert!(timeout(Duration::from_millis(1_500), listener.accept())
                .await
                .is_err());
            socket
        });

        let (registry, profile) = super::super::transport::tests::fresh_test_registry();
        let login = LoginParameters::new(
            "test-user".to_string(),
            "test-password".to_string(),
            "test-system".to_string(),
            "FluxTrade".to_string(),
            "0.1.0".to_string(),
            Plant::Order,
        )
        .unwrap()
        .with_session_registry(registry.clone(), profile);
        let (_command_tx, command_rx) = mpsc::channel(1);
        let (event_tx, event_rx) = std_mpsc::channel();
        let connected = Arc::new(AtomicBool::new(false));
        let generation = Arc::new(AtomicU64::new(0));
        let (ready_tx, ready_rx) = std_mpsc::sync_channel(1);
        let lease = ProfileLease::acquire("order-forced-logout-loopback").unwrap();
        let runtime = tokio::spawn(run_with_connector(
            lease,
            command_rx,
            event_tx,
            Arc::clone(&connected),
            Arc::clone(&generation),
            ready_tx,
            None,
            Arc::default(),
            move || {
                let runtime = RuntimeConfig {
                    url: url.clone(),
                    login: login.clone(),
                };
                async move { connect_and_prepare_runtime(runtime, Some("ACCOUNT")).await }
            },
            outside_maintenance,
        ));

        ready_rx
            .recv_timeout(Duration::from_secs(2))
            .unwrap()
            .unwrap();
        let socket = timeout(Duration::from_secs(15), server)
            .await
            .unwrap()
            .unwrap();
        assert!(event_rx.try_recv().is_err());
        assert!(!runtime.is_finished());
        assert_eq!(generation.load(Ordering::Acquire), 2);
        assert!(connected.load(Ordering::Acquire));
        assert!(!std::fs::read_dir(registry).unwrap().any(|entry| {
            let name = entry.unwrap().file_name();
            name.to_str().unwrap().starts_with("login-rejected")
        }));
        runtime.abort();
        assert!(runtime.await.unwrap_err().is_cancelled());
        drop(socket);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn reconnect_increments_generation_after_full_order_startup() {
        let _guard = crate::process_guard::flock();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            let mut unexpected_template = None;
            for attempt in 0..2 {
                let mut socket = serve_order_startup(&listener).await;
                if attempt == 0 {
                    drop(socket);
                } else {
                    let logout = timeout(Duration::from_secs(2), socket.next())
                        .await
                        .unwrap()
                        .unwrap()
                        .unwrap();
                    let Message::Binary(payload) = logout else {
                        panic!("expected binary RequestLogout frame");
                    };
                    let template_id = codec::template_id(&payload).unwrap();
                    unexpected_template = (template_id != 12).then_some(template_id);
                    assert_eq!(template_id, 12);
                    send(
                        &mut socket,
                        codec::encode(&protocol::ResponseLogout {
                            template_id: 13,
                            rp_code: vec!["0".to_string()],
                            ..Default::default()
                        })
                        .unwrap(),
                    )
                    .await;
                    assert_normal_close(
                        timeout(Duration::from_secs(1), socket.next())
                            .await
                            .unwrap()
                            .unwrap()
                            .unwrap(),
                    );
                }
            }
            unexpected_template
        });

        let (registry, profile) = super::super::transport::tests::fresh_test_registry();
        let login = LoginParameters::new(
            "test-user".to_string(),
            "test-password".to_string(),
            "test-system".to_string(),
            "FluxTrade".to_string(),
            "0.1.0".to_string(),
            Plant::Order,
        )
        .unwrap()
        .with_session_registry(registry, profile);
        let (command_tx, command_rx) = mpsc::channel(1);
        let (event_tx, _event_rx) = std_mpsc::channel();
        let connected = Arc::new(AtomicBool::new(false));
        let generation = Arc::new(AtomicU64::new(0));
        let (ready_tx, _ready_rx) = std_mpsc::sync_channel(1);
        let lease = ProfileLease::acquire("order-generation-loopback").unwrap();
        let runtime_generation = Arc::clone(&generation);
        let runtime = tokio::spawn(run_with_connector(
            lease,
            command_rx,
            event_tx,
            Arc::clone(&connected),
            runtime_generation,
            ready_tx,
            None,
            Arc::default(),
            move || {
                let runtime = RuntimeConfig {
                    url: url.clone(),
                    login: login.clone(),
                };
                async move { connect_and_prepare_runtime(runtime, Some("ACCOUNT")).await }
            },
            outside_maintenance,
        ));

        timeout(Duration::from_secs(4), async {
            while generation.load(Ordering::Acquire) < 2 {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();

        let (submit_tx, submit_rx) = std_mpsc::sync_channel(1);
        command_tx
            .send(Command::Submit {
                order: NewOrder {
                    client_order_id: "blocked-after-reconnect".to_string(),
                    ..test_order()
                },
                close: false,
                deadline: Instant::now() + COMMAND_TIMEOUT,
                reply: submit_tx,
            })
            .await
            .unwrap();
        let error = submit_rx
            .recv_timeout(Duration::from_secs(1))
            .unwrap()
            .unwrap_err();
        assert!(error.to_string().contains("blocked until reconciliation"));

        command_tx.send(Command::Shutdown).await.unwrap();
        timeout(Duration::from_secs(2), runtime)
            .await
            .unwrap()
            .unwrap();
        let unexpected_template = server.await.unwrap();

        assert_eq!(generation.load(Ordering::Acquire), 2);
        assert!(!connected.load(Ordering::Acquire));
        assert_eq!(unexpected_template, None);
    }

    #[test]
    fn pending_transition_implementation_has_one_module_owner() {
        let actor = include_str!("order_runtime.rs");
        let owner = include_str!("order_pending.rs");
        for name in [
            "handle_response",
            "merge_basket_id",
            "update_pending_from_snapshot",
            "complete_lookup",
            "update_pending_from_event",
            "complete_or_restore_modify",
            "validate_modify_event",
            "complete_or_restore_cancel",
            "reject_matching_pending",
            "pending_expired",
            "fail_pending",
        ] {
            let signature = format!("fn {name}(");
            assert!(owner.contains(&signature), "missing owner for {name}");
            assert!(
                !actor.contains(&signature),
                "duplicate actor owner for {name}"
            );
        }
    }

    #[test]
    fn command_dispatch_implementation_has_one_module_owner() {
        let actor = include_str!("order_runtime.rs")
            .split_once("#[cfg(test)]\nmod tests {")
            .unwrap()
            .0;
        let owner = include_str!("order_dispatch.rs");
        for name in [
            "type Reply",
            "enum Command",
            "impl Command",
            "async fn begin_command(",
            "fn select_trade_route",
            "fn request_key(",
            "fn reject_command(",
            "fn validate_lookup_identity(",
            "Command::Shutdown =>",
        ] {
            assert!(owner.contains(name), "missing dispatch owner for {name}");
            assert!(!actor.contains(name), "duplicate runtime owner for {name}");
        }

        for (variant, deadline, prefix, pending, write_failure) in [
            (
                "Command::Submit {",
                "Rithmic order command expired",
                "request_key(\"new\", sequence)",
                "Pending::Submit {",
                "Rithmic new-order result is ambiguous",
            ),
            (
                "Command::SubmitBracket {",
                "Rithmic bracket command expired",
                "request_key(\"bracket\", sequence)",
                "Pending::Submit {",
                "Rithmic bracket-order result is ambiguous",
            ),
            (
                "Command::Modify {",
                "Rithmic modify command expired",
                "request_key(\"modify\", sequence)",
                "Pending::Modify {",
                "Rithmic modify-order result is ambiguous",
            ),
            (
                "Command::Cancel {",
                "Rithmic cancel command expired",
                "request_key(\"cancel\", sequence)",
                "Pending::Cancel {",
                "Rithmic cancel result is ambiguous",
            ),
            (
                "Command::ExitPosition {",
                "Rithmic exit-position command expired",
                "request_key(\"exit-position\", sequence)",
                "Pending::ExitPosition {",
                "Rithmic exit-position result is ambiguous",
            ),
            (
                "Command::Lookup {",
                "Rithmic lookup command expired",
                "request_key(\"lookup\", sequence)",
                "Pending::Lookup {",
                "Rithmic order lookup failed",
            ),
        ] {
            for expected in [variant, deadline, prefix, pending, write_failure] {
                assert!(
                    owner.contains(expected),
                    "missing dispatch ledger: {expected}"
                );
            }
        }
    }

    #[test]
    fn session_preparation_implementation_has_one_module_owner() {
        let actor = include_str!("order_runtime.rs")
            .split_once("#[cfg(test)]\nmod tests {")
            .unwrap()
            .0;
        let owner = include_str!("order_session.rs");
        for expected in [
            "async fn connect_and_prepare(",
            "async fn connect_and_prepare_runtime(",
            "async fn collect_trade_routes(",
            "fluxtrade-order-routes",
            "fluxtrade-order-subscribe",
            "wait_for_heartbeat(&mut connection, \"ORDER\")",
            "discover_order_account_with_login",
            "Rithmic returned no open trade routes",
            "decode_subscribe_order_updates_response",
        ] {
            assert!(
                owner.contains(expected),
                "missing session owner for {expected}"
            );
            assert!(
                !actor.contains(expected),
                "duplicate runtime session owner for {expected}"
            );
        }
    }

    #[test]
    fn command_rejection_completes_every_reply_with_the_exact_reason() {
        fn rejected<T>(command: Command, reply: std_mpsc::Receiver<Result<T>>) {
            reject_command(command, "exact rejection reason");
            let Err(error) = reply.recv().unwrap() else {
                panic!("rejected command unexpectedly succeeded");
            };
            assert_eq!(error.to_string(), "exact rejection reason");
        }

        let (reply, receiver) = std_mpsc::sync_channel(1);
        rejected(
            Command::Submit {
                order: test_order(),
                close: false,
                deadline: Instant::now() + COMMAND_TIMEOUT,
                reply,
            },
            receiver,
        );
        let (reply, receiver) = std_mpsc::sync_channel(1);
        rejected(
            Command::SubmitBracket {
                order: BracketOrder {
                    entry: test_order(),
                    stop_ticks: Some(8),
                    target_ticks: Some(12),
                },
                deadline: Instant::now() + COMMAND_TIMEOUT,
                reply,
            },
            receiver,
        );
        let (reply, receiver) = std_mpsc::sync_channel(1);
        rejected(
            Command::Modify {
                modification: ProtectionModification {
                    basket_id: "child-1".to_string(),
                    exchange: "CME".to_string(),
                    symbol: "NQU6".to_string(),
                    quantity: dec!(1),
                    leg: order_command::ProtectionLeg::StopLoss,
                    price: dec!(19999),
                },
                deadline: Instant::now() + COMMAND_TIMEOUT,
                reply,
            },
            receiver,
        );
        let (reply, receiver) = std_mpsc::sync_channel(1);
        rejected(
            Command::Cancel {
                basket_id: "basket-1".to_string(),
                deadline: Instant::now() + COMMAND_TIMEOUT,
                reply,
            },
            receiver,
        );
        let (reply, receiver) = std_mpsc::sync_channel(1);
        rejected(
            Command::ExitPosition {
                position: ExitPosition {
                    exchange: "CME".to_string(),
                    symbol: "NQU6".to_string(),
                    window_name: Some("exit-window-1".to_string()),
                },
                deadline: Instant::now() + COMMAND_TIMEOUT,
                reply,
            },
            receiver,
        );
        let (reply, receiver) = std_mpsc::sync_channel(1);
        rejected(
            Command::Lookup {
                client_order_id: "client-1".to_string(),
                exchange: "CME".to_string(),
                symbol: "NQU6".to_string(),
                deadline: Instant::now() + COMMAND_TIMEOUT,
                reply,
            },
            receiver,
        );
    }

    #[test]
    fn reconnect_gate_blocks_only_submit_commands() {
        let (submit_tx, _) = std_mpsc::sync_channel(1);
        let (bracket_tx, _) = std_mpsc::sync_channel(1);
        let (modify_tx, _) = std_mpsc::sync_channel(1);
        let (cancel_tx, _) = std_mpsc::sync_channel(1);
        let (exit_tx, _) = std_mpsc::sync_channel(1);
        let (lookup_tx, _) = std_mpsc::sync_channel(1);
        let (close_tx, _) = std_mpsc::sync_channel(1);
        let commands = [
            Command::Submit {
                order: test_order(),
                close: false,
                deadline: Instant::now() + COMMAND_TIMEOUT,
                reply: submit_tx,
            },
            Command::SubmitBracket {
                order: BracketOrder {
                    entry: test_order(),
                    stop_ticks: Some(8),
                    target_ticks: Some(12),
                },
                deadline: Instant::now() + COMMAND_TIMEOUT,
                reply: bracket_tx,
            },
            Command::Modify {
                modification: ProtectionModification {
                    basket_id: "child-1".to_string(),
                    exchange: "CME".to_string(),
                    symbol: "NQU6".to_string(),
                    quantity: dec!(1),
                    leg: order_command::ProtectionLeg::StopLoss,
                    price: dec!(19999.0),
                },
                deadline: Instant::now() + COMMAND_TIMEOUT,
                reply: modify_tx,
            },
            Command::Cancel {
                basket_id: "basket-1".to_string(),
                deadline: Instant::now() + COMMAND_TIMEOUT,
                reply: cancel_tx,
            },
            Command::ExitPosition {
                position: ExitPosition {
                    exchange: "CME".to_string(),
                    symbol: "NQU6".to_string(),
                    window_name: Some("exit-window-1".to_string()),
                },
                deadline: Instant::now() + COMMAND_TIMEOUT,
                reply: exit_tx,
            },
            Command::Lookup {
                client_order_id: "client-1".to_string(),
                exchange: "CME".to_string(),
                symbol: "NQU6".to_string(),
                deadline: Instant::now() + COMMAND_TIMEOUT,
                reply: lookup_tx,
            },
            Command::ResumeSubmissions {
                generation: 1,
                sequence: 0,
                reply: std_mpsc::sync_channel(1).0,
            },
            Command::Shutdown,
            Command::Submit {
                order: test_order(),
                close: true,
                deadline: Instant::now() + COMMAND_TIMEOUT,
                reply: close_tx,
            },
        ];

        assert_eq!(
            commands.map(|command| command.is_submission()),
            [true, true, true, false, false, false, false, false, false]
        );
    }

    async fn serve_order_startup(listener: &TcpListener) -> WebSocketStream<TcpStream> {
        let socket = serve_handshake(listener).await;
        serve_order_startup_from_handshake(socket).await
    }

    async fn serve_order_startup_with_heartbeat(
        listener: &TcpListener,
        heartbeat_interval: f64,
    ) -> WebSocketStream<TcpStream> {
        let socket = serve_handshake_with_interval(listener, heartbeat_interval).await;
        serve_order_startup_from_handshake(socket).await
    }

    async fn serve_order_startup_from_handshake(
        mut socket: WebSocketStream<TcpStream>,
    ) -> WebSocketStream<TcpStream> {
        send(&mut socket, heartbeat_response()).await;

        assert_template(socket.next().await.unwrap().unwrap(), 300);
        send(
            &mut socket,
            codec::encode(&protocol::ResponseLoginInfo {
                template_id: 301,
                user_msg: vec!["fluxtrade-ledger-login".to_string()],
                rp_code: vec!["0".to_string()],
                fcm_id: Some("FCM".to_string()),
                ib_id: Some("IB".to_string()),
                user_type: Some(3),
                ..Default::default()
            })
            .unwrap(),
        )
        .await;

        assert_template(socket.next().await.unwrap().unwrap(), 302);
        send(
            &mut socket,
            codec::encode(&protocol::ResponseAccountList {
                template_id: 303,
                user_msg: vec!["fluxtrade-ledger-accounts".to_string()],
                rq_handler_rp_code: vec!["0".to_string()],
                fcm_id: Some("FCM".to_string()),
                ib_id: Some("IB".to_string()),
                account_id: Some("ACCOUNT".to_string()),
                ..Default::default()
            })
            .unwrap(),
        )
        .await;
        send(
            &mut socket,
            codec::encode(&protocol::ResponseAccountList {
                template_id: 303,
                user_msg: vec!["fluxtrade-ledger-accounts".to_string()],
                rp_code: vec!["0".to_string()],
                ..Default::default()
            })
            .unwrap(),
        )
        .await;

        assert_template(socket.next().await.unwrap().unwrap(), 310);
        send(
            &mut socket,
            codec::encode(&protocol::ResponseTradeRoutes {
                template_id: 311,
                user_msg: vec![TRADE_ROUTES_KEY.to_string()],
                rq_handler_rp_code: vec!["0".to_string()],
                exchange: Some("CME".to_string()),
                trade_route: Some("route".to_string()),
                status: Some("UP".to_string()),
                is_default: Some(true),
                ..Default::default()
            })
            .unwrap(),
        )
        .await;
        send(
            &mut socket,
            codec::encode(&protocol::ResponseTradeRoutes {
                template_id: 311,
                user_msg: vec![TRADE_ROUTES_KEY.to_string()],
                rp_code: vec!["0".to_string()],
                ..Default::default()
            })
            .unwrap(),
        )
        .await;

        assert_template(socket.next().await.unwrap().unwrap(), 308);
        send(
            &mut socket,
            codec::encode(&protocol::ResponseSubscribeForOrderUpdates {
                template_id: 309,
                user_msg: vec![SUBSCRIBE_KEY.to_string()],
                rp_code: vec!["0".to_string()],
            })
            .unwrap(),
        )
        .await;
        socket
    }

    async fn serve_handshake(listener: &TcpListener) -> WebSocketStream<TcpStream> {
        serve_handshake_with_interval(listener, 30.0).await
    }

    async fn serve_handshake_with_interval(
        listener: &TcpListener,
        heartbeat_interval: f64,
    ) -> WebSocketStream<TcpStream> {
        let (stream, _) = listener.accept().await.unwrap();
        let mut discovery = accept_async(stream).await.unwrap();
        assert_template(discovery.next().await.unwrap().unwrap(), 16);
        send(
            &mut discovery,
            codec::encode(&protocol::ResponseRithmicSystemInfo {
                template_id: 17,
                rp_code: vec!["0".to_string()],
                system_name: vec!["test-system".to_string()],
                ..Default::default()
            })
            .unwrap(),
        )
        .await;

        let (stream, _) = listener.accept().await.unwrap();
        let mut login = accept_async(stream).await.unwrap();
        assert_template(login.next().await.unwrap().unwrap(), 10);
        send(
            &mut login,
            codec::encode(&protocol::ResponseLogin {
                template_id: 11,
                rp_code: vec!["0".to_string()],
                heartbeat_interval: Some(heartbeat_interval),
                ..Default::default()
            })
            .unwrap(),
        )
        .await;
        assert_template(login.next().await.unwrap().unwrap(), 18);
        login
    }

    fn heartbeat_response() -> Vec<u8> {
        codec::encode(&protocol::ResponseHeartbeat {
            template_id: 19,
            rp_code: vec!["0".to_string()],
            ..Default::default()
        })
        .unwrap()
    }

    async fn send(socket: &mut WebSocketStream<TcpStream>, payload: Vec<u8>) {
        socket.send(Message::Binary(payload.into())).await.unwrap();
    }

    fn assert_template(message: Message, expected: i32) {
        let Message::Binary(payload) = message else {
            panic!("expected binary Rithmic message");
        };
        assert_eq!(codec::template_id(&payload).unwrap(), expected);
    }

    fn assert_normal_close(message: Message) {
        let Message::Close(Some(frame)) = message else {
            panic!("expected explicit WebSocket close frame");
        };
        assert_eq!(u16::from(frame.code), 1000);
    }

    include!("order_runtime/logout_tests.rs");

    #[derive(Clone, Copy, Debug)]
    enum PendingActorFailure {
        Shutdown,
        Timeout,
        SendFailure,
        ConnectionLoss,
        CallerCancelled,
    }

    async fn assert_actor_pending_failure(
        trigger: PendingActorFailure,
        expected_reason: &str,
        expected_generation: u64,
        capture: CaptureHandle,
        fail_send: bool,
        expected_capture_counts: (u64, u64, u64),
        owner: Option<(tempfile::TempDir, TestOwnerWriter)>,
    ) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}", listener.local_addr().unwrap());
        let (progress_sender, progress_receiver) = tokio::sync::oneshot::channel();
        let server = tokio::spawn(async move {
            let mut socket = serve_order_startup(&listener).await;
            if matches!(trigger, PendingActorFailure::SendFailure) {
                let _ = timeout(Duration::from_secs(30), socket.next()).await;
                drop(socket);
                let mut socket = serve_order_startup(&listener).await;
                // Preserve the two-second quiet window that checks a failed
                // order is not resent after reconnect.
                let _ = timeout(Duration::from_secs(2), socket.next()).await;
                let _ = progress_sender.send(());
                return;
            }
            let command = timeout(Duration::from_secs(30), socket.next())
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            assert_template(command, 312);
            match trigger {
                PendingActorFailure::Shutdown => {
                    // This is an intentional no-extra-command observation.
                    let _ = timeout(Duration::from_secs(2), socket.next()).await;
                    return;
                }
                PendingActorFailure::Timeout => {
                    let _ = timeout(Duration::from_secs(2), socket.next()).await;
                    let _ = progress_sender.send(());
                    let _ = socket.next().await;
                    return;
                }
                PendingActorFailure::SendFailure => {}
                PendingActorFailure::ConnectionLoss => {}
                PendingActorFailure::CallerCancelled => {}
            }
            drop(socket);
            let mut socket = serve_order_startup(&listener).await;
            // Preserve the quiet window that detects an unintended retry.
            let _ = timeout(Duration::from_secs(2), socket.next()).await;
            let _ = progress_sender.send(());
        });

        let (registry, profile) = super::super::transport::tests::fresh_test_registry();
        let login = LoginParameters::new(
            "test-user".to_string(),
            "test-password".to_string(),
            "test-system".to_string(),
            "FluxTrade".to_string(),
            "0.1.0".to_string(),
            Plant::Order,
        )
        .unwrap()
        .with_session_registry(registry, profile);
        let (command_tx, command_rx) = mpsc::channel(1);
        let (event_tx, _event_rx) = std_mpsc::channel();
        let connected = Arc::new(AtomicBool::new(false));
        let generation = Arc::new(AtomicU64::new(0));
        let (ready_tx, _ready_rx) = std_mpsc::sync_channel(1);
        let profile = match trigger {
            PendingActorFailure::Shutdown => "order-pending-shutdown-loopback",
            PendingActorFailure::Timeout => "order-pending-timeout-loopback",
            PendingActorFailure::SendFailure => "order-pending-send-failure-loopback",
            PendingActorFailure::ConnectionLoss => "order-pending-loss-loopback",
            PendingActorFailure::CallerCancelled => "order-pending-cancelled-loopback",
        };
        let lease = ProfileLease::acquire(profile).unwrap();
        let runtime_generation = Arc::clone(&generation);
        let capture_for_connect = capture.clone();
        let runtime = tokio::spawn(run_with_connector(
            lease,
            command_rx,
            event_tx,
            Arc::clone(&connected),
            runtime_generation,
            ready_tx,
            None,
            Arc::default(),
            move || {
                let capture_for_attempt = capture_for_connect.clone();
                let runtime = RuntimeConfig {
                    url: url.clone(),
                    login: login.clone(),
                };
                async move {
                    let mut prepared = connect_and_prepare_runtime_with_capture(
                        runtime,
                        Some("ACCOUNT"),
                        capture_for_attempt,
                    )
                    .await?;
                    if fail_send {
                        prepared.0.fail_next_send_for_test();
                    }
                    Ok(prepared)
                }
            },
            outside_maintenance,
        ));

        timeout(Duration::from_secs(30), async {
            while generation.load(Ordering::Acquire) == 0 {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        let (submit_tx, submit_rx) = std_mpsc::sync_channel(1);
        let mut submit_rx = Some(submit_rx);
        command_tx
            .send(Command::Submit {
                order: test_order(),
                close: false,
                deadline: match trigger {
                    PendingActorFailure::Timeout => Instant::now() + Duration::from_millis(20),
                    _ => Instant::now() + COMMAND_TIMEOUT,
                },
                reply: submit_tx,
            })
            .await
            .unwrap();
        if matches!(trigger, PendingActorFailure::CallerCancelled) {
            drop(submit_rx.take());
        }
        if matches!(trigger, PendingActorFailure::Shutdown) {
            command_tx.send(Command::Shutdown).await.unwrap();
        }
        if !matches!(trigger, PendingActorFailure::CallerCancelled) {
            assert_eq!(
                submit_rx
                    .take()
                    .unwrap()
                    .recv_timeout(Duration::from_secs(30))
                    .unwrap()
                    .unwrap_err()
                    .to_string(),
                expected_reason
            );
        }
        if !matches!(trigger, PendingActorFailure::Shutdown) {
            timeout(Duration::from_secs(30), async {
                while generation.load(Ordering::Acquire) < expected_generation {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .unwrap();
            timeout(Duration::from_secs(60), progress_receiver)
                .await
                .expect(&format!(
                    "server did not observe settled reconnect progress for {trigger:?}"
                ))
                .expect("server progress gate was dropped");
            command_tx.send(Command::Shutdown).await.unwrap();
        }
        assert_eq!(capture.counts(), expected_capture_counts);
        timeout(Duration::from_secs(30), runtime)
            .await
            .unwrap()
            .unwrap();
        server.await.unwrap();
        assert_eq!(generation.load(Ordering::Acquire), expected_generation);
        assert!(!connected.load(Ordering::Acquire));
        drop(capture);
        if let Some((root, writer)) = owner {
            let (_path, _counts) = writer.release_and_join();
            drop(root);
        }
    }

    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    enum ActorCaptureState {
        Disabled,
        Enabled,
        Blocked,
        Full,
        Unavailable,
    }

    async fn actor_capture_case(
        trigger: PendingActorFailure,
        state: ActorCaptureState,
        fail_send: bool,
        expected_reason: &str,
        expected_generation: u64,
    ) {
        let root = tempfile::tempdir().unwrap();
        let (capture, owner, expected_counts) = match state {
            ActorCaptureState::Disabled => {
                let (sender, _receiver) = std::sync::mpsc::sync_channel(1);
                (
                    CaptureHandle::disabled(sender, CounterHandle::default()),
                    None,
                    (0, 0, 0),
                )
            }
            _ => {
                let writer_state = match state {
                    ActorCaptureState::Enabled => TestWriterState::Healthy,
                    ActorCaptureState::Blocked | ActorCaptureState::Full => {
                        TestWriterState::Blocked
                    }
                    ActorCaptureState::Unavailable => TestWriterState::Dead,
                    ActorCaptureState::Disabled => unreachable!(),
                };
                let owner = capture::test_owner_writer(root.path(), writer_state);
                if matches!(state, ActorCaptureState::Full) {
                    owner.capture.attempt(
                        CaptureDirection::Outbound,
                        Some(312),
                        1,
                        999,
                        b"prefill",
                    );
                    (owner.capture.clone(), Some(owner), (4, 1, 3))
                } else if matches!(state, ActorCaptureState::Unavailable) {
                    (owner.capture.clone(), Some(owner), (3, 0, 0))
                } else if matches!(state, ActorCaptureState::Blocked) {
                    (owner.capture.clone(), Some(owner), (3, 1, 2))
                } else {
                    (owner.capture.clone(), Some(owner), (3, 3, 0))
                }
            }
        };
        let (total, accepted, dropped) = expected_counts;
        let expected_counts = match (trigger, state) {
            (PendingActorFailure::Timeout, ActorCaptureState::Disabled) => expected_counts,
            (PendingActorFailure::Timeout, ActorCaptureState::Enabled) => {
                (total - 1, accepted - 1, dropped)
            }
            (PendingActorFailure::Timeout, ActorCaptureState::Unavailable) => {
                (total - 1, accepted, dropped)
            }
            (PendingActorFailure::Timeout, _) => (total - 1, accepted, dropped - 1),
            _ => expected_counts,
        };
        assert_actor_pending_failure(
            trigger,
            expected_reason,
            expected_generation,
            capture,
            fail_send,
            expected_counts,
            owner.map(|owner| (root, owner)),
        )
        .await;
    }

    fn test_order() -> NewOrder {
        NewOrder {
            client_order_id: "client-1".to_string(),
            exchange: "CME".to_string(),
            symbol: "NQU6".to_string(),
            quantity: dec!(1),
            price: Some(dec!(20000.25)),
            side: order_command::OrderSide::Buy,
            order_type: order_command::OrderType::Limit,
        }
    }

    fn route(exchange: &str, name: &str, is_default: bool) -> TradeRoute {
        TradeRoute {
            exchange: exchange.to_string(),
            route: name.to_string(),
            is_default,
        }
    }

    fn event(status: &str, basket_id: &str) -> OrderEvent {
        OrderEvent {
            sequence: 0,
            account: AccountIdentity {
                fcm_id: "FCM".to_string(),
                ib_id: "IB".to_string(),
                account_id: "ACCOUNT".to_string(),
            },
            client_order_id: Some("client-1".to_string()),
            window_name: None,
            originator_window_name: None,
            basket_id: basket_id.to_string(),
            original_basket_id: None,
            linked_basket_ids: None,
            exchange_order_id: None,
            exchange: "CME".to_string(),
            symbol: "MNQU6".to_string(),
            status: status.to_string(),
            raw_status: Some(status.to_string()),
            notification_type: "status".to_string(),
            transaction_type: TransactionType::Buy,
            quantity: Some(dec!(1)),
            unfilled_quantity: Some(dec!(1)),
            price: None,
            trigger_price: None,
            price_type: None,
            bracket_type: None,
            last_fill_quantity: None,
            last_fill_price: None,
            cumulative_filled_quantity: None,
            cumulative_average_price: None,
            timestamp_ms: None,
        }
    }

    fn live_order_event_payload(
        notify_type: protocol::exchange_order_notification::NotifyType,
        basket_id: &str,
    ) -> Vec<u8> {
        codec::encode(&protocol::ExchangeOrderNotification {
            template_id: 352,
            notify_type: Some(notify_type as i32),
            is_snapshot: Some(false),
            user_tag: Some("client-1".to_string()),
            fcm_id: Some("FCM".to_string()),
            ib_id: Some("IB".to_string()),
            account_id: Some("ACCOUNT".to_string()),
            basket_id: Some(basket_id.to_string()),
            exchange: Some("CME".to_string()),
            symbol: Some("NQU6".to_string()),
            status: Some("OPEN".to_string()),
            transaction_type: Some(
                protocol::exchange_order_notification::TransactionType::Buy as i32,
            ),
            quantity: Some(1),
            total_fill_size: Some(0),
            total_unfilled_size: Some(1),
            ..Default::default()
        })
        .unwrap()
    }

    fn pending_cancel() -> (Option<Pending>, std_mpsc::Receiver<Result<()>>) {
        let (tx, rx) = std_mpsc::sync_channel(1);
        (
            Some(Pending::Cancel {
                request_key: "cancel-1".to_string(),
                basket_id: "basket-1".to_string(),
                response_accepted: false,
                terminal_seen: false,
                deadline: Instant::now() + COMMAND_TIMEOUT,
                reply: tx,
            }),
            rx,
        )
    }

    fn pending_submit() -> (Option<Pending>, std_mpsc::Receiver<Result<OrderAck>>) {
        let (tx, rx) = std_mpsc::sync_channel(1);
        (
            Some(Pending::Submit {
                kind: SubmitKind::Plain,
                request_key: "new-1".to_string(),
                client_order_id: "client-1".to_string(),
                basket_id: None,
                deadline: Instant::now() + COMMAND_TIMEOUT,
                reply: tx,
            }),
            rx,
        )
    }

    fn pending_bracket() -> (Option<Pending>, std_mpsc::Receiver<Result<OrderAck>>) {
        let (tx, rx) = std_mpsc::sync_channel(1);
        (
            Some(Pending::Submit {
                kind: SubmitKind::Bracket,
                request_key: "bracket-1".to_string(),
                client_order_id: "client-1".to_string(),
                basket_id: None,
                deadline: Instant::now() + COMMAND_TIMEOUT,
                reply: tx,
            }),
            rx,
        )
    }

    fn pending_modify() -> (Option<Pending>, std_mpsc::Receiver<Result<()>>) {
        let (tx, rx) = std_mpsc::sync_channel(1);
        (
            Some(Pending::Modify {
                request_key: "modify-1".to_string(),
                modification: ProtectionModification {
                    basket_id: "child-1".to_string(),
                    exchange: "CME".to_string(),
                    symbol: "MNQU6".to_string(),
                    quantity: dec!(1),
                    leg: order_command::ProtectionLeg::StopLoss,
                    price: dec!(19999),
                },
                response_accepted: false,
                event_seen: false,
                deadline: Instant::now() + COMMAND_TIMEOUT,
                reply: tx,
            }),
            rx,
        )
    }

    fn pending_exit_position() -> (Option<Pending>, std_mpsc::Receiver<Result<()>>) {
        let (tx, rx) = std_mpsc::sync_channel(1);
        (
            Some(Pending::ExitPosition {
                request_key: "exit-position-1".to_string(),
                position: ExitPosition {
                    exchange: "CME".to_string(),
                    symbol: "NQU6".to_string(),
                    window_name: Some("exit-window-1".to_string()),
                },
                deadline: Instant::now() + COMMAND_TIMEOUT,
                reply: tx,
            }),
            rx,
        )
    }

    fn pending_lookup() -> (
        Option<Pending>,
        std_mpsc::Receiver<Result<Vec<OrderSnapshot>>>,
    ) {
        let (tx, rx) = std_mpsc::sync_channel(1);
        (
            Some(Pending::Lookup {
                request_key: "lookup-1".to_string(),
                client_order_id: "client-1".to_string(),
                exchange: "CME".to_string(),
                symbol: "NQU6".to_string(),
                matches: Vec::new(),
                deadline: Instant::now() + COMMAND_TIMEOUT,
                reply: tx,
            }),
            rx,
        )
    }

    fn assert_pending_failure<T>(
        mut pending: Option<Pending>,
        receiver: std_mpsc::Receiver<Result<T>>,
        expected: &str,
    ) {
        fail_pending(&mut pending, expected);
        assert!(pending.is_none());
        let Err(error) = receiver.recv().unwrap() else {
            panic!("pending command unexpectedly succeeded");
        };
        assert_eq!(error.to_string(), expected);
    }

    #[test]
    fn actor_transitions_pending_before_reporting_event_receiver_failure() {
        use protocol::exchange_order_notification::NotifyType;

        let account = event("open", "basket-1").account;
        let (event_tx, event_rx) = std_mpsc::channel();
        drop(event_rx);

        let (mut pending, reply_rx) = pending_cancel();
        if let Some(Pending::Cancel {
            response_accepted, ..
        }) = pending.as_mut()
        {
            *response_accepted = true;
        }
        let error = handle_one(
            live_order_event_payload(NotifyType::Cancel, "basket-1"),
            &account,
            &mut pending,
            &event_tx,
        )
        .unwrap_err();
        assert_eq!(error.to_string(), "Rithmic order event receiver stopped");
        assert!(pending.is_none());
        assert!(reply_rx.recv().unwrap().is_ok());

        let (mut pending, reply_rx) = pending_cancel();
        let error = handle_one(
            live_order_event_payload(NotifyType::Status, "unrelated-basket"),
            &account,
            &mut pending,
            &event_tx,
        )
        .unwrap_err();
        assert_eq!(error.to_string(), "Rithmic order event receiver stopped");
        assert!(matches!(pending, Some(Pending::Cancel { .. })));
        fail_pending(&mut pending, "Rithmic order command result is ambiguous");
        assert_eq!(
            reply_rx.recv().unwrap().unwrap_err().to_string(),
            "Rithmic order command result is ambiguous"
        );
    }

    #[test]
    fn matching_reject_fails_pending_while_foreign_reject_preserves_it() {
        let reject = |request_key: &str| {
            codec::encode(&protocol::Reject {
                template_id: 75,
                user_msg: vec![request_key.to_string()],
                rp_code: vec!["ORDER_REJECTED".to_string()],
            })
            .unwrap()
        };
        let account = event("open", "basket-1").account;
        let (event_tx, _event_rx) = std_mpsc::channel();
        let (mut pending, reply_rx) = pending_submit();

        handle_one(reject("foreign-request"), &account, &mut pending, &event_tx).unwrap();
        assert!(matches!(pending, Some(Pending::Submit { .. })));
        assert!(matches!(
            reply_rx.try_recv(),
            Err(std_mpsc::TryRecvError::Empty)
        ));

        handle_one(reject("new-1"), &account, &mut pending, &event_tx).unwrap();
        assert!(pending.is_none());
        assert_eq!(
            reply_rx.recv().unwrap().unwrap_err().to_string(),
            "Rithmic rejected order request with code ORDER_REJECTED"
        );
    }

    #[test]
    fn every_pending_variant_preserves_actor_failure_reasons() {
        for expected in [
            "Rithmic order runtime stopped",
            "Rithmic order command timed out; result is ambiguous",
            "Rithmic order command result is ambiguous",
        ] {
            let (pending, receiver) = pending_submit();
            assert_pending_failure(pending, receiver, expected);
            let (pending, receiver) = pending_cancel();
            assert_pending_failure(pending, receiver, expected);
            let (pending, receiver) = pending_modify();
            assert_pending_failure(pending, receiver, expected);
            let (pending, receiver) = pending_exit_position();
            assert_pending_failure(pending, receiver, expected);
            let (pending, receiver) = pending_lookup();
            assert_pending_failure(pending, receiver, expected);
        }
    }

    #[test]
    fn every_pending_variant_uses_its_own_deadline() {
        fn assert_deadline(mut pending: Option<Pending>) {
            assert!(!pending_expired(pending.as_ref().unwrap()));
            match pending.as_mut().unwrap() {
                Pending::Submit { deadline, .. }
                | Pending::Cancel { deadline, .. }
                | Pending::Modify { deadline, .. }
                | Pending::ExitPosition { deadline, .. }
                | Pending::Lookup { deadline, .. } => {
                    *deadline = Instant::now() - Duration::from_millis(1);
                }
            }
            assert!(pending_expired(pending.as_ref().unwrap()));
        }

        assert_deadline(pending_submit().0);
        assert_deadline(pending_cancel().0);
        assert_deadline(pending_modify().0);
        assert_deadline(pending_exit_position().0);
        assert_deadline(pending_lookup().0);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn actor_pending_failure_disposition_matrix_is_exact() {
        let _guard = crate::process_guard::flock();
        actor_capture_case(
            PendingActorFailure::Shutdown,
            ActorCaptureState::Disabled,
            false,
            "Rithmic order runtime stopped",
            1,
        )
        .await;
        actor_capture_case(
            PendingActorFailure::Timeout,
            ActorCaptureState::Enabled,
            false,
            "Rithmic order command timed out; result is ambiguous",
            2,
        )
        .await;
        for state in [
            ActorCaptureState::Disabled,
            ActorCaptureState::Enabled,
            ActorCaptureState::Blocked,
            ActorCaptureState::Full,
            ActorCaptureState::Unavailable,
        ] {
            actor_capture_case(
                PendingActorFailure::Timeout,
                state,
                false,
                "Rithmic order command timed out; result is ambiguous",
                2,
            )
            .await;
            actor_capture_case(
                PendingActorFailure::SendFailure,
                state,
                true,
                "Rithmic new-order result is ambiguous: Rithmic binary write timed out",
                2,
            )
            .await;
        }
        for state in [
            ActorCaptureState::Disabled,
            ActorCaptureState::Enabled,
            ActorCaptureState::Blocked,
            ActorCaptureState::Full,
            ActorCaptureState::Unavailable,
        ] {
            actor_capture_case(
                PendingActorFailure::ConnectionLoss,
                state,
                false,
                "Rithmic order command result is ambiguous",
                2,
            )
            .await;
        }
        for state in [
            ActorCaptureState::Disabled,
            ActorCaptureState::Enabled,
            ActorCaptureState::Blocked,
            ActorCaptureState::Full,
            ActorCaptureState::Unavailable,
        ] {
            actor_capture_case(
                PendingActorFailure::CallerCancelled,
                state,
                false,
                "Rithmic order command result is ambiguous",
                2,
            )
            .await;
        }
    }

    #[test]
    fn route_selection_fails_closed_for_missing_or_ambiguous_routes() {
        assert_eq!(
            select_trade_route(&[route("CME", "only", false)], "cme").unwrap(),
            "only"
        );
        assert_eq!(
            select_trade_route(
                &[
                    route("CME", "secondary", false),
                    route("CME", "primary", true),
                ],
                "CME",
            )
            .unwrap(),
            "primary"
        );
        assert!(select_trade_route(&[], "CME").is_err());
        assert!(select_trade_route(
            &[route("CME", "one", false), route("CME", "two", false)],
            "CME"
        )
        .is_err());
        assert!(select_trade_route(
            &[route("CME", "one", true), route("CME", "two", true)],
            "CME"
        )
        .is_err());
    }

    #[test]
    fn exit_position_waits_for_terminal_response_and_fails_closed() {
        let response = |handler: &[&str], terminal: &[&str]| {
            codec::encode(&protocol::ResponseExitPosition {
                template_id: 3505,
                user_msg: vec!["exit-position-1".to_string()],
                rq_handler_rp_code: handler.iter().map(|code| (*code).to_string()).collect(),
                rp_code: terminal.iter().map(|code| (*code).to_string()).collect(),
                exchange: Some("CME".to_string()),
                symbol: Some("NQU6".to_string()),
            })
            .unwrap()
        };
        let account = event("open", "basket-1").account;
        let (events, _event_rx) = std_mpsc::channel();

        let (mut pending, rx) = pending_exit_position();
        handle_one(response(&["0"], &[]), &account, &mut pending, &events).unwrap();
        assert!(matches!(pending, Some(Pending::ExitPosition { .. })));
        assert!(matches!(rx.try_recv(), Err(std_mpsc::TryRecvError::Empty)));
        handle_one(response(&[], &["0"]), &account, &mut pending, &events).unwrap();
        assert!(pending.is_none());
        assert!(rx.recv().unwrap().is_ok());

        let (mut pending, rx) = pending_exit_position();
        handle_one(response(&[], &["9"]), &account, &mut pending, &events).unwrap();
        assert!(pending.is_none());
        assert!(rx.recv().unwrap().unwrap_err().to_string().contains("9"));
    }

    #[test]
    fn cancel_completion_matrix_requires_response_and_terminal_event() {
        for (response_first, expected) in [(true, true), (false, true)] {
            let (mut pending, rx) = pending_cancel();
            if response_first {
                if let Some(Pending::Cancel {
                    request_key,
                    basket_id,
                    reply,
                    ..
                }) = pending.take()
                {
                    complete_or_restore_cancel(
                        &mut pending,
                        request_key,
                        basket_id,
                        true,
                        false,
                        Instant::now() + COMMAND_TIMEOUT,
                        reply,
                    );
                }
                assert!(rx.try_recv().is_err());
                update_pending_from_event(&mut pending, &event("cancelled", "basket-1")).unwrap();
            } else {
                update_pending_from_event(&mut pending, &event("cancelled", "basket-1")).unwrap();
                assert!(rx.try_recv().is_err());
                if let Some(Pending::Cancel {
                    request_key,
                    basket_id,
                    reply,
                    terminal_seen,
                    ..
                }) = pending.take()
                {
                    complete_or_restore_cancel(
                        &mut pending,
                        request_key,
                        basket_id,
                        true,
                        terminal_seen,
                        Instant::now() + COMMAND_TIMEOUT,
                        reply,
                    );
                }
            }
            assert_eq!(rx.recv().unwrap().is_ok(), expected);
            assert!(pending.is_none());
        }
    }

    #[test]
    fn submit_waits_for_terminal_response_and_preserves_basket_id() {
        let response = |handler: &[&str], terminal: &[&str], basket_id: Option<&str>| {
            codec::encode(&protocol::ResponseNewOrder {
                template_id: 313,
                user_msg: vec!["new-1".to_string()],
                user_tag: Some("client-1".to_string()),
                basket_id: basket_id.map(str::to_string),
                rq_handler_rp_code: handler.iter().map(|code| (*code).to_string()).collect(),
                rp_code: terminal.iter().map(|code| (*code).to_string()).collect(),
                ..Default::default()
            })
            .unwrap()
        };
        let (mut pending, rx) = pending_submit();
        let (events, _) = std_mpsc::channel();
        let account = event("open", "basket-1").account;

        handle_one(
            response(&["0"], &[], Some("basket-1")),
            &account,
            &mut pending,
            &events,
        )
        .unwrap();
        assert!(rx.try_recv().is_err());
        assert!(matches!(pending, Some(Pending::Submit { .. })));

        handle_one(response(&[], &["0"], None), &account, &mut pending, &events).unwrap();
        assert_eq!(rx.recv().unwrap().unwrap().basket_id, "basket-1");
        assert!(pending.is_none());
    }

    #[test]
    fn bracket_submit_uses_the_same_terminal_response_lifecycle() {
        let response = |handler: &[&str], terminal: &[&str], basket_id: Option<&str>| {
            codec::encode(&protocol::ResponseBracketOrder {
                template_id: 331,
                user_msg: vec!["bracket-1".to_string()],
                user_tag: Some("client-1".to_string()),
                basket_id: basket_id.map(str::to_string),
                rq_handler_rp_code: handler.iter().map(|code| (*code).to_string()).collect(),
                rp_code: terminal.iter().map(|code| (*code).to_string()).collect(),
                ..Default::default()
            })
            .unwrap()
        };
        let (mut pending, rx) = pending_bracket();
        let (events, _) = std_mpsc::channel();
        let account = event("open", "basket-1").account;

        handle_one(
            response(&["0"], &[], Some("basket-1")),
            &account,
            &mut pending,
            &events,
        )
        .unwrap();
        assert!(rx.try_recv().is_err());
        assert!(matches!(pending, Some(Pending::Submit { .. })));

        handle_one(response(&[], &["0"], None), &account, &mut pending, &events).unwrap();
        assert_eq!(rx.recv().unwrap().unwrap().basket_id, "basket-1");
        assert!(pending.is_none());
    }

    #[test]
    fn modify_completion_requires_success_response_and_modify_event_in_either_order() {
        let response = codec::encode(&protocol::ResponseModifyOrder {
            template_id: 315,
            user_msg: vec!["modify-1".to_string()],
            basket_id: Some("child-1".to_string()),
            rp_code: vec!["0".to_string()],
            ..Default::default()
        })
        .unwrap();
        let (events, _) = std_mpsc::channel();
        let account = event("open", "child-1").account;

        for response_first in [true, false] {
            let (mut pending, rx) = pending_modify();
            let mut modify_event = event("open", "child-1");
            modify_event.notification_type = "modify".to_string();
            modify_event.price_type = Some("stop_market".to_string());
            modify_event.trigger_price = Some(dec!(19999));
            if response_first {
                handle_one(response.clone(), &account, &mut pending, &events).unwrap();
                assert!(rx.try_recv().is_err());
                update_pending_from_event(&mut pending, &modify_event).unwrap();
            } else {
                update_pending_from_event(&mut pending, &modify_event).unwrap();
                assert!(rx.try_recv().is_err());
                handle_one(response.clone(), &account, &mut pending, &events).unwrap();
            }
            assert!(rx.recv().unwrap().is_ok());
            assert!(pending.is_none());
        }
    }

    #[test]
    fn modify_rejection_completes_without_waiting_for_event() {
        let response = codec::encode(&protocol::ResponseModifyOrder {
            template_id: 315,
            user_msg: vec!["modify-1".to_string()],
            basket_id: Some("child-1".to_string()),
            rp_code: vec!["9".to_string()],
            ..Default::default()
        })
        .unwrap();
        let (mut pending, rx) = pending_modify();
        let (events, _) = std_mpsc::channel();
        let account = event("open", "child-1").account;

        handle_one(response, &account, &mut pending, &events).unwrap();

        assert!(rx.recv().unwrap().is_err());
        assert!(pending.is_none());
    }

    #[test]
    fn modify_rejects_a_conflicting_event_as_ambiguous() {
        let (mut pending, rx) = pending_modify();
        let mut modify_event = event("open", "child-1");
        modify_event.notification_type = "modify".to_string();
        modify_event.price_type = Some("stop_market".to_string());
        modify_event.trigger_price = Some(dec!(19998));

        update_pending_from_event(&mut pending, &modify_event).unwrap();

        assert!(rx
            .recv()
            .unwrap()
            .unwrap_err()
            .to_string()
            .contains("ambiguous"));
        assert!(pending.is_none());
    }

    #[test]
    fn modify_rejects_event_and_response_contradiction_as_ambiguous() {
        let response = codec::encode(&protocol::ResponseModifyOrder {
            template_id: 315,
            user_msg: vec!["modify-1".to_string()],
            basket_id: Some("child-1".to_string()),
            rp_code: vec!["9".to_string()],
            ..Default::default()
        })
        .unwrap();
        let (mut pending, rx) = pending_modify();
        let (events, _) = std_mpsc::channel();
        let account = event("open", "child-1").account;
        let mut modify_event = event("open", "child-1");
        modify_event.notification_type = "modify".to_string();
        modify_event.price_type = Some("stop_market".to_string());
        modify_event.trigger_price = Some(dec!(19999));

        update_pending_from_event(&mut pending, &modify_event).unwrap();
        handle_one(response, &account, &mut pending, &events).unwrap();

        assert!(rx
            .recv()
            .unwrap()
            .unwrap_err()
            .to_string()
            .contains("ambiguous"));
        assert!(pending.is_none());
    }

    #[test]
    fn submit_rejects_conflicting_basket_ids_as_ambiguous() {
        let response = |handler: &[&str], terminal: &[&str], basket_id: &str| {
            codec::encode(&protocol::ResponseNewOrder {
                template_id: 313,
                user_msg: vec!["new-1".to_string()],
                user_tag: Some("client-1".to_string()),
                basket_id: Some(basket_id.to_string()),
                rq_handler_rp_code: handler.iter().map(|code| (*code).to_string()).collect(),
                rp_code: terminal.iter().map(|code| (*code).to_string()).collect(),
                ..Default::default()
            })
            .unwrap()
        };
        let (mut pending, rx) = pending_submit();
        let (events, _) = std_mpsc::channel();
        let account = event("open", "basket-1").account;

        handle_one(
            response(&["0"], &[], "basket-1"),
            &account,
            &mut pending,
            &events,
        )
        .unwrap();
        handle_one(
            response(&[], &["0"], "basket-2"),
            &account,
            &mut pending,
            &events,
        )
        .unwrap();

        assert!(rx
            .recv()
            .unwrap()
            .unwrap_err()
            .to_string()
            .contains("ambiguous"));
        assert!(pending.is_none());
    }

    #[test]
    fn cancel_processing_response_does_not_complete_request() {
        let response = |handler: &[&str], terminal: &[&str]| {
            codec::encode(&protocol::ResponseCancelOrder {
                template_id: 317,
                user_msg: vec!["cancel-1".to_string()],
                basket_id: Some("basket-1".to_string()),
                rq_handler_rp_code: handler.iter().map(|code| (*code).to_string()).collect(),
                rp_code: terminal.iter().map(|code| (*code).to_string()).collect(),
                ..Default::default()
            })
            .unwrap()
        };
        let (mut pending, rx) = pending_cancel();
        let (events, _) = std_mpsc::channel();
        let account = event("open", "basket-1").account;

        handle_one(response(&["0"], &[]), &account, &mut pending, &events).unwrap();
        assert!(rx.try_recv().is_err());
        handle_one(response(&[], &["0"]), &account, &mut pending, &events).unwrap();
        assert!(rx.try_recv().is_err());
        update_pending_from_event(&mut pending, &event("cancelled", "basket-1")).unwrap();
        assert!(rx.recv().unwrap().is_ok());
        assert!(pending.is_none());
    }

    #[test]
    fn unrelated_or_nonterminal_events_do_not_complete_cancel() {
        let (mut pending, rx) = pending_cancel();
        for candidate in [event("open", "basket-1"), event("cancelled", "other")] {
            update_pending_from_event(&mut pending, &candidate).unwrap();
            assert!(rx.try_recv().is_err());
            assert!(pending.is_some());
        }
    }

    #[test]
    fn live_events_do_not_destroy_an_inflight_lookup() {
        let (mut pending, rx) = pending_lookup();

        update_pending_from_event(&mut pending, &event("open", "basket-1")).unwrap();

        assert!(matches!(pending, Some(Pending::Lookup { .. })));
        assert!(rx.try_recv().is_err());
    }

    #[test]
    fn cancel_rejection_is_terminal_failure() {
        let (mut pending, rx) = pending_cancel();
        update_pending_from_event(&mut pending, &event("cancel_rejected", "basket-1")).unwrap();
        assert!(rx.recv().unwrap().is_err());
        assert!(pending.is_none());
    }

    #[test]
    fn fill_while_cancel_is_pending_is_terminal_failure() {
        let (mut pending, rx) = pending_cancel();

        update_pending_from_event(&mut pending, &event("filled", "basket-1")).unwrap();

        assert!(rx.recv().unwrap().is_err());
        assert!(pending.is_none());
    }

    #[test]
    fn sparse_cancel_and_reject_keep_official_terminal_notification_behavior() {
        for response_first in [true, false] {
            let (mut pending, cancel_rx) = pending_cancel();
            let mut sparse_cancel = event("quantity_unresolved", "basket-1");
            sparse_cancel.notification_type = "cancel".to_string();
            sparse_cancel.cumulative_filled_quantity = Some(dec!(1));
            sparse_cancel.quantity = None;
            sparse_cancel.unfilled_quantity = Some(dec!(1));
            if response_first {
                if let Some(Pending::Cancel {
                    request_key,
                    basket_id,
                    reply,
                    ..
                }) = pending.take()
                {
                    complete_or_restore_cancel(
                        &mut pending,
                        request_key,
                        basket_id,
                        true,
                        false,
                        Instant::now() + COMMAND_TIMEOUT,
                        reply,
                    );
                }
                update_pending_from_event(&mut pending, &sparse_cancel).unwrap();
            } else {
                update_pending_from_event(&mut pending, &sparse_cancel).unwrap();
                if let Some(Pending::Cancel {
                    request_key,
                    basket_id,
                    reply,
                    terminal_seen,
                    ..
                }) = pending.take()
                {
                    complete_or_restore_cancel(
                        &mut pending,
                        request_key,
                        basket_id,
                        true,
                        terminal_seen,
                        Instant::now() + COMMAND_TIMEOUT,
                        reply,
                    );
                }
            }
            assert!(pending.is_none());
            assert!(cancel_rx.recv().unwrap().is_ok());
        }

        let (mut pending, reject_rx) = pending_cancel();
        let mut sparse_reject = event("quantity_unresolved", "basket-1");
        sparse_reject.notification_type = "reject".to_string();
        sparse_reject.cumulative_filled_quantity = Some(dec!(1));
        sparse_reject.quantity = None;
        sparse_reject.unfilled_quantity = Some(dec!(1));
        update_pending_from_event(&mut pending, &sparse_reject).unwrap();
        assert!(pending.is_none());
        assert!(reject_rx
            .recv()
            .unwrap()
            .unwrap_err()
            .to_string()
            .contains("terminal before cancellation"));
    }

    #[test]
    fn sparse_fill_does_not_complete_pending_cancel() {
        let (mut pending, rx) = pending_cancel();
        let mut sparse = event("quantity_unresolved", "basket-1");
        sparse.notification_type = "fill".to_string();
        sparse.cumulative_filled_quantity = Some(dec!(1));
        sparse.quantity = None;
        sparse.unfilled_quantity = None;

        update_pending_from_event(&mut pending, &sparse).unwrap();

        assert!(pending.is_some());
        assert!(rx.try_recv().is_err());
    }

    #[test]
    fn lookup_requires_one_exact_client_and_instrument_match() {
        let snapshot = |client_order_id: &str, symbol: &str| {
            codec::encode(&protocol::ExchangeOrderNotification {
                template_id: 352,
                is_snapshot: Some(true),
                user_tag: Some(client_order_id.to_string()),
                fcm_id: Some("FCM".to_string()),
                ib_id: Some("IB".to_string()),
                account_id: Some("ACCOUNT".to_string()),
                basket_id: Some("basket-1".to_string()),
                exchange: Some("CME".to_string()),
                symbol: Some(symbol.to_string()),
                status: Some("OPEN".to_string()),
                transaction_type: Some(
                    protocol::exchange_order_notification::TransactionType::Buy as i32,
                ),
                quantity: Some(1),
                total_fill_size: Some(0),
                total_unfilled_size: Some(1),
                ..Default::default()
            })
            .unwrap()
        };
        let completed = codec::encode(&protocol::ResponseShowOrders {
            template_id: 321,
            user_msg: vec!["lookup-1".to_string()],
            rp_code: vec!["0".to_string()],
        })
        .unwrap();

        let (mut pending, rx) = pending_lookup();
        update_pending_from_snapshot(
            &mut pending,
            &snapshot("other", "NQU6"),
            &event("open", "basket-1").account,
        )
        .unwrap();
        update_pending_from_snapshot(
            &mut pending,
            &snapshot("client-1", "NQU6"),
            &event("open", "basket-1").account,
        )
        .unwrap();
        complete_lookup(&mut pending, &completed, &event("open", "basket-1").account).unwrap();
        assert_eq!(rx.recv().unwrap().unwrap()[0].basket_id, "basket-1");
        assert!(pending.is_none());

        let (mut wrong_instrument, _) = pending_lookup();
        assert!(update_pending_from_snapshot(
            &mut wrong_instrument,
            &snapshot("client-1", "ESZ6"),
            &event("open", "basket-1").account,
        )
        .is_err());

        let (mut duplicate, _) = pending_lookup();
        let payload = snapshot("client-1", "NQU6");
        update_pending_from_snapshot(&mut duplicate, &payload, &event("open", "basket-1").account)
            .unwrap();
        assert!(update_pending_from_snapshot(
            &mut duplicate,
            &payload,
            &event("open", "basket-1").account,
        )
        .is_err());
    }

    mod shared_line_tests {
        use super::super::super::{
            config,
            ledger_runtime::{order_snapshot, FillWindow, LedgerSnapshotFailure, OrderLine},
        };
        use super::super::list_queue::StageLine;
        use super::*;

        type Socket = WebSocketStream<TcpStream>;

        /// Reads the next request, checks its template and returns its key.
        async fn request(socket: &mut Socket, template_id: i32) -> String {
            let next = timeout(Duration::from_secs(3), socket.next()).await;
            let Ok(Some(Ok(Message::Binary(payload)))) = next else {
                panic!("expected request {template_id}, got {next:?}");
            };
            assert_eq!(codec::template_id(&payload).unwrap(), template_id);
            // Requests 300, 302 and 320 carry user_msg under the same tag.
            codec::decode::<protocol::RequestShowOrders>(&payload)
                .unwrap()
                .user_msg[0]
                .clone()
        }

        /// Login info and a one-account list; `leftovers` precede the login answer and `live`
        /// is sent between the account rows.
        async fn serve_accounts(
            socket: &mut Socket,
            leftovers: Vec<Vec<u8>>,
            live: Option<Vec<u8>>,
        ) {
            let key = request(socket, 300).await;
            for leftover in leftovers {
                send(socket, leftover).await;
            }
            let login_info = protocol::ResponseLoginInfo {
                template_id: 301,
                user_msg: vec![key],
                rp_code: vec!["0".into()],
                fcm_id: Some("FCM".into()),
                ib_id: Some("IB".into()),
                user_type: Some(3),
                ..Default::default()
            };
            send(socket, codec::encode(&login_info).unwrap()).await;
            let mut row = protocol::ResponseAccountList {
                template_id: 303,
                user_msg: vec![request(socket, 302).await],
                rq_handler_rp_code: vec!["0".into()],
                fcm_id: Some("FCM".into()),
                ib_id: Some("IB".into()),
                account_id: Some("ACCOUNT".into()),
                ..Default::default()
            };
            send(socket, codec::encode(&row).unwrap()).await;
            if let Some(live) = live {
                send(socket, live).await;
            }
            (row.rq_handler_rp_code, row.rp_code) = (vec![], vec!["0".into()]);
            send(socket, codec::encode(&row).unwrap()).await;
        }

        /// One show_orders attempt: `rows` in order, then the keyed completion.
        async fn show_orders(socket: &mut Socket, rows: Vec<Vec<u8>>) {
            let key = request(socket, 320).await;
            for row in rows {
                send(socket, row).await;
            }
            let done = protocol::ResponseShowOrders {
                template_id: 321,
                user_msg: vec![key],
                rp_code: vec!["0".into()],
            };
            send(socket, codec::encode(&done).unwrap()).await;
        }

        fn live(basket_id: &str) -> Vec<u8> {
            live_order_event_payload(
                protocol::exchange_order_notification::NotifyType::Status,
                basket_id,
            )
        }

        fn snap(basket_id: &str, account_id: &str) -> Vec<u8> {
            let mut row: protocol::ExchangeOrderNotification =
                codec::decode(&live(basket_id)).unwrap();
            (row.is_snapshot, row.account_id) = (Some(true), Some(account_id.into()));
            codec::encode(&row).unwrap()
        }

        fn other_351() -> Vec<u8> {
            codec::encode(&protocol::RithmicOrderNotification {
                template_id: 351,
                fcm_id: Some("FCM".into()),
                ib_id: Some("IB".into()),
                account_id: Some("OTHER".into()),
                ..Default::default()
            })
            .unwrap()
        }

        async fn shared_case<F, Fut>(events: usize, script: F) -> (Result<Vec<String>>, Vec<String>)
        where
            F: FnOnce(Socket) -> Fut + Send + 'static,
            Fut: Future<Output = Socket> + Send + 'static,
        {
            let runtime = Runtime::start(script).await;
            let result = wait(runtime.snapshot().await);
            let result =
                result.map(|((_, orders, _, _), _)| orders.into_iter().map(|o| o.basket_id));
            let baskets = (0..events)
                .map(|_| {
                    let event = runtime.events.recv_timeout(Duration::from_secs(2));
                    event.unwrap().unwrap().basket_id
                })
                .collect();
            assert!(runtime.events.try_recv().is_err());
            runtime.finish().await;
            (result.map(Iterator::collect), baskets)
        }

        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        async fn shared_line_interleaved_notifications_delivered() {
            let _guard = crate::process_guard::flock();
            let (orders, events) = shared_case(3, |mut socket| async move {
                serve_accounts(&mut socket, vec![], Some(live("W"))).await;
                let (a, b) = (snap("A", "ACCOUNT"), snap("B", "ACCOUNT"));
                let rows = vec![a.clone(), live("X"), b.clone(), other_351(), live("Y")];
                show_orders(&mut socket, rows).await;
                show_orders(&mut socket, vec![other_351(), a, other_351(), b]).await;
                socket
            })
            .await;
            assert_eq!(orders.unwrap(), ["A", "B"]);
            assert_eq!(events, ["W", "X", "Y"]);
        }

        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        async fn shared_line_live_352_forces_reattempt() {
            let _guard = crate::process_guard::flock();
            let (orders, events) = shared_case(1, |mut socket| async move {
                serve_accounts(&mut socket, vec![], None).await;
                show_orders(&mut socket, vec![snap("A", "ACCOUNT"), live("X")]).await;
                show_orders(
                    &mut socket,
                    vec![snap("A", "ACCOUNT"), snap("C", "ACCOUNT")],
                )
                .await;
                socket
            })
            .await;
            assert_eq!(orders.unwrap(), ["A", "C"]);
            assert_eq!(events, ["X"]);
        }

        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        async fn shared_line_drops_leftovers_after_early_end() {
            let _guard = crate::process_guard::flock();
            let (orders, events) = shared_case(1, |mut socket| async move {
                serve_accounts(&mut socket, vec![], None).await;
                // The OTHER-account row ends the stage; B and the completion are left over.
                let rows = vec![
                    snap("A", "ACCOUNT"),
                    snap("bad", "OTHER"),
                    snap("B", "ACCOUNT"),
                ];
                show_orders(&mut socket, rows).await;
                send(&mut socket, live("Z")).await;
                socket
            })
            .await;
            let error = format!("{:#}", orders.unwrap_err());
            assert!(error.contains("account mismatch"), "{error}");
            assert_eq!(events, ["Z"]);
        }

        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        async fn shared_line_live_update_before_show_orders_costs_no_attempt() {
            let _guard = crate::process_guard::flock();
            let (orders, events) = shared_case(1, |mut socket| async move {
                serve_accounts(&mut socket, vec![], Some(live("W"))).await;
                show_orders(&mut socket, vec![snap("A", "ACCOUNT")]).await;
                socket
            })
            .await;
            assert_eq!(orders.unwrap(), ["A"]);
            assert_eq!(events, ["W"]);
        }

        #[tokio::test]
        async fn shared_line_refuses_order_history() {
            let (requests, mut written) = tokio::sync::mpsc::unbounded_channel();
            let (_replies, replies) = tokio::sync::mpsc::unbounded_channel();
            let mut line = StageLine {
                requests,
                replies,
                live_update: Arc::default(),
            };
            let account = event("open", "unused").account;
            let request =
                super::super::super::ledger::show_order_history_request("k", &account, "A");
            let error = line.stage_send(request.unwrap()).await.unwrap_err();
            assert!(
                error
                    .to_string()
                    .contains("not supported on the shared ORDER line"),
                "{error}"
            );
            assert!(written.try_recv().is_err());
        }

        /// The order runtime on a scripted line: ORDER startup, then `script`.
        struct Runtime {
            commands: mpsc::Sender<Command>,
            events: std_mpsc::Receiver<Result<OrderEvent>>,
            generation: Arc<AtomicU64>,
            connects: Arc<AtomicU64>,
            task: tokio::task::JoinHandle<()>,
            server: tokio::task::JoinHandle<Socket>,
        }

        /// Tests run in parallel; each runtime holds its own profile lease.
        static LEASES: AtomicU64 = AtomicU64::new(0);

        impl Runtime {
            async fn start<F, Fut>(script: F) -> Self
            where
                F: FnOnce(Socket) -> Fut + Send + 'static,
                Fut: Future<Output = Socket> + Send + 'static,
            {
                Self::start_on(false, |socket, _| script(socket)).await
            }

            /// `script` also gets the listener to serve a reconnect; `fail_first_send` fails
            /// the first connection's next capture-eligible write (D3a).
            async fn start_on<F, Fut>(fail_first_send: bool, script: F) -> Self
            where
                F: FnOnce(Socket, TcpListener) -> Fut + Send + 'static,
                Fut: Future<Output = Socket> + Send + 'static,
            {
                let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
                let url = format!("ws://{}", listener.local_addr().unwrap());
                let server = tokio::spawn(async move {
                    let socket = serve_order_startup(&listener).await;
                    script(socket, listener).await
                });
                let (registry, profile) =
                    super::super::super::transport::tests::fresh_test_registry();
                let login = LoginParameters::new(
                    "test-user".to_string(),
                    "test-password".to_string(),
                    "test-system".to_string(),
                    "FluxTrade".to_string(),
                    "0.1.0".to_string(),
                    Plant::Order,
                )
                .unwrap()
                .with_session_registry(registry, profile);
                let (commands, command_rx) = mpsc::channel(8);
                let (event_tx, events) = std_mpsc::channel();
                let (generation, connects) =
                    (Arc::new(AtomicU64::new(0)), Arc::<AtomicU64>::default());
                let counted = Arc::clone(&connects);
                let runtime_generation = Arc::clone(&generation);
                let task = tokio::spawn(run_with_connector(
                    ProfileLease::acquire(&format!(
                        "order-snapshot-{}",
                        LEASES.fetch_add(1, Ordering::AcqRel)
                    ))
                    .unwrap(),
                    command_rx,
                    event_tx,
                    Arc::new(AtomicBool::new(false)),
                    Arc::clone(&generation),
                    std_mpsc::sync_channel(1).0,
                    None,
                    Arc::default(),
                    move || {
                        let first = counted.fetch_add(1, Ordering::AcqRel) == 0;
                        let runtime = RuntimeConfig {
                            url: url.clone(),
                            login: login.clone(),
                        };
                        async move {
                            let mut prepared =
                                connect_and_prepare_runtime(runtime, Some("ACCOUNT")).await?;
                            if fail_first_send && first {
                                prepared.0.fail_next_send_for_test();
                            }
                            Ok(prepared)
                        }
                    },
                    outside_maintenance,
                ));
                timeout(Duration::from_secs(3), async {
                    while generation.load(Ordering::Acquire) == 0 {
                        tokio::time::sleep(Duration::from_millis(10)).await;
                    }
                })
                .await
                .unwrap();
                Self {
                    commands,
                    events,
                    generation: runtime_generation,
                    connects,
                    task,
                    server,
                }
            }

            async fn send<T>(
                &self,
                command: impl FnOnce(Instant, Reply<T>) -> Command,
            ) -> std_mpsc::Receiver<Result<T>> {
                let (reply, receiver) = std_mpsc::sync_channel(1);
                let deadline = Instant::now() + COMMAND_TIMEOUT;
                self.commands.send(command(deadline, reply)).await.unwrap();
                receiver
            }

            async fn snapshot(&self) -> std_mpsc::Receiver<Result<(OrderStage, u64)>> {
                self.send(|deadline, reply| Command::Snapshot {
                    account_id: None,
                    fills: None,
                    deadline,
                    reply,
                })
                .await
            }

            async fn lookup(&self) -> Result<Vec<OrderSnapshot>> {
                wait(self.lookup_sent().await)
            }

            async fn lookup_sent(&self) -> std_mpsc::Receiver<Result<Vec<OrderSnapshot>>> {
                self.send(|deadline, reply| Command::Lookup {
                    client_order_id: "client-1".into(),
                    exchange: "CME".into(),
                    symbol: "NQU6".into(),
                    deadline,
                    reply,
                })
                .await
            }

            /// Waits up to 8 s (logout budget, backoff) for the second connect attempt; the
            /// caller asserts the outcome.
            async fn reconnected(&self) {
                let _ = timeout(Duration::from_secs(8), async {
                    while self.connects.load(Ordering::Acquire) < 2 {
                        tokio::time::sleep(Duration::from_millis(10)).await;
                    }
                })
                .await;
            }

            /// Checks one ORDER login and that the client wrote nothing beyond the script.
            async fn finish(self) {
                self.finish_with(1).await;
            }

            async fn finish_with(self, connects: u64) {
                let mut socket = timeout(Duration::from_secs(5), self.server)
                    .await
                    .expect("server script finished")
                    .unwrap();
                let extra = timeout(Duration::from_millis(200), socket.next()).await;
                assert!(extra.is_err(), "client wrote {extra:?}");
                assert!(!self.task.is_finished(), "runtime stopped");
                assert_eq!(self.connects.load(Ordering::Acquire), connects);
                // Awaiting the aborted task drops it, and with it the profile lease.
                self.task.abort();
                assert!(self.task.await.unwrap_err().is_cancelled());
            }
        }

        include!("order_runtime/resident_line_tests.rs");

        fn wait<T>(reply: std_mpsc::Receiver<Result<T>>) -> Result<T> {
            reply.recv_timeout(Duration::from_secs(5)).unwrap()
        }

        fn login_info(key: String, rp_code: &str) -> Vec<u8> {
            codec::encode(&protocol::ResponseLoginInfo {
                template_id: 301,
                user_msg: vec![key],
                rp_code: vec![rp_code.into()],
                ..Default::default()
            })
            .unwrap()
        }

        fn baskets(orders: &[OrderSnapshot]) -> Vec<&str> {
            orders
                .iter()
                .map(|order| order.basket_id.as_str())
                .collect()
        }

        /// D1 oracle: the same script answered on a dedicated quiet ORDER line.
        async fn dedicated_stage() -> OrderStage {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let profile = config::TestProfile::for_loopback(listener.local_addr().unwrap());
            let server = tokio::spawn(async move {
                let mut socket = serve_handshake(&listener).await;
                send(&mut socket, heartbeat_response()).await;
                serve_accounts(&mut socket, vec![], None).await;
                show_orders(
                    &mut socket,
                    vec![snap("A", "ACCOUNT"), snap("B", "ACCOUNT")],
                )
                .await;
                socket
            });
            let runtime = config::load(&profile.profile, Plant::Order).unwrap();
            let mut connection =
                transport::connect(&runtime.url, runtime.login, Duration::from_secs(5))
                    .await
                    .unwrap();
            let stage = order_snapshot(&mut connection, None, None).await.unwrap();
            drop(server.await.unwrap());
            stage
        }

        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        async fn runtime_snapshot_on_held_connection() {
            let _guard = crate::process_guard::flock();
            let expected = dedicated_stage().await;
            let runtime = Runtime::start(|mut socket| async move {
                for _ in 0..2 {
                    serve_accounts(&mut socket, vec![], None).await;
                    let rows = vec![snap("A", "ACCOUNT"), snap("B", "ACCOUNT")];
                    show_orders(&mut socket, rows).await;
                }
                socket
            })
            .await;
            for _ in 0..2 {
                let stage = wait(runtime.snapshot().await).unwrap();
                assert_eq!(stage.0, expected);
                assert_eq!(baskets(&stage.0 .1), ["A", "B"]);
            }
            runtime.finish().await;
        }

        fn exit_command(deadline: Instant, reply: Reply<()>) -> Command {
            Command::ExitPosition {
                position: ExitPosition {
                    exchange: "CME".into(),
                    symbol: "NQU6".into(),
                    window_name: None,
                },
                deadline,
                reply,
            }
        }

        fn cancel_command(deadline: Instant, reply: Reply<()>) -> Command {
            Command::Cancel {
                basket_id: "X".into(),
                deadline,
                reply,
            }
        }

        fn submit_command(close: bool) -> impl FnOnce(Instant, Reply<OrderAck>) -> Command {
            move |deadline, reply| Command::Submit {
                order: test_order(),
                close,
                deadline,
                reply,
            }
        }

        async fn answer_exit(socket: &mut Socket, key: String) {
            let response = protocol::ResponseExitPosition {
                template_id: 3505,
                user_msg: vec![key],
                rp_code: vec!["0".into()],
                ..Default::default()
            };
            send(socket, codec::encode(&response).unwrap()).await;
        }

        async fn answer_cancel(socket: &mut Socket, key: String) {
            let response = protocol::ResponseCancelOrder {
                template_id: 317,
                user_msg: vec![key],
                basket_id: Some("X".into()),
                rp_code: vec!["0".into()],
                ..Default::default()
            };
            send(socket, codec::encode(&response).unwrap()).await;
            let mut cancelled: protocol::ExchangeOrderNotification =
                codec::decode(&live("X")).unwrap();
            cancelled.status = Some("cancelled".into());
            send(socket, codec::encode(&cancelled).unwrap()).await;
        }

        async fn answer_submit(socket: &mut Socket, key: String, basket_id: &str) {
            let response = protocol::ResponseNewOrder {
                template_id: 313,
                user_msg: vec![key],
                rp_code: vec!["0".into()],
                basket_id: Some(basket_id.into()),
                ..Default::default()
            };
            send(socket, codec::encode(&response).unwrap()).await;
        }

        fn once<T: std::fmt::Debug>(reply: std_mpsc::Receiver<Result<T>>) -> String {
            let error = reply
                .recv_timeout(Duration::from_secs(5))
                .unwrap()
                .unwrap_err();
            assert!(reply.recv_timeout(Duration::from_secs(1)).is_err());
            error.to_string()
        }

        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        async fn closes_are_written_while_an_entry_and_a_lookup_wait() {
            let _guard = crate::process_guard::flock();
            let (on_wire, mut all_written) = tokio::sync::mpsc::unbounded_channel();
            let (release, released) = tokio::sync::oneshot::channel::<()>();
            let runtime = Runtime::start(|mut socket| async move {
                let lookup = request(&mut socket, 320).await;
                let entry = request(&mut socket, 312).await;
                let exit = request(&mut socket, 3504).await;
                let cancel = request(&mut socket, 316).await;
                let sized = request(&mut socket, 312).await;
                on_wire.send(()).unwrap();
                released.await.unwrap();
                answer_submit(&mut socket, sized, "S").await;
                answer_exit(&mut socket, exit).await;
                answer_cancel(&mut socket, cancel).await;
                answer_submit(&mut socket, entry, "E").await;
                send(&mut socket, snap("A", "ACCOUNT")).await;
                send(&mut socket, orders_done(lookup)).await;
                socket
            })
            .await;
            let lookup = runtime.lookup_sent().await;
            let entry = runtime.send(submit_command(false)).await;
            let exit = runtime.send(exit_command).await;
            let cancel = runtime.send(cancel_command).await;
            let sized = runtime.send(submit_command(true)).await;
            timeout(Duration::from_secs(5), all_written.recv())
                .await
                .expect("closes on the wire");
            assert!(entry.try_recv().is_err());
            release.send(()).unwrap();
            assert_eq!(wait(sized).unwrap().basket_id, "S");
            wait(exit).unwrap();
            wait(cancel).unwrap();
            assert_eq!(wait(entry).unwrap().basket_id, "E");
            assert_eq!(baskets(&wait(lookup).unwrap()), ["A"]);
            runtime.finish().await;
        }

        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        async fn rows_belong_to_the_question_of_the_next_321() {
            let _guard = crate::process_guard::flock();
            let runtime = Runtime::start(|mut socket| async move {
                let first = request(&mut socket, 320).await;
                let second = request(&mut socket, 320).await;
                send(&mut socket, snap("A", "ACCOUNT")).await;
                send(&mut socket, orders_done(first)).await;
                send(&mut socket, snap("B", "ACCOUNT")).await;
                send(&mut socket, orders_done(second)).await;
                let rejected = request(&mut socket, 320).await;
                let next = request(&mut socket, 320).await;
                let reject = protocol::Reject {
                    template_id: 75,
                    user_msg: vec![rejected],
                    rp_code: vec!["1".into()],
                };
                send(&mut socket, codec::encode(&reject).unwrap()).await;
                send(&mut socket, snap("C", "ACCOUNT")).await;
                send(&mut socket, orders_done(next)).await;
                socket
            })
            .await;
            for expected in [["A", "B"], ["", "C"]] {
                let first = runtime.lookup_sent().await;
                let second = runtime.lookup_sent().await;
                for (reply, expected) in [first, second].into_iter().zip(expected) {
                    match wait(reply) {
                        Ok(orders) => assert_eq!(baskets(&orders), [expected]),
                        Err(_) => assert_eq!(expected, ""),
                    }
                }
            }
            runtime.finish().await;
        }

        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        async fn lookup_beside_a_silent_lookup_is_found() {
            let _guard = crate::process_guard::flock();
            let runtime = Runtime::start(|mut socket| async move {
                request(&mut socket, 320).await;
                let second = request(&mut socket, 320).await;
                send(&mut socket, snap("B", "ACCOUNT")).await;
                send(&mut socket, orders_done(second)).await;
                socket
            })
            .await;
            let _silent = runtime.lookup_sent().await;
            let second = wait(runtime.lookup_sent().await).unwrap();
            assert!(!second.is_empty());
        }

        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        async fn lookup_after_an_expired_silent_lookup_is_never_absent() {
            let _guard = crate::process_guard::flock();
            let mut outcomes = Vec::new();
            for wait_ms in (400_u64..500).step_by(10) {
                let runtime = Runtime::start(|mut socket| async move {
                    request(&mut socket, 320).await;
                    let next = timeout(Duration::from_secs(3), socket.next()).await;
                    if let Ok(Some(Ok(Message::Binary(payload)))) = next {
                        if codec::template_id(&payload).unwrap() == 320 {
                            let key = codec::decode::<protocol::RequestShowOrders>(&payload)
                                .unwrap()
                                .user_msg[0]
                                .clone();
                            send(&mut socket, snap("B", "ACCOUNT")).await;
                            send(&mut socket, orders_done(key)).await;
                        }
                    }
                    socket
                })
                .await;
                let limit = Duration::from_millis(wait_ms);
                let (reply, first) = std_mpsc::sync_channel(1);
                let deadline = Instant::now() + limit;
                runtime
                    .commands
                    .send(Command::Lookup {
                        client_order_id: "client-1".into(),
                        exchange: "CME".into(),
                        symbol: "NQU6".into(),
                        deadline,
                        reply,
                    })
                    .await
                    .unwrap();
                let until = Instant::now() + limit;
                let caller_timed_out = loop {
                    if first.try_recv().is_ok() {
                        break false;
                    }
                    if Instant::now() >= until {
                        break true;
                    }
                    std::thread::sleep(Duration::from_micros(200));
                };
                let second = runtime.lookup_sent().await;
                let second = second.recv_timeout(Duration::from_secs(5)).unwrap();
                outcomes.push((
                    wait_ms,
                    caller_timed_out,
                    second.map(|o| !o.is_empty()).map_err(|e| e.to_string()),
                ));
                runtime.task.abort();
            }
            assert!(outcomes.iter().all(|o| o.2 != Ok(false)));
        }

        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        async fn lists_answered_out_of_order_reach_their_own_lookup() {
            let _guard = crate::process_guard::flock();
            let runtime = Runtime::start(|mut socket| async move {
                let first = request(&mut socket, 320).await;
                let second = request(&mut socket, 320).await;
                send(&mut socket, snap("B", "ACCOUNT")).await;
                send(&mut socket, orders_done(second)).await;
                send(&mut socket, snap("A", "ACCOUNT")).await;
                send(&mut socket, orders_done(first)).await;
                socket
            })
            .await;
            let first = runtime.lookup_sent().await;
            let second = runtime.lookup_sent().await;
            let second = wait(second);
            let first = first.recv_timeout(Duration::from_secs(2));
            assert!(!second.unwrap().is_empty() && !first.unwrap().unwrap().is_empty());
        }

        fn snap_351(basket_id: &str, symbol: &str) -> Vec<u8> {
            codec::encode(&protocol::RithmicOrderNotification {
                template_id: 351,
                is_snapshot: Some(true),
                user_tag: Some("client-1".into()),
                notify_type: Some(13),
                status: Some("open".into()),
                fcm_id: Some("FCM".into()),
                ib_id: Some("IB".into()),
                account_id: Some("ACCOUNT".into()),
                basket_id: Some(basket_id.into()),
                exchange: Some("CME".into()),
                symbol: (!symbol.is_empty()).then(|| symbol.into()),
                transaction_type: Some(1),
                quantity: Some(1),
                price: Some(20_001.25),
                price_type: Some(1),
                total_fill_size: Some(0),
                total_unfilled_size: Some(1),
                ..Default::default()
            })
            .unwrap()
        }

        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        async fn lookup_reads_352_and_351_rows_of_a_list() {
            let _guard = crate::process_guard::flock();
            for (rows, expected) in [
                (vec![snap_351("A", "NQU6"), snap("A", "ACCOUNT")], true),
                (vec![snap_351("A", "NQU6")], true),
            ] {
                let runtime = Runtime::start(|mut socket| async move {
                    let key = request(&mut socket, 320).await;
                    for row in rows {
                        send(&mut socket, row).await;
                    }
                    send(&mut socket, orders_done(key)).await;
                    socket
                })
                .await;
                let found = wait(runtime.lookup_sent().await).unwrap();
                assert_eq!(!found.is_empty(), expected);
                runtime.finish().await;
            }
        }

        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        async fn partial_rows_of_a_silent_lookup_do_not_stop_the_next_one() {
            let _guard = crate::process_guard::flock();
            for wait_ms in (400_u64..500).step_by(10) {
                let runtime = Runtime::start(|mut socket| async move {
                    request(&mut socket, 320).await;
                    send(&mut socket, snap("A", "ACCOUNT")).await;
                    let next = timeout(Duration::from_secs(3), socket.next()).await;
                    if let Ok(Some(Ok(Message::Binary(payload)))) = next {
                        if codec::template_id(&payload).unwrap() == 320 {
                            let key = codec::decode::<protocol::RequestShowOrders>(&payload)
                                .unwrap()
                                .user_msg[0]
                                .clone();
                            send(&mut socket, snap("A", "ACCOUNT")).await;
                            send(&mut socket, orders_done(key)).await;
                        }
                    }
                    socket
                })
                .await;
                let limit = Duration::from_millis(wait_ms);
                let (reply, first) = std_mpsc::sync_channel(1);
                runtime
                    .commands
                    .send(Command::Lookup {
                        client_order_id: "client-1".into(),
                        exchange: "CME".into(),
                        symbol: "NQU6".into(),
                        deadline: Instant::now() + limit,
                        reply,
                    })
                    .await
                    .unwrap();
                let until = Instant::now() + limit;
                while first.try_recv().is_err() && Instant::now() < until {
                    std::thread::sleep(Duration::from_micros(200));
                }
                let (reply, second) = std_mpsc::sync_channel(1);
                runtime
                    .commands
                    .send(Command::Lookup {
                        client_order_id: "client-1".into(),
                        exchange: "CME".into(),
                        symbol: "NQU6".into(),
                        deadline: Instant::now() + Duration::from_secs(5),
                        reply,
                    })
                    .await
                    .unwrap();
                let second = second.recv_timeout(Duration::from_secs(5)).unwrap();
                assert!(!matches!(&second, Ok(found) if found.is_empty()));
                tokio::time::sleep(Duration::from_millis(50)).await;
                assert!(runtime.events.try_recv().is_err());
                runtime.task.abort();
            }
        }

        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        async fn silent_snapshot_deadline_reconnects_once_and_clears_its_rows() {
            let _guard = crate::process_guard::flock();
            let runtime = Runtime::start_on(false, |mut socket, listener| async move {
                request(&mut socket, 3504).await;
                serve_accounts(&mut socket, vec![], None).await;
                request(&mut socket, 320).await;
                send(&mut socket, snap("A", "ACCOUNT")).await;
                let mut socket = serve_order_startup(&listener).await;
                let key = request(&mut socket, 320).await;
                send(&mut socket, orders_done(key)).await;
                serve_accounts(&mut socket, vec![], None).await;
                show_orders(&mut socket, vec![snap("C", "ACCOUNT")]).await;
                socket
            })
            .await;
            let exit = runtime.send(exit_command).await;
            let snapshot = runtime
                .send(|_, reply| Command::Snapshot {
                    account_id: None,
                    fills: None,
                    deadline: Instant::now() + Duration::from_millis(400),
                    reply,
                })
                .await;
            assert_eq!(
                wait(snapshot).unwrap_err().to_string(),
                "Rithmic ledger snapshot timed out"
            );
            assert_eq!(once(exit), "Rithmic order command result is ambiguous");
            runtime.reconnected().await;
            tokio::time::sleep(Duration::from_millis(200)).await;
            assert!(runtime.lookup().await.unwrap().is_empty());
            assert_eq!(
                baskets(&wait(runtime.snapshot().await).unwrap().0 .1),
                ["C"]
            );
            runtime.finish_with(2).await;
        }

        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        async fn lookup_ahead_of_a_snapshot_keeps_its_rows() {
            let _guard = crate::process_guard::flock();
            let runtime = Runtime::start(|mut socket| async move {
                let lookup = request(&mut socket, 320).await;
                serve_accounts(&mut socket, vec![], None).await;
                let stage = request(&mut socket, 320).await;
                send(&mut socket, snap("L", "ACCOUNT")).await;
                send(&mut socket, orders_done(lookup)).await;
                send(&mut socket, snap("S", "ACCOUNT")).await;
                send(&mut socket, orders_done(stage)).await;
                socket
            })
            .await;
            let lookup = runtime.lookup_sent().await;
            let snapshot = runtime.snapshot().await;
            assert_eq!(baskets(&wait(lookup).unwrap()), ["L"]);
            assert_eq!(baskets(&wait(snapshot).unwrap().0 .1), ["S"]);
            runtime.finish().await;
        }

        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        async fn reply_without_a_key_fails_the_only_pending_command_at_once() {
            let _guard = crate::process_guard::flock();
            let runtime = Runtime::start(|mut socket| async move {
                request(&mut socket, 312).await;
                let response = protocol::ResponseNewOrder {
                    template_id: 313,
                    rp_code: vec!["0".into()],
                    ..Default::default()
                };
                send(&mut socket, codec::encode(&response).unwrap()).await;
                socket
            })
            .await;
            let entry = runtime.send(submit_command(false)).await;
            let error = format!("{:#}", wait(entry).unwrap_err());
            assert!(error.contains("result is ambiguous"), "{error}");
            assert!(!error.contains("timed out"), "{error}");
            runtime.finish().await;
        }

        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        async fn snapshot_after_a_rejected_list_gets_its_own_completion() {
            let _guard = crate::process_guard::flock();
            let runtime = Runtime::start(|mut socket| async move {
                serve_accounts(&mut socket, vec![], None).await;
                let reject = protocol::Reject {
                    template_id: 75,
                    user_msg: vec![request(&mut socket, 320).await],
                    rp_code: vec!["1".into()],
                };
                send(&mut socket, codec::encode(&reject).unwrap()).await;
                serve_accounts(&mut socket, vec![], None).await;
                show_orders(&mut socket, vec![snap("C", "ACCOUNT")]).await;
                socket
            })
            .await;
            assert!(wait(runtime.snapshot().await).is_err());
            let second = runtime
                .send(|_, reply| Command::Snapshot {
                    account_id: None,
                    fills: None,
                    deadline: Instant::now() + Duration::from_secs(2),
                    reply,
                })
                .await;
            assert_eq!(baskets(&wait(second).unwrap().0 .1), ["C"]);
            runtime.finish().await;
        }

        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        async fn reply_without_a_key_is_ignored_with_two_pending_commands() {
            let _guard = crate::process_guard::flock();
            let runtime = Runtime::start(|mut socket| async move {
                let exit = request(&mut socket, 3504).await;
                request(&mut socket, 312).await;
                let unkeyed = protocol::ResponseExitPosition {
                    template_id: 3505,
                    rp_code: vec!["0".into()],
                    ..Default::default()
                };
                send(&mut socket, codec::encode(&unkeyed).unwrap()).await;
                answer_exit(&mut socket, exit).await;
                socket
            })
            .await;
            let exit = runtime.send(exit_command).await;
            let _entry = runtime.send(submit_command(false)).await;
            wait(exit).unwrap();
            runtime.finish().await;
        }

        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        async fn runtime_snapshot_goes_on_beside_closes_and_lookups() {
            let _guard = crate::process_guard::flock();
            let (started, mut in_flight) = tokio::sync::mpsc::unbounded_channel();
            let runtime = Runtime::start(|mut socket| async move {
                let login = request(&mut socket, 300).await;
                started.send(()).unwrap();
                let exit = request(&mut socket, 3504).await;
                let cancel = request(&mut socket, 316).await;
                answer_exit(&mut socket, exit).await;
                answer_cancel(&mut socket, cancel).await;
                let info = protocol::ResponseLoginInfo {
                    template_id: 301,
                    user_msg: vec![login],
                    rp_code: vec!["0".into()],
                    fcm_id: Some("FCM".into()),
                    ib_id: Some("IB".into()),
                    user_type: Some(3),
                    ..Default::default()
                };
                send(&mut socket, codec::encode(&info).unwrap()).await;
                let account = request(&mut socket, 302).await;
                let row = protocol::ResponseAccountList {
                    template_id: 303,
                    user_msg: vec![account.clone()],
                    rq_handler_rp_code: vec!["0".into()],
                    fcm_id: Some("FCM".into()),
                    ib_id: Some("IB".into()),
                    account_id: Some("ACCOUNT".into()),
                    ..Default::default()
                };
                send(&mut socket, codec::encode(&row).unwrap()).await;
                let done = protocol::ResponseAccountList {
                    template_id: 303,
                    user_msg: vec![account],
                    rp_code: vec!["0".into()],
                    ..Default::default()
                };
                send(&mut socket, codec::encode(&done).unwrap()).await;
                let stage = request(&mut socket, 320).await;
                started.send(()).unwrap();
                let lookup = request(&mut socket, 320).await;
                send(&mut socket, snap("S", "ACCOUNT")).await;
                send(&mut socket, orders_done(stage)).await;
                send(&mut socket, snap("L", "ACCOUNT")).await;
                send(&mut socket, orders_done(lookup)).await;
                serve_accounts(&mut socket, vec![], None).await;
                show_orders(&mut socket, vec![snap("T", "ACCOUNT")]).await;
                socket
            })
            .await;
            let snapshot = runtime.snapshot().await;
            let second = runtime.snapshot().await;
            in_flight.recv().await.unwrap();
            let exit = runtime.send(exit_command).await;
            let cancel = runtime.send(cancel_command).await;
            wait(exit).unwrap();
            wait(cancel).unwrap();
            in_flight.recv().await.unwrap();
            let lookup = runtime.lookup_sent().await;
            assert_eq!(baskets(&wait(snapshot).unwrap().0 .1), ["S"]);
            assert_eq!(baskets(&wait(lookup).unwrap()), ["L"]);
            assert_eq!(baskets(&wait(second).unwrap().0 .1), ["T"]);
            let event = runtime.events.recv_timeout(Duration::from_secs(1)).unwrap();
            assert_eq!(event.unwrap().basket_id, "X");
            runtime.finish().await;
        }

        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        async fn reconnect_reports_every_pending_once_and_the_sized_close_skips_the_gate() {
            let _guard = crate::process_guard::flock();
            let runtime = Runtime::start_on(false, |mut socket, listener| async move {
                request(&mut socket, 312).await;
                request(&mut socket, 3504).await;
                request(&mut socket, 316).await;
                request(&mut socket, 320).await;
                request(&mut socket, 300).await;
                drop(socket);
                let mut socket = serve_order_startup(&listener).await;
                let sized = request(&mut socket, 312).await;
                answer_submit(&mut socket, sized, "S").await;
                let key = request(&mut socket, 320).await;
                send(&mut socket, snap("A", "ACCOUNT")).await;
                send(&mut socket, orders_done(key)).await;
                socket
            })
            .await;
            let entry = runtime.send(submit_command(false)).await;
            let exit = runtime.send(exit_command).await;
            let cancel = runtime.send(cancel_command).await;
            let lookup = runtime.lookup_sent().await;
            let snapshot = runtime.snapshot().await;
            let waiting = runtime.snapshot().await;
            let lost = "Rithmic order command result is ambiguous";
            for error in [
                once(entry),
                once(exit),
                once(cancel),
                once(lookup),
                once(snapshot),
                once(waiting),
            ] {
                assert_eq!(error, lost);
            }
            runtime.reconnected().await;
            tokio::time::sleep(Duration::from_millis(500)).await;
            assert_eq!(
                once(runtime.send(submit_command(false)).await),
                "Rithmic order submission is blocked until reconciliation"
            );
            let sized = runtime.send(submit_command(true)).await;
            assert_eq!(wait(sized).unwrap().basket_id, "S");
            assert_eq!(baskets(&runtime.lookup().await.unwrap()), ["A"]);
            runtime.finish_with(2).await;
        }

        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        async fn silent_command_expires_alone_and_triggers_one_reconcile() {
            let _guard = crate::process_guard::flock();
            let (answer, answered) = tokio::sync::oneshot::channel();
            let runtime = Runtime::start(|mut socket| async move {
                request(&mut socket, 312).await;
                let exit = request(&mut socket, 3504).await;
                answered.await.unwrap();
                answer_exit(&mut socket, exit).await;
                socket
            })
            .await;
            let (reply, entry) = std_mpsc::sync_channel(1);
            runtime
                .commands
                .send(submit_command(false)(
                    Instant::now() + Duration::from_millis(100),
                    reply,
                ))
                .await
                .unwrap();
            let exit = runtime.send(exit_command).await;
            assert_eq!(
                once(entry),
                "Rithmic order command timed out; result is ambiguous"
            );
            assert_eq!(runtime.generation.load(Ordering::Acquire), 2);
            answer.send(()).unwrap();
            wait(exit).unwrap();
            assert_eq!(runtime.generation.load(Ordering::Acquire), 2);
            assert!(runtime.events.try_recv().is_err());
            runtime.finish().await;
        }

        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        async fn silent_lookup_reconnects_once_and_a_snapshot_works() {
            let _guard = crate::process_guard::flock();
            let runtime = Runtime::start_on(false, |mut socket, listener| async move {
                request(&mut socket, 3504).await;
                request(&mut socket, 320).await;
                send(&mut socket, snap("A", "ACCOUNT")).await;
                let mut socket = serve_order_startup(&listener).await;
                serve_accounts(&mut socket, vec![], None).await;
                show_orders(&mut socket, vec![snap("C", "ACCOUNT")]).await;
                socket
            })
            .await;
            let exit = runtime.send(exit_command).await;
            let lookup = runtime
                .send(|_, reply| Command::Lookup {
                    client_order_id: "client-1".into(),
                    exchange: "CME".into(),
                    symbol: "NQU6".into(),
                    deadline: Instant::now() + Duration::from_millis(300),
                    reply,
                })
                .await;
            assert_eq!(
                once(lookup),
                "Rithmic order command timed out; result is ambiguous"
            );
            assert_eq!(once(exit), "Rithmic order command result is ambiguous");
            runtime.reconnected().await;
            tokio::time::sleep(Duration::from_millis(200)).await;
            assert_eq!(
                baskets(&wait(runtime.snapshot().await).unwrap().0 .1),
                ["C"]
            );
            assert_eq!(runtime.generation.load(Ordering::Acquire), 2);
            runtime.finish_with(2).await;
        }

        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        async fn silent_snapshot_stage_reconnects_once_and_a_snapshot_works() {
            let _guard = crate::process_guard::flock();
            let runtime = Runtime::start_on(false, |mut socket, listener| async move {
                request(&mut socket, 300).await;
                let mut next = serve_order_startup(&listener).await;
                serve_accounts(&mut next, vec![], None).await;
                show_orders(&mut next, vec![snap("C", "ACCOUNT")]).await;
                drop(socket);
                next
            })
            .await;
            let silent = runtime
                .send(|_, reply| Command::Snapshot {
                    account_id: None,
                    fills: None,
                    deadline: Instant::now() + Duration::from_secs(60),
                    reply,
                })
                .await;
            let error = silent
                .recv_timeout(Duration::from_secs(45))
                .unwrap()
                .unwrap_err();
            assert_eq!(
                error.downcast_ref::<LedgerSnapshotFailure>(),
                Some(&LedgerSnapshotFailure::ORDER_LOGIN_INFO)
            );
            runtime.reconnected().await;
            tokio::time::sleep(Duration::from_millis(200)).await;
            assert_eq!(
                baskets(&wait(runtime.snapshot().await).unwrap().0 .1),
                ["C"]
            );
            runtime.finish_with(2).await;
        }

        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        async fn undecodable_message_keeps_the_line_and_stops_entries() {
            let _guard = crate::process_guard::flock();
            let missing_notify_type = codec::encode(&protocol::ExchangeOrderNotification {
                template_id: 352,
                is_snapshot: Some(false),
                ..Default::default()
            })
            .unwrap();
            for bad in [
                Message::Binary(missing_notify_type.into()),
                Message::Binary(vec![0xff, 0xff].into()),
                Message::Text("hello".into()),
            ] {
                let runtime = Runtime::start(|mut socket| async move {
                    request(&mut socket, 312).await;
                    socket.send(bad).await.unwrap();
                    let exit = request(&mut socket, 3504).await;
                    answer_exit(&mut socket, exit).await;
                    let close = request(&mut socket, 312).await;
                    answer_submit(&mut socket, close, "basket-2").await;
                    socket
                })
                .await;
                let entry = runtime.send(submit_command(false)).await;
                let error = runtime.events.recv_timeout(Duration::from_secs(5)).unwrap();
                assert_eq!(error.unwrap_err().to_string(), UNDECODABLE_MESSAGE);
                assert_eq!(
                    wait(runtime.send(submit_command(false)).await)
                        .unwrap_err()
                        .to_string(),
                    "Rithmic order submission is blocked until reconciliation"
                );
                wait(runtime.send(exit_command).await).unwrap();
                wait(runtime.send(submit_command(true)).await).unwrap();
                assert!(entry.try_recv().is_err());
                assert_eq!(runtime.generation.load(Ordering::Acquire), 1);
                runtime.finish().await;
            }
        }

        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        async fn undecodable_list_row_fails_the_lookup_and_keeps_the_line() {
            let _guard = crate::process_guard::flock();
            let runtime = Runtime::start(|mut socket| async move {
                let key = request(&mut socket, 320).await;
                send(&mut socket, snap("bad", "OTHER")).await;
                send(&mut socket, orders_done(key)).await;
                let exit = request(&mut socket, 3504).await;
                answer_exit(&mut socket, exit).await;
                socket
            })
            .await;
            assert_eq!(
                once(runtime.lookup_sent().await),
                "Rithmic order lookup result is ambiguous"
            );
            let error = runtime.events.recv_timeout(Duration::from_secs(5)).unwrap();
            assert_eq!(error.unwrap_err().to_string(), UNDECODABLE_MESSAGE);
            wait(runtime.send(exit_command).await).unwrap();
            runtime.finish().await;
        }

        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        async fn maintenance_reports_a_written_close_as_unknown() {
            let _guard = crate::process_guard::flock();
            for by_command in [true, false] {
                let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
                let url = format!("ws://{}", listener.local_addr().unwrap());
                let (written, close_written) = tokio::sync::oneshot::channel();
                let (flagged, maintenance_begun) = tokio::sync::oneshot::channel();
                let server = tokio::spawn(async move {
                    let mut socket = serve_order_startup(&listener).await;
                    request(&mut socket, 3504).await;
                    written.send(()).unwrap();
                    maintenance_begun.await.unwrap();
                    if !by_command {
                        send(&mut socket, live("X")).await;
                    }
                    socket
                });
                let (registry, profile) =
                    super::super::super::transport::tests::fresh_test_registry();
                let login = LoginParameters::new(
                    "test-user".to_string(),
                    "test-password".to_string(),
                    "test-system".to_string(),
                    "FluxTrade".to_string(),
                    "0.1.0".to_string(),
                    Plant::Order,
                )
                .unwrap()
                .with_session_registry(registry, profile);
                let (mut connection, account, user_type, routes) =
                    connect_and_prepare_runtime(RuntimeConfig { url, login }, Some("ACCOUNT"))
                        .await
                        .unwrap();
                let (commands, mut command_rx) = mpsc::channel(2);
                let (events, _received) = std_mpsc::channel();
                let (reply, exit) = std_mpsc::sync_channel(1);
                commands
                    .send(exit_command(Instant::now() + COMMAND_TIMEOUT, reply))
                    .await
                    .unwrap();
                let inside = AtomicBool::new(false);
                let maintenance_now = || {
                    if inside.load(Ordering::Acquire) {
                        chrono::DateTime::parse_from_rfc3339("2026-09-20T16:00:00Z")
                            .unwrap()
                            .with_timezone(&Utc)
                    } else {
                        outside_maintenance()
                    }
                };
                let generation = AtomicU64::new(1);
                let event_sequence = AtomicU64::new(0);
                let line = LineStop::default();
                let actor = run_connected(
                    &mut connection,
                    &account,
                    user_type,
                    &routes,
                    &mut command_rx,
                    &events,
                    ConnectedPolicy {
                        submissions_allowed: true,
                        maintenance_now: &maintenance_now,
                        generation: &generation,
                        event_sequence: &event_sequence,
                        line: &line,
                    },
                );
                let trigger = async {
                    close_written.await.unwrap();
                    inside.store(true, Ordering::Release);
                    if by_command {
                        let (reply, _entry) = std_mpsc::sync_channel(1);
                        commands
                            .send(submit_command(false)(
                                Instant::now() + COMMAND_TIMEOUT,
                                reply,
                            ))
                            .await
                            .unwrap();
                    }
                    flagged.send(()).unwrap();
                };
                let (ended, ()) = tokio::join!(actor, trigger);
                assert_eq!(ended, ConnectedExit::Maintenance);
                assert_eq!(
                    once(exit),
                    "Rithmic order runtime paused for maintenance; result is ambiguous"
                );
                server.await.unwrap();
            }
        }

        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        async fn failed_send_of_a_close_is_unknown_and_the_runtime_stays() {
            let _guard = crate::process_guard::flock();
            let runtime = Runtime::start_on(true, |first, listener| async move {
                let next = serve_order_startup(&listener).await;
                drop(first);
                next
            })
            .await;
            let close = runtime.send(submit_command(true)).await;
            assert!(once(close).contains("result is ambiguous"));
            runtime.reconnected().await;
            tokio::time::sleep(Duration::from_millis(200)).await;
            assert!(runtime.events.try_recv().is_err());
            runtime.finish_with(2).await;
        }

        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        async fn shutdown_during_a_snapshot_reports_every_pending_once() {
            let _guard = crate::process_guard::flock();
            let (started, mut in_flight) = tokio::sync::mpsc::unbounded_channel();
            let runtime = Runtime::start(|mut socket| async move {
                request(&mut socket, 3504).await;
                request(&mut socket, 300).await;
                started.send(()).unwrap();
                socket
            })
            .await;
            let exit = runtime.send(exit_command).await;
            let snapshot = runtime.snapshot().await;
            let waiting = runtime.snapshot().await;
            in_flight.recv().await.unwrap();
            runtime.commands.send(Command::Shutdown).await.unwrap();
            for error in [once(exit), once(snapshot), once(waiting)] {
                assert_eq!(error, "Rithmic order runtime stopped");
            }
            timeout(Duration::from_secs(5), runtime.task)
                .await
                .unwrap()
                .unwrap();
        }

        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        async fn heartbeats_during_a_snapshot_count_towards_stability() {
            let _guard = crate::process_guard::flock();
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let url = format!("ws://{}", listener.local_addr().unwrap());
            let server = tokio::spawn(async move {
                let mut socket = serve_order_startup_with_heartbeat(&listener, 1.0).await;
                let mut heartbeats = 0;
                while heartbeats < 2 {
                    let Ok(Some(Ok(Message::Binary(payload)))) =
                        timeout(Duration::from_secs(5), socket.next()).await
                    else {
                        panic!("expected a snapshot request or a heartbeat");
                    };
                    if codec::template_id(&payload).unwrap() == 18 {
                        send(&mut socket, heartbeat_response()).await;
                        heartbeats += 1;
                    }
                }
                tokio::time::sleep(Duration::from_millis(200)).await;
            });
            let (registry, profile) = super::super::super::transport::tests::fresh_test_registry();
            let login = LoginParameters::new(
                "test-user".to_string(),
                "test-password".to_string(),
                "test-system".to_string(),
                "FluxTrade".to_string(),
                "0.1.0".to_string(),
                Plant::Order,
            )
            .unwrap()
            .with_session_registry(registry, profile);
            let (mut connection, account, user_type, routes) =
                connect_and_prepare_runtime(RuntimeConfig { url, login }, Some("ACCOUNT"))
                    .await
                    .unwrap();
            let (commands, mut command_rx) = mpsc::channel(1);
            let (events, _received) = std_mpsc::channel();
            let (reply, snapshot) = std_mpsc::sync_channel(1);
            commands
                .send(Command::Snapshot {
                    account_id: None,
                    fills: None,
                    deadline: Instant::now() + COMMAND_TIMEOUT,
                    reply,
                })
                .await
                .unwrap();
            let exit = run_connected(
                &mut connection,
                &account,
                user_type,
                &routes,
                &mut command_rx,
                &events,
                ConnectedPolicy {
                    submissions_allowed: true,
                    maintenance_now: &outside_maintenance,
                    generation: &AtomicU64::new(0),
                    event_sequence: &AtomicU64::new(0),
                    line: &LineStop::default(),
                },
            )
            .await;
            assert_eq!(
                exit,
                ConnectedExit::Retry {
                    connection_stable: true
                }
            );
            assert!(wait(snapshot).is_err());
            server.await.unwrap();
        }

        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        async fn runtime_snapshot_expired_or_failed() {
            let _guard = crate::process_guard::flock();
            let runtime = Runtime::start_on(false, |mut socket, listener| async move {
                // Nothing is written for the expired snapshot: the first request is this login.
                let login = request(&mut socket, 300).await;
                send(&mut socket, login_info(login, "1")).await;
                show_orders(&mut socket, vec![snap("A", "ACCOUNT")]).await;
                request(&mut socket, 300).await;
                let mut socket = serve_order_startup(&listener).await;
                show_orders(&mut socket, vec![snap("A", "ACCOUNT")]).await;
                socket
            })
            .await;
            let expired = runtime
                .send(|_, reply| Command::Snapshot {
                    account_id: None,
                    fills: None,
                    deadline: Instant::now(),
                    reply,
                })
                .await;
            let error = wait(expired).unwrap_err();
            assert_eq!(error.to_string(), "Rithmic ledger snapshot command expired");

            let error = wait(runtime.snapshot().await).unwrap_err();
            assert_eq!(
                error.downcast_ref::<LedgerSnapshotFailure>(),
                Some(&LedgerSnapshotFailure::ORDER_LOGIN_INFO)
            );
            assert_eq!(baskets(&runtime.lookup().await.unwrap()), ["A"]);

            let late = runtime
                .send(|_, reply| Command::Snapshot {
                    account_id: None,
                    fills: None,
                    deadline: Instant::now() + Duration::from_millis(200),
                    reply,
                })
                .await;
            let error = wait(late).unwrap_err();
            assert_eq!(error.to_string(), "Rithmic ledger snapshot timed out");
            runtime.reconnected().await;
            tokio::time::sleep(Duration::from_millis(200)).await;
            assert_eq!(baskets(&runtime.lookup().await.unwrap()), ["A"]);
            runtime.finish_with(2).await;
        }

        /// The snapshot ends on the OTHER-account row; B and its completion are left over.
        async fn early_end(socket: &mut Socket) -> String {
            serve_accounts(socket, vec![], None).await;
            let key = request(socket, 320).await;
            send(socket, snap("A", "ACCOUNT")).await;
            send(socket, snap("bad", "OTHER")).await;
            key
        }

        fn orders_done(key: String) -> Vec<u8> {
            let done = protocol::ResponseShowOrders {
                template_id: 321,
                user_msg: vec![key],
                rp_code: vec!["0".into()],
            };
            codec::encode(&done).unwrap()
        }

        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        async fn lookup_after_early_ended_snapshot_gets_its_rows() {
            let _guard = crate::process_guard::flock();
            let runtime = Runtime::start(|mut socket| async move {
                let key = early_end(&mut socket).await;
                send(&mut socket, snap("B", "ACCOUNT")).await;
                send(&mut socket, orders_done(key)).await;
                show_orders(&mut socket, vec![snap("C", "ACCOUNT")]).await;
                socket
            })
            .await;
            let error = format!("{:#}", wait(runtime.snapshot().await).unwrap_err());
            assert!(error.contains("account mismatch"), "{error}");
            assert_eq!(baskets(&runtime.lookup().await.unwrap()), ["C"]);
            runtime.finish().await;
        }

        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        async fn second_snapshot_ignores_old_leftovers() {
            let _guard = crate::process_guard::flock();
            let runtime = Runtime::start(|mut socket| async move {
                serve_accounts(&mut socket, vec![], None).await;
                let key = request(&mut socket, 320).await;
                let unfinished = protocol::Reject {
                    template_id: 75,
                    user_msg: vec![key.clone()],
                    rp_code: vec![],
                };
                send(&mut socket, codec::encode(&unfinished).unwrap()).await;
                let leftovers = vec![snap("B", "ACCOUNT"), orders_done(key)];
                serve_accounts(&mut socket, leftovers, None).await;
                show_orders(&mut socket, vec![snap("C", "ACCOUNT")]).await;
                socket
            })
            .await;
            assert!(wait(runtime.snapshot().await).is_err());
            assert_eq!(
                baskets(&wait(runtime.snapshot().await).unwrap().0 .1),
                ["C"]
            );
            runtime.finish().await;
        }

        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        async fn reject_closes_open_show_orders() {
            let _guard = crate::process_guard::flock();
            let runtime = Runtime::start(|mut socket| async move {
                serve_accounts(&mut socket, vec![], None).await;
                let reject = protocol::Reject {
                    template_id: 75,
                    user_msg: vec![request(&mut socket, 320).await],
                    rp_code: vec!["1".into(), "rejected".into()],
                };
                send(&mut socket, codec::encode(&reject).unwrap()).await;
                show_orders(&mut socket, vec![snap("C", "ACCOUNT")]).await;
                socket
            })
            .await;
            assert!(wait(runtime.snapshot().await).is_err());
            assert_eq!(baskets(&runtime.lookup().await.unwrap()), ["C"]);
            runtime.finish().await;
        }

        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        async fn snapshot_line_failure_stops_runtime_as_run_connected() {
            let _guard = crate::process_guard::flock();
            let runtime = Runtime::start(|mut socket| async move {
                request(&mut socket, 300).await;
                send(&mut socket, heartbeat_response()).await;
                socket
            })
            .await;
            assert!(wait(runtime.snapshot().await).is_err());
            let error = runtime.events.recv_timeout(Duration::from_secs(5)).unwrap();
            assert_eq!(
                error.unwrap_err().to_string(),
                "Rithmic order session terminated without reconnect"
            );
            timeout(Duration::from_secs(5), runtime.task)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(runtime.connects.load(Ordering::Acquire), 1);
            assert!(runtime.events.try_recv().is_err());
        }

        async fn two_lists(first: Vec<Vec<u8>>, second: Vec<Vec<u8>>) -> Option<OrderSnapshot> {
            let runtime = Runtime::start(|mut socket| async move {
                request(&mut socket, 320).await;
                let next = request(&mut socket, 320).await;
                for row in first.into_iter().chain(second) {
                    send(&mut socket, row).await;
                }
                send(&mut socket, orders_done(next)).await;
                socket
            })
            .await;
            let _silent = runtime.lookup_sent().await;
            let found = wait(runtime.lookup_sent().await).unwrap();
            runtime.finish().await;
            found.into_iter().next()
        }

        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        async fn newest_row_wins_and_a_351_never_replaces_a_352() {
            let _guard = crate::process_guard::flock();
            let mut newer: protocol::ExchangeOrderNotification =
                codec::decode(&snap("A", "ACCOUNT")).unwrap();
            newer.quantity = Some(7);
            let newer = codec::encode(&newer).unwrap();
            let found = two_lists(vec![snap("A", "ACCOUNT")], vec![newer]).await;
            assert_eq!(found.unwrap().quantity, 7.into());
            let row = vec![snap("A", "ACCOUNT"), snap_351("A", "NQU6")];
            assert!(two_lists(vec![], row).await.is_some());
        }

        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        async fn snapshot_keeps_every_basket() {
            let _guard = crate::process_guard::flock();
            let runtime = Runtime::start(|mut socket| async move {
                serve_accounts(&mut socket, vec![], None).await;
                let rows = vec![
                    snap("A", "ACCOUNT"),
                    snap("B", "ACCOUNT"),
                    snap_351("C", "NQU6"),
                ];
                show_orders(&mut socket, rows).await;
                socket
            })
            .await;
            let orders = wait(runtime.snapshot().await).unwrap().0 .1;
            assert_eq!(baskets(&orders), ["A", "B", "C"]);
            runtime.finish().await;
        }

        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        async fn snapshot_runs_with_pending_lookup() {
            let _guard = crate::process_guard::flock();
            let runtime = Runtime::start(|mut socket| async move {
                let key = request(&mut socket, 320).await;
                let lookup = vec![snap("A", "ACCOUNT"), orders_done(key)];
                serve_accounts(&mut socket, lookup, None).await;
                show_orders(&mut socket, vec![snap("C", "ACCOUNT")]).await;
                socket
            })
            .await;
            let lookup = runtime.lookup_sent().await;
            let snapshot = runtime.snapshot().await;
            assert_eq!(baskets(&wait(lookup).unwrap()), ["A"]);
            assert_eq!(baskets(&wait(snapshot).unwrap().0 .1), ["C"]);
            runtime.finish().await;
        }

        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        async fn snapshot_reaps_expired_pending() {
            let _guard = crate::process_guard::flock();
            let runtime = Runtime::start_on(false, |mut socket, listener| async move {
                // Neither the Lookup nor the snapshot's login request is answered.
                request(&mut socket, 320).await;
                request(&mut socket, 300).await;
                let mut socket = serve_order_startup(&listener).await;
                let exit = request(&mut socket, 3504).await;
                for (handler, done) in [(vec!["0".into()], vec![]), (vec![], vec!["0".into()])] {
                    let response = protocol::ResponseExitPosition {
                        template_id: 3505,
                        user_msg: vec![exit.clone()],
                        rq_handler_rp_code: handler,
                        rp_code: done,
                        ..Default::default()
                    };
                    send(&mut socket, codec::encode(&response).unwrap()).await;
                }
                socket
            })
            .await;
            let lookup = runtime
                .send(|_, reply| Command::Lookup {
                    client_order_id: "client-1".into(),
                    exchange: "CME".into(),
                    symbol: "NQU6".into(),
                    deadline: Instant::now() + Duration::from_millis(300),
                    reply,
                })
                .await;
            let snapshot = runtime.snapshot().await;
            tokio::time::sleep(Duration::from_millis(600)).await;
            runtime.reconnected().await;
            let exit = runtime
                .send(|deadline, reply| Command::ExitPosition {
                    position: ExitPosition {
                        exchange: "CME".into(),
                        symbol: "NQU6".into(),
                        window_name: None,
                    },
                    deadline,
                    reply,
                })
                .await;
            wait(exit).unwrap();
            let error = wait(lookup).unwrap_err();
            assert_eq!(
                error.to_string(),
                "Rithmic order command timed out; result is ambiguous"
            );
            assert!(wait(snapshot).is_err());
            runtime.finish_with(2).await;
        }

        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        async fn stage_write_error_retry_exits() {
            let _guard = crate::process_guard::flock();
            let runtime = Runtime::start_on(true, |mut socket, listener| async move {
                // The show_orders write after these two answers fails before the wire.
                serve_accounts(&mut socket, vec![], None).await;
                let mut socket = serve_order_startup(&listener).await;
                let key = request(&mut socket, 320).await;
                send(&mut socket, snap("A", "ACCOUNT")).await;
                send(&mut socket, orders_done(key)).await;
                serve_accounts(&mut socket, vec![], None).await;
                show_orders(&mut socket, vec![snap("C", "ACCOUNT")]).await;
                socket
            })
            .await;
            assert!(wait(runtime.snapshot().await).is_err());
            runtime.reconnected().await;
            assert_eq!(baskets(&runtime.lookup().await.unwrap()), ["A"]);
            assert_eq!(
                baskets(&wait(runtime.snapshot().await).unwrap().0 .1),
                ["C"]
            );
            runtime.finish_with(2).await;
        }

        fn row_352(basket_id: &str, client_id: &str) -> Vec<u8> {
            let mut row: protocol::ExchangeOrderNotification =
                codec::decode(&snap(basket_id, "ACCOUNT")).unwrap();
            (row.user_tag, row.quantity) = (Some(client_id.into()), Some(7));
            codec::encode(&row).unwrap()
        }

        fn row_351(basket_id: &str, client_id: &str) -> Vec<u8> {
            let mut row: protocol::RithmicOrderNotification =
                codec::decode(&snap_351(basket_id, "NQU6")).unwrap();
            row.user_tag = Some(client_id.into());
            codec::encode(&row).unwrap()
        }

        fn bad_row(client_id: Option<&str>) -> Vec<u8> {
            let mut row: protocol::ExchangeOrderNotification =
                codec::decode(&snap("bad", "ACCOUNT")).unwrap();
            (row.user_tag, row.quantity) = (client_id.map(Into::into), None);
            codec::encode(&row).unwrap()
        }

        type Found = Result<Vec<(String, i64)>>;

        async fn look_up(runtime: &Runtime, client_order_id: &str) -> std_mpsc::Receiver<Found> {
            let lookup = runtime
                .send(|deadline, reply| Command::Lookup {
                    client_order_id: client_order_id.into(),
                    exchange: "CME".into(),
                    symbol: "NQU6".into(),
                    deadline,
                    reply,
                })
                .await;
            let (tx, rx) = std_mpsc::sync_channel(1);
            std::thread::spawn(move || {
                let found = wait(lookup).map(|found| {
                    found
                        .into_iter()
                        .map(|o| (o.basket_id, o.quantity.to_string().parse().unwrap()))
                        .collect()
                });
                let _ = tx.send(found);
            });
            rx
        }

        async fn listed(client_order_id: &str, rows: Vec<Message>) -> (Found, usize) {
            let runtime = Runtime::start(|mut socket| async move {
                let key = request(&mut socket, 320).await;
                for row in rows {
                    socket.send(row).await.unwrap();
                }
                send(&mut socket, orders_done(key)).await;
                let exit = request(&mut socket, 3504).await;
                answer_exit(&mut socket, exit).await;
                socket
            })
            .await;
            let found = wait(look_up(&runtime, client_order_id).await);
            wait(runtime.send(exit_command).await).unwrap();
            let mut alerts = 0;
            while let Ok(event) = runtime.events.try_recv() {
                assert_eq!(event.unwrap_err().to_string(), UNDECODABLE_MESSAGE);
                alerts += 1;
            }
            runtime.finish().await;
            (found, alerts)
        }

        fn binary(rows: Vec<Vec<u8>>) -> Vec<Message> {
            rows.into_iter()
                .map(|row| Message::Binary(row.into()))
                .collect()
        }

        fn found(baskets: &[(&str, i64)]) -> Vec<(String, i64)> {
            baskets.iter().map(|(b, q)| (b.to_string(), *q)).collect()
        }

        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        async fn lookup_reads_351_and_352_of_a_basket_as_one_order() {
            let _guard = crate::process_guard::flock();
            let (a351, a352) = (row_351("A", "client-1"), row_352("A", "client-1"));
            for (rows, quantity) in [
                (vec![a351.clone()], 1),
                (vec![a351.clone(), a352.clone()], 7),
                (vec![a352, a351], 7),
            ] {
                let (orders, alerts) = listed("client-1", binary(rows)).await;
                assert_eq!(orders.unwrap(), found(&[("A", quantity)]));
                assert_eq!(alerts, 0);
            }
        }

        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        async fn snapshot_reads_351_and_352_of_a_basket_as_one_order() {
            let _guard = crate::process_guard::flock();
            let (a351, a352) = (row_351("A", "client-1"), row_352("A", "client-1"));
            for rows in [
                vec![a351.clone(), a352.clone(), row_351("B", "other")],
                vec![a352, a351, row_351("B", "other")],
            ] {
                let runtime = Runtime::start(|mut socket| async move {
                    serve_accounts(&mut socket, vec![], None).await;
                    show_orders(&mut socket, rows).await;
                    socket
                })
                .await;
                let orders = wait(runtime.snapshot().await).unwrap().0 .1;
                assert_eq!(baskets(&orders), ["A", "B"]);
                assert_eq!(orders[0].quantity, 7.into());
                runtime.finish().await;
            }
        }

        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        async fn bad_row_of_another_order_does_not_spoil_a_lookup() {
            let _guard = crate::process_guard::flock();
            let good = row_352("A", "client-1");
            for rows in [
                vec![bad_row(Some("other-1")), good.clone()],
                vec![good, bad_row(Some("other-1"))],
            ] {
                let (orders, alerts) = listed("client-1", binary(rows)).await;
                assert_eq!(orders.unwrap(), found(&[("A", 7)]));
                assert_eq!(alerts, 1);
            }
        }

        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        async fn bad_row_that_could_be_the_order_makes_the_lookup_ambiguous() {
            let _guard = crate::process_guard::flock();
            for bad in [
                Message::Binary(bad_row(Some("client-1")).into()),
                Message::Binary(bad_row(None).into()),
                Message::Binary(bad_row(Some("")).into()),
                Message::Binary(garbled_routing().into()),
                Message::Binary(vec![0xff, 0xff].into()),
                Message::Text("hello".into()),
            ] {
                let rows = vec![bad, Message::Binary(row_352("A", "client-1").into())];
                let (orders, alerts) = listed("client-1", rows).await;
                assert_eq!(
                    orders.unwrap_err().to_string(),
                    "Rithmic order lookup result is ambiguous"
                );
                assert!(alerts >= 1);
            }
        }

        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        async fn duplicate_id_or_wrong_instrument_is_ambiguous_and_the_line_stays() {
            let _guard = crate::process_guard::flock();
            let mut elsewhere: protocol::ExchangeOrderNotification =
                codec::decode(&row_352("A", "client-1")).unwrap();
            elsewhere.symbol = Some("ESU6".into());
            for rows in [
                vec![row_352("A", "client-1"), row_352("B", "client-1")],
                vec![row_352("A", "client-1"), row_351("B", "client-1")],
                vec![codec::encode(&elsewhere).unwrap()],
            ] {
                let (orders, _) = listed("client-1", binary(rows)).await;
                assert_eq!(
                    orders.unwrap_err().to_string(),
                    "Rithmic order lookup result is ambiguous"
                );
            }
        }

        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        async fn lookup_by_base_id_returns_every_attempt_in_attempt_order() {
            let _guard = crate::process_guard::flock();
            let base = "s-i-exit-100";
            let rows = vec![
                row_352("C", "s-i-exit.a10-100"),
                row_352("X", "s-i-exit-1000"),
                row_352("A", base),
                row_352("Y", "s-i-exit.a2-1001"),
                row_352("Z", "s-i-exit-10"),
                row_352("W", "s-i-exit.a02-100"),
                row_352("V", "s-i-exit.a1-100"),
                row_352("U", "s-i-exit2-100"),
                row_351("B", "s-i-exit.a2-100"),
            ];
            let (orders, alerts) = listed(base, binary(rows)).await;
            assert_eq!(orders.unwrap(), found(&[("A", 7), ("B", 1), ("C", 7)]));
            assert_eq!(alerts, 0);
            let twice = vec![
                row_352("A", "s-i-exit.a2-100"),
                row_352("B", "s-i-exit.a2-100"),
            ];
            assert!(listed(base, binary(twice)).await.0.is_err());
        }

        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        async fn absent_order_that_turns_up_later_is_found() {
            let _guard = crate::process_guard::flock();
            let runtime = Runtime::start(|mut socket| async move {
                let key = request(&mut socket, 320).await;
                send(&mut socket, orders_done(key)).await;
                let key = request(&mut socket, 320).await;
                send(&mut socket, row_352("A", "s-i-exit-100")).await;
                send(&mut socket, row_352("B", "s-i-exit.a2-100")).await;
                send(&mut socket, orders_done(key)).await;
                socket
            })
            .await;
            let first = wait(look_up(&runtime, "s-i-exit-100").await);
            assert_eq!(first.unwrap(), found(&[]));
            let second = wait(look_up(&runtime, "s-i-exit-100").await);
            assert_eq!(second.unwrap(), found(&[("A", 7), ("B", 7)]));
            assert!(runtime.events.try_recv().is_err());
            runtime.finish().await;
        }

        #[derive(Clone, PartialEq, prost::Message)]
        struct GarbledRouting {
            #[prost(int32, required, tag = "154467")]
            template_id: i32,
            #[prost(int32, required, tag = "110300")]
            basket_id: i32,
        }

        fn garbled_routing() -> Vec<u8> {
            codec::encode(&GarbledRouting {
                template_id: 352,
                basket_id: 1,
            })
            .unwrap()
        }

        fn fill_row(key: &str, fill_id: &str) -> Vec<u8> {
            codec::encode(&protocol::ResponseShowFillHistory {
                template_id: 3513,
                user_msg: vec![key.into()],
                rq_handler_rp_code: vec!["0".into()],
                fcm_id: Some("FCM".into()),
                ib_id: Some("IB".into()),
                account_id: Some("ACCOUNT".into()),
                basket_id: Some("F".into()),
                fill_id: Some(fill_id.into()),
                exchange: Some("CME".into()),
                symbol: Some("NQU6".into()),
                transaction_type: Some("B".into()),
                fill_size: Some(1),
                fill_price: Some(20_000.0),
                ..Default::default()
            })
            .unwrap()
        }

        fn fills_done(key: String) -> Vec<u8> {
            codec::encode(&protocol::ResponseShowFillHistory {
                template_id: 3513,
                user_msg: vec![key],
                rp_code: vec!["0".into()],
                ..Default::default()
            })
            .unwrap()
        }

        async fn with_fills(
            runtime: &Runtime,
            limit: Duration,
        ) -> std_mpsc::Receiver<Result<(OrderStage, u64)>> {
            let (reply, snapshot) = std_mpsc::sync_channel(1);
            let command = Command::Snapshot {
                account_id: None,
                fills: Some(FillWindow {
                    start_index: 1,
                    finish_index: 2,
                }),
                deadline: Instant::now() + limit,
                reply,
            };
            runtime.commands.send(command).await.unwrap();
            snapshot
        }

        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        async fn fills_beside_a_lookup_and_a_live_event_get_only_their_own_rows() {
            let _guard = crate::process_guard::flock();
            let (asked, fills_asked) = tokio::sync::oneshot::channel();
            let runtime = Runtime::start(|mut socket| async move {
                serve_accounts(&mut socket, vec![], None).await;
                show_orders(&mut socket, vec![snap("A", "ACCOUNT")]).await;
                let fills = request(&mut socket, 3512).await;
                asked.send(()).unwrap();
                let lookup = request(&mut socket, 320).await;
                send(&mut socket, snap("L", "ACCOUNT")).await;
                send(&mut socket, fill_row(&fills, "f1")).await;
                send(&mut socket, live("E")).await;
                send(&mut socket, fills_done(fills)).await;
                send(&mut socket, orders_done(lookup)).await;
                socket
            })
            .await;
            let snapshot = with_fills(&runtime, Duration::from_secs(5)).await;
            fills_asked.await.unwrap();
            let found = wait(runtime.lookup_sent().await);
            assert_eq!(baskets(&found.unwrap()), ["L"]);
            let (stage, _) = wait(snapshot).unwrap();
            assert_eq!(baskets(&stage.1), ["A"]);
            assert!(stage.2.is_empty());
            assert_eq!(stage.3.len(), 1);
            let event = runtime.events.recv_timeout(Duration::from_secs(2));
            assert_eq!(event.unwrap().unwrap().basket_id, "E");
            runtime.finish().await;
        }

        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        async fn each_question_has_its_own_limit_and_a_close_goes_on_beside_them() {
            let _guard = crate::process_guard::flock();
            const PAUSE: Duration = Duration::from_millis(300);
            let (asked, list_asked) = tokio::sync::oneshot::channel();
            let runtime = Runtime::start(|mut socket| async move {
                tokio::time::sleep(PAUSE).await;
                serve_accounts(&mut socket, vec![], None).await;
                let list = request(&mut socket, 320).await;
                asked.send(()).unwrap();
                let exit = request(&mut socket, 3504).await;
                answer_exit(&mut socket, exit).await;
                tokio::time::sleep(PAUSE).await;
                send(&mut socket, orders_done(list)).await;
                let fills = request(&mut socket, 3512).await;
                tokio::time::sleep(PAUSE).await;
                send(&mut socket, fills_done(fills)).await;
                socket
            })
            .await;
            let snapshot = with_fills(&runtime, Duration::from_millis(500)).await;
            list_asked.await.unwrap();
            wait(runtime.send(exit_command).await).unwrap();
            wait(snapshot).unwrap();
            runtime.finish().await;
        }

        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        async fn a_question_without_its_end_reconnects_once_even_while_rows_arrive() {
            let _guard = crate::process_guard::flock();
            for rows in [0, 6] {
                let runtime = Runtime::start_on(false, move |mut socket, listener| async move {
                    serve_accounts(&mut socket, vec![], None).await;
                    show_orders(&mut socket, vec![]).await;
                    let fills = request(&mut socket, 3512).await;
                    for row in 0..rows {
                        tokio::time::sleep(Duration::from_millis(200)).await;
                        let row = fill_row(&fills, &format!("f{row}"));
                        if socket.send(Message::Binary(row.into())).await.is_err() {
                            break;
                        }
                    }
                    if rows > 0 {
                        let _ = socket.send(Message::Binary(fills_done(fills).into())).await;
                    }
                    let mut socket = serve_order_startup(&listener).await;
                    serve_accounts(&mut socket, vec![], None).await;
                    show_orders(&mut socket, vec![snap("C", "ACCOUNT")]).await;
                    socket
                })
                .await;
                let silent = with_fills(&runtime, Duration::from_millis(500)).await;
                assert!(once(silent).contains("timed out"));
                runtime.reconnected().await;
                timeout(Duration::from_secs(3), async {
                    while runtime.generation.load(Ordering::Acquire) < 2 {
                        tokio::time::sleep(Duration::from_millis(10)).await;
                    }
                })
                .await
                .unwrap();
                let next = wait(runtime.snapshot().await).unwrap();
                assert_eq!(baskets(&next.0 .1), ["C"]);
                runtime.finish_with(2).await;
            }
        }

        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        async fn snapshot_sequence_belongs_to_the_last_order_list_question() {
            let _guard = crate::process_guard::flock();
            let runtime = Runtime::start(|mut socket| async move {
                serve_accounts(&mut socket, vec![], Some(live("BEFORE"))).await;
                show_orders(&mut socket, vec![snap("A", "ACCOUNT"), live("RETRIED")]).await;
                show_orders(&mut socket, vec![snap("A", "ACCOUNT")]).await;
                let fills = request(&mut socket, 3512).await;
                send(&mut socket, live("DURING")).await;
                send(&mut socket, fills_done(fills)).await;
                send(&mut socket, live("AFTER")).await;
                socket
            })
            .await;
            let (_, sequence) = wait(with_fills(&runtime, Duration::from_secs(5)).await).unwrap();
            let events: Vec<_> = (0..4)
                .map(|_| {
                    let event = runtime.events.recv_timeout(Duration::from_secs(2));
                    let event = event.unwrap().unwrap();
                    (event.basket_id, event.sequence > sequence)
                })
                .collect();
            let expected = [
                ("BEFORE", false),
                ("RETRIED", false),
                ("DURING", true),
                ("AFTER", true),
            ];
            assert_eq!(events, expected.map(|(b, kept)| (b.to_string(), kept)));
            runtime.finish().await;
        }

        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        async fn unreadable_message_between_questions_does_not_spoil_the_next_lookup() {
            let _guard = crate::process_guard::flock();
            let runtime = Runtime::start(|mut socket| async move {
                socket.send(Message::Text("hello".into())).await.unwrap();
                let key = request(&mut socket, 320).await;
                send(&mut socket, row_352("A", "client-1")).await;
                send(&mut socket, orders_done(key)).await;
                socket
            })
            .await;
            let alert = runtime.events.recv_timeout(Duration::from_secs(2));
            assert!(alert.unwrap().is_err());
            assert_eq!(baskets(&runtime.lookup().await.unwrap()), ["A"]);
            runtime.finish().await;
        }

        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        async fn unreadable_message_in_a_fill_question_fails_the_snapshot_and_the_line_stays() {
            let _guard = crate::process_guard::flock();
            for bad in [
                Message::Text("hello".into()),
                Message::Binary(vec![0xff, 0xff].into()),
            ] {
                let runtime = Runtime::start(|mut socket| async move {
                    serve_accounts(&mut socket, vec![], None).await;
                    show_orders(&mut socket, vec![snap("A", "ACCOUNT")]).await;
                    let fills = request(&mut socket, 3512).await;
                    socket.send(bad).await.unwrap();
                    send(&mut socket, fills_done(fills)).await;
                    let key = request(&mut socket, 320).await;
                    send(&mut socket, row_352("A", "client-1")).await;
                    send(&mut socket, orders_done(key)).await;
                    socket
                })
                .await;
                let snapshot = with_fills(&runtime, Duration::from_secs(5)).await;
                assert!(wait(snapshot).is_err());
                let alert = runtime.events.recv_timeout(Duration::from_secs(2));
                assert!(alert.unwrap().is_err());
                assert_eq!(baskets(&runtime.lookup().await.unwrap()), ["A"]);
                runtime.finish().await;
            }
        }

        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        async fn unreadable_message_for_a_lookup_does_not_fail_the_snapshot_beside_it() {
            let _guard = crate::process_guard::flock();
            let runtime = Runtime::start(|mut socket| async move {
                let lookup = request(&mut socket, 320).await;
                serve_accounts(&mut socket, vec![], None).await;
                let stage = request(&mut socket, 320).await;
                socket.send(Message::Text("hello".into())).await.unwrap();
                send(&mut socket, orders_done(lookup)).await;
                send(&mut socket, snap("S", "ACCOUNT")).await;
                send(&mut socket, orders_done(stage)).await;
                socket
            })
            .await;
            let lookup = runtime.lookup_sent().await;
            let snapshot = runtime.snapshot().await;
            assert!(wait(lookup).is_err());
            assert_eq!(baskets(&wait(snapshot).unwrap().0 .1), ["S"]);
            runtime.finish().await;
        }

        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        async fn event_sequence_goes_on_across_a_reconnect() {
            let _guard = crate::process_guard::flock();
            let runtime = Runtime::start_on(false, |mut socket, listener| async move {
                send(&mut socket, live("A")).await;
                socket.close(None).await.unwrap();
                let mut socket = serve_order_startup(&listener).await;
                send(&mut socket, live("B")).await;
                socket
            })
            .await;
            let sequences: Vec<_> = (0..2)
                .map(|_| {
                    let event = runtime.events.recv_timeout(Duration::from_secs(8));
                    event.unwrap().unwrap().sequence
                })
                .collect();
            assert_eq!(sequences, [1, 2]);
            runtime.finish_with(2).await;
        }
    }
}

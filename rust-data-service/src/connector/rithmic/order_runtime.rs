use super::{
    ledger::{AccountIdentity, OrderSnapshot, UserType},
    ledger_runtime::OrderStage,
    logout_finisher,
    order::{self, TradeRoute},
    order_command::{BracketOrder, ExitPosition, NewOrder, OrderAck, ProtectionModification},
    order_dispatch::{begin_command, reject_command, Command, Reply},
    order_event::{self, OrderEvent},
    order_pending::{self, fail_pending, pending_expired, Pending},
    order_session::{connect_and_prepare, is_retryable_order_session_error},
    profile_lock::ProfileLease,
    transport::{
        self, heartbeat_establishes_stability, is_retryable_connection_error, maintenance_active,
        maintenance_retry_delay, ConnectionEvent, MaintenanceRecoveryBudget, RithmicConnection,
    },
};
use anyhow::{bail, ensure, Context, Result};
use chrono::Utc;
use std::{
    future::Future,
    sync::{
        atomic::{AtomicBool, AtomicU64, Ordering},
        mpsc as std_mpsc, Arc,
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
    connect_and_prepare_runtime, connect_and_prepare_runtime_with_capture,
    retryable_order_session_failure, SUBSCRIBE_KEY, TRADE_ROUTES_KEY,
};

const STARTUP_TIMEOUT: Duration = Duration::from_secs(45);
const COMMAND_TIMEOUT: Duration = Duration::from_secs(30);
// LOGOUT_BUDGET (2 s) + 1 s.
const DROP_JOIN_BOUND: Duration = Duration::from_secs(3);
const RECONNECT_INITIAL: Duration = Duration::from_secs(1);
const RECONNECT_MAX: Duration = Duration::from_secs(30);

pub(crate) struct OrderRuntimeHandle {
    commands: mpsc::Sender<Command>,
    events: std_mpsc::Receiver<Result<OrderEvent>>,
    connected: Arc<AtomicBool>,
    // Monotonic counter incremented on every successful (re)connect. Lets the
    // Python owned-order recovery detect a reconnect without missing a fast
    // disconnect/reconnect flap the way a momentary `connected` bool would.
    generation: Arc<AtomicU64>,
    thread: Option<JoinHandle<()>>,
    done: std_mpsc::Receiver<()>,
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
        let _lease = ProfileLease::acquire(&profile)?;
        let (command_tx, command_rx) = mpsc::channel(8);
        let (event_tx, event_rx) = std_mpsc::channel();
        let (ready_tx, ready_rx) = std_mpsc::sync_channel(1);
        let connected = Arc::new(AtomicBool::new(false));
        let thread_connected = Arc::clone(&connected);
        let generation = Arc::new(AtomicU64::new(0));
        let thread_generation = Arc::clone(&generation);
        let (thread, done) = spawn_runtime_thread(move || {
            let build_error = ready_tx.clone();
            let task = |finisher| {
                run(
                    profile,
                    account_id,
                    _lease,
                    command_rx,
                    event_tx,
                    thread_connected,
                    thread_generation,
                    ready_tx,
                    finisher,
                )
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

        match ready_rx.recv_timeout(STARTUP_TIMEOUT) {
            Ok(Ok(())) => {}
            Ok(Err(error)) => {
                let _ = thread.join();
                return Err(error);
            }
            Err(error) => {
                let _ = command_tx.blocking_send(Command::Shutdown);
                let _ = thread.join();
                return Err(error).context("Rithmic order runtime startup timed out");
            }
        }
        Ok(Self {
            commands: command_tx,
            events: event_rx,
            connected,
            generation,
            thread: Some(thread),
            done,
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

    pub(crate) fn submit(&self, order: NewOrder) -> Result<OrderAck> {
        self.request(|deadline, reply| Command::Submit {
            order,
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
    ) -> Result<Option<OrderSnapshot>> {
        self.request(|deadline, reply| Command::Lookup {
            client_order_id,
            exchange,
            symbol,
            deadline,
            reply,
        })
    }

    /// D11-D2b2: the ORDER half of a ledger snapshot over this runtime's own connection.
    #[allow(dead_code)] // D3 calls this from emergency.rs.
    pub(crate) fn ledger_snapshot(&self, account_id: Option<String>) -> Result<OrderStage> {
        self.request(|deadline, reply| Command::Snapshot {
            account_id,
            deadline,
            reply,
        })
    }

    pub(crate) fn try_next_event(&self) -> Result<Option<OrderEvent>> {
        match self.events.try_recv() {
            Ok(event) => event.map(Some),
            Err(std_mpsc::TryRecvError::Empty) => Ok(None),
            Err(std_mpsc::TryRecvError::Disconnected) => {
                bail!("Rithmic order event stream disconnected")
            }
        }
    }

    fn request<T>(&self, command: impl FnOnce(Instant, Reply<T>) -> Command) -> Result<T> {
        ensure!(self.is_connected(), "Rithmic order runtime is disconnected");
        let deadline = Instant::now() + COMMAND_TIMEOUT;
        let (reply_tx, reply_rx) = std_mpsc::sync_channel(1);
        self.commands
            .blocking_send(command(deadline, reply_tx))
            .map_err(|_| anyhow::anyhow!("Rithmic order runtime stopped"))?;
        reply_rx
            .recv_timeout(COMMAND_TIMEOUT)
            .context("Rithmic order command timed out")?
    }
}

impl Drop for OrderRuntimeHandle {
    fn drop(&mut self) {
        // Never block or panic while requesting shutdown from Drop.
        let _ = self.commands.try_send(Command::Shutdown);
        if let Some(thread) = self.thread.take() {
            match self.done.recv_timeout(DROP_JOIN_BOUND) {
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
async fn run(
    profile: String,
    account_id: Option<String>,
    _lease: ProfileLease,
    commands: mpsc::Receiver<Command>,
    events: std_mpsc::Sender<Result<OrderEvent>>,
    connected: Arc<AtomicBool>,
    generation: Arc<AtomicU64>,
    ready: Reply<()>,
    finisher: Option<&'static logout_finisher::Finisher>,
) {
    run_with_connector(
        _lease,
        commands,
        events,
        connected,
        generation,
        ready,
        finisher,
        move || {
            let profile = profile.clone();
            let account_id = account_id.clone();
            async move { connect_and_prepare(&profile, account_id.as_deref()).await }
        },
        Utc::now,
    )
    .await;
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
    let mut backoff = RECONNECT_INITIAL;
    let mut maintenance_recovery = MaintenanceRecoveryBudget::default();
    loop {
        if let Some(delay) = maintenance_retry_delay(maintenance_now()) {
            maintenance_recovery.observe_maintenance();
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
                    ConnectedExit::Maintenance => {
                        maintenance_recovery.observe_maintenance();
                    }
                    ConnectedExit::Retry { connection_stable } => {
                        if connection_stable {
                            backoff = RECONNECT_INITIAL;
                        }
                        if post_maintenance_retry_exhausted(
                            &mut maintenance_recovery,
                            connection_stable,
                        ) {
                            warn!(
                                runtime_state = "not_ready",
                                provider_io = "quiescent",
                                "Rithmic order post-maintenance verification exhausted; provider I/O quiescent until service restart"
                            );
                            if let Some(ready) = ready.take() {
                                let _ = ready.send(Ok(()));
                            }
                            wait_for_quiescent_shutdown(&mut commands).await;
                            return;
                        }
                    }
                }
            }
            Err(error) => {
                connected.store(false, Ordering::Release);
                if !is_retryable_order_session_error(&error) {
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
                if post_maintenance_retry_exhausted(&mut maintenance_recovery, false) {
                    warn!(
                        runtime_state = "not_ready",
                        provider_io = "quiescent",
                        "Rithmic order post-maintenance verification exhausted; provider I/O quiescent until service restart"
                    );
                    if let Some(ready) = ready.take() {
                        let _ = ready.send(Ok(()));
                    }
                    wait_for_quiescent_shutdown(&mut commands).await;
                    return;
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

fn post_maintenance_retry_exhausted(
    recovery: &mut MaintenanceRecoveryBudget,
    connection_stable: bool,
) -> bool {
    if connection_stable {
        recovery.connection_stable();
        return false;
    }
    recovery.transport_failure_exhausted()
}

struct ConnectedPolicy<'a, N> {
    submissions_allowed: bool,
    maintenance_now: &'a N,
}

async fn wait_for_quiescent_shutdown(commands: &mut mpsc::Receiver<Command>) {
    while let Some(command) = commands.recv().await {
        if matches!(command, Command::Shutdown) {
            return;
        }
        reject_command(
            command,
            "Rithmic order runtime awaits manual restart after maintenance recovery exhaustion",
        );
    }
}

async fn run_connected<N>(
    connection: &mut RithmicConnection,
    account: &AccountIdentity,
    user_type: UserType,
    routes: &[TradeRoute],
    commands: &mut mpsc::Receiver<Command>,
    events: &std_mpsc::Sender<Result<OrderEvent>>,
    policy: ConnectedPolicy<'_, N>,
) -> ConnectedExit
where
    N: Fn() -> chrono::DateTime<Utc>,
{
    let sequence = AtomicU64::new(1);
    let mut pending = None;
    let mut heartbeat_confirmations = 0_u32;
    let mut replies = shared_line::StageReplies::default();
    let maintenance = || maintenance_active((policy.maintenance_now)());
    loop {
        if maintenance_active((policy.maintenance_now)()) {
            fail_pending(&mut pending, "Rithmic order runtime paused for maintenance");
            return ConnectedExit::Maintenance;
        }
        tokio::select! {
            command = commands.recv() => match command {
                Some(Command::Shutdown) | None => {
                    fail_pending(&mut pending, "Rithmic order runtime stopped");
                    return ConnectedExit::Shutdown;
                }
                Some(command) => {
                    if maintenance_active((policy.maintenance_now)()) {
                        reject_command(command, "Rithmic order runtime entered maintenance");
                        fail_pending(
                            &mut pending,
                            "Rithmic order runtime paused for maintenance",
                        );
                        return ConnectedExit::Maintenance;
                    }
                    if !policy.submissions_allowed && command.is_submission() {
                        reject_command(
                            command,
                            "Rithmic order submission is blocked until reconciliation",
                        );
                        continue;
                    }
                    // FU4: a snapshot runs with the real pending set; a close it yields meets busy below.
                    let command = match command {
                        Command::Snapshot { account_id, deadline, reply } => {
                            let line = shared_line::SharedLine {
                                connection,
                                account,
                                events,
                                heartbeats: &mut heartbeat_confirmations,
                                replies: &mut replies,
                                live_update: false,
                                pending: &mut pending,
                                maintenance: &maintenance,
                                failure: None,
                            };
                            match line.snapshot(commands, account_id, deadline, reply).await {
                                Ok(None) => continue,
                                Ok(Some(close)) => close,
                                Err(exit) => return exit,
                            }
                        }
                        command => command,
                    };
                    if pending.is_some() {
                        reject_command(command, "Rithmic order runtime is busy");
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
                        Ok(next) => pending = next,
                        Err(error) => {
                            return write_failure(error, heartbeat_confirmations, &mut pending, events);
                        }
                    }
                }
            },
            event = connection.next_event_guarded(maintenance) => match event {
                Ok(ConnectionEvent::HeartbeatConfirmed) => {
                    heartbeat_confirmations = heartbeat_confirmations.saturating_add(1);
                }
                Ok(ConnectionEvent::Payload(payload)) => {
                    if let Err(error) = replies.handle(payload, account, &mut pending, events) {
                        return payload_failure(error, &mut pending, events);
                    }
                }
                Err(error) => {
                    return read_failure(error, maintenance(), heartbeat_confirmations, &mut pending, events);
                }
            },
            () = tokio::time::sleep(Duration::from_millis(100)), if pending.is_some() => {
                if let Some(exit) = expired_exit(&mut pending, heartbeat_confirmations) {
                    return exit;
                }
            },
        }
    }
}

/// run_connected's expiry arm body; a ledger snapshot runs it too (D3a FU-A).
fn expired_exit(
    pending: &mut Option<Pending>,
    heartbeat_confirmations: u32,
) -> Option<ConnectedExit> {
    if pending.as_ref().is_some_and(pending_expired) {
        fail_pending(
            pending,
            "Rithmic order command timed out; result is ambiguous",
        );
        return Some(retry_exit(heartbeat_confirmations));
    }
    None
}

/// begin_command's write-error exit; a ledger stage write uses it too (D3a FU-B).
fn write_failure(
    error: anyhow::Error,
    heartbeat_confirmations: u32,
    pending: &mut Option<Pending>,
    events: &std_mpsc::Sender<Result<OrderEvent>>,
) -> ConnectedExit {
    fail_pending(pending, "Rithmic order command result is ambiguous");
    if is_retryable_connection_error(&error) {
        warn!(%error, "Rithmic order command write failed; reconnecting");
        return retry_exit(heartbeat_confirmations);
    }
    warn!(%error, "Rithmic order command failed fatally; stopping runtime");
    let _ = events.send(Err(
        error.context("Rithmic order command failed before provider write")
    ));
    ConnectedExit::Shutdown
}

fn payload_failure(
    error: anyhow::Error,
    pending: &mut Option<Pending>,
    events: &std_mpsc::Sender<Result<OrderEvent>>,
) -> ConnectedExit {
    warn!(%error, "invalid Rithmic order payload; stopping runtime");
    fail_pending(pending, "Rithmic order command result is ambiguous");
    let _ = events.send(Err(
        error.context("Rithmic order stream failed protocol validation")
    ));
    ConnectedExit::Shutdown
}

fn read_failure(
    error: anyhow::Error,
    maintenance: bool,
    heartbeat_confirmations: u32,
    pending: &mut Option<Pending>,
    events: &std_mpsc::Sender<Result<OrderEvent>>,
) -> ConnectedExit {
    if maintenance {
        fail_pending(pending, "Rithmic order runtime paused for maintenance");
        return ConnectedExit::Maintenance;
    }
    fail_pending(pending, "Rithmic order command result is ambiguous");
    if is_retryable_connection_error(&error) {
        warn!(%error, "Rithmic order connection lost; reconnecting");
        return retry_exit(heartbeat_confirmations);
    }
    warn!(%error, "Rithmic order session failed fatally; stopping runtime");
    let _ = events.send(Err(
        error.context("Rithmic order session terminated without reconnect")
    ));
    ConnectedExit::Shutdown
}

pub(super) fn handle_payload(
    payload: Vec<u8>,
    account: &AccountIdentity,
    pending: &mut Option<Pending>,
    events: &std_mpsc::Sender<Result<OrderEvent>>,
) -> Result<()> {
    let template_id = order::template_id(&payload)?;
    if order_event::is_order_event(template_id) {
        if order_event::notification_is_snapshot(&payload)? {
            return order_pending::update_pending_from_snapshot(pending, &payload, account);
        }
        let event = order_event::decode_order_event(&payload, account)?;
        order_pending::update_pending_from_event(pending, &event)?;
        events
            .send(Ok(event))
            .map_err(|_| anyhow::anyhow!("Rithmic order event receiver stopped"))?;
        return Ok(());
    }
    order_pending::handle_response(&payload, template_id, account, pending)
}

/// D11-D2b1/D2b2: a ledger ORDER stage on the runtime's own line (PM RULINGS D2 R1-R4, D2b2).
mod shared_line {
    use super::super::{
        codec,
        ledger_runtime::{self, OrderLine, StageRead},
    };
    use super::*;
    use std::collections::VecDeque;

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
    }

    impl Envelope {
        fn is_notification(&self) -> bool {
            self.template_id == RITHMIC_ORDER_NOTIFICATION
                || order_event::is_order_event(self.template_id)
        }
    }

    /// Stage requests whose terminal reply (the one with rp_code) has not arrived, oldest
    /// first, each with whether it is a show_orders. Rithmic answers in request order, so the
    /// oldest owns the next keyed reply and, for a show_orders, the unkeyed snapshot rows. Only
    /// a sole entry is a running stage's own request; older ones are leftovers of a stage that
    /// ended early and are drained before the next stage reads (R4, FU2). With none open,
    /// `handle` is handle_payload unchanged.
    #[derive(Default)]
    pub(super) struct StageReplies {
        open: VecDeque<(String, bool)>,
    }

    impl StageReplies {
        fn sent(&mut self, payload: &[u8]) -> Result<()> {
            let sent: Envelope = codec::decode(payload)?;
            ensure!(
                sent.template_id != SHOW_ORDER_HISTORY_REQUEST,
                "Rithmic order history is not supported on the shared ORDER line"
            );
            let key = sent.user_msg.into_iter().next().unwrap_or_default();
            self.open
                .push_back((key, sent.template_id == SHOW_ORDERS_REQUEST));
            Ok(())
        }

        /// Some(true): the running stage's own reply; Some(false): a leftover; None: not a
        /// stage reply.
        fn owner(&mut self, payload: &[u8]) -> Result<Option<bool>> {
            let Some((key, orders)) = self.open.front() else {
                return Ok(None);
            };
            let reply: Envelope = codec::decode(payload)?;
            let own = self.open.len() == 1;
            if reply.is_notification() {
                if !(*orders && reply.is_snapshot == Some(true)) {
                    return Ok(None);
                }
            } else if reply.user_msg.first() != Some(key) {
                return Ok(None);
            } else if !reply.rp_code.is_empty() {
                // FU3: any keyed terminal reply (321, Reject 75) closes the request.
                self.open.pop_front();
            }
            Ok(Some(own))
        }

        /// The runtime path for a payload read outside a stage read.
        pub(super) fn handle(
            &mut self,
            payload: Vec<u8>,
            account: &AccountIdentity,
            pending: &mut Option<Pending>,
            events: &std_mpsc::Sender<Result<OrderEvent>>,
        ) -> Result<()> {
            if self.owner(&payload)?.is_some() {
                return Ok(());
            }
            handle_payload(payload, account, pending, events)
        }
    }

    /// The runtime line as a stage sees it: replies to the stage request go to the stage,
    /// every other payload takes the runtime path exactly as without a snapshot.
    pub(super) struct SharedLine<'a, M> {
        pub(super) connection: &'a mut RithmicConnection,
        pub(super) account: &'a AccountIdentity,
        pub(super) events: &'a std_mpsc::Sender<Result<OrderEvent>>,
        pub(super) heartbeats: &'a mut u32,
        pub(super) replies: &'a mut StageReplies,
        pub(super) live_update: bool,
        pub(super) pending: &'a mut Option<Pending>,
        pub(super) maintenance: &'a M,
        /// FU5: set when the line failed under the stage; the runtime exits with it.
        pub(super) failure: Option<ConnectedExit>,
    }

    impl<M: Fn() -> bool> SharedLine<'_, M> {
        /// Runs the stage until it ends, a close arrives (R3), Shutdown, or the deadline.
        /// Ok(Some(close)): dispatch it now; Err: the runtime exits.
        pub(super) async fn snapshot(
            mut self,
            commands: &mut mpsc::Receiver<Command>,
            account_id: Option<String>,
            deadline: Instant,
            reply: Reply<OrderStage>,
        ) -> std::result::Result<Option<Command>, ConnectedExit> {
            if Instant::now() >= deadline {
                let _ = reply.send(Err(anyhow::anyhow!(
                    "Rithmic ledger snapshot command expired"
                )));
                return Ok(None);
            }
            let (result, next) = {
                let stage = ledger_runtime::order_snapshot(&mut self, account_id.as_deref(), None);
                tokio::pin!(stage);
                loop {
                    tokio::select! {
                        result = &mut stage => break (result, None),
                        command = commands.recv() => match command {
                            Some(command) if command.is_close() => {
                                let error = anyhow::anyhow!("Rithmic ledger snapshot ended for a close");
                                break (Err(ledger_runtime::mark_retryable_ledger(error)), Some(command));
                            }
                            Some(Command::Shutdown) | None => {
                                let error = anyhow::anyhow!("Rithmic order runtime stopped");
                                break (Err(error), Some(Command::Shutdown));
                            }
                            Some(command) => reject_command(command, "Rithmic order runtime is busy"),
                        },
                        () = tokio::time::sleep_until(deadline.into()) => {
                            break (Err(anyhow::anyhow!("Rithmic ledger snapshot timed out")), None);
                        }
                    }
                }
            };
            let _ = reply.send(result);
            if let Some(exit) = self.failure {
                return Err(exit);
            }
            if matches!(next, Some(Command::Shutdown)) {
                fail_pending(self.pending, "Rithmic order runtime stopped");
                return Err(ConnectedExit::Shutdown);
            }
            Ok(next)
        }

        /// A read payload: the stage's own reply, a dropped leftover, or the runtime path.
        fn route(&mut self, payload: Vec<u8>, read: StageRead) -> Result<Option<Vec<u8>>> {
            match self.replies.owner(&payload)? {
                Some(true) => return Ok(Some(payload)),
                Some(false) => return Ok(None),
                None => {}
            }
            // R2: a live update for the account makes this show_orders attempt non-authoritative.
            if matches!(read, StageRead::Orders) {
                let (live, account) = (codec::decode::<Envelope>(&payload)?, self.account);
                self.live_update |= live.is_notification()
                    && live.is_snapshot != Some(true)
                    && live.fcm_id.as_deref() == Some(account.fcm_id.as_str())
                    && live.ib_id.as_deref() == Some(account.ib_id.as_str())
                    && live.account_id.as_deref() == Some(account.account_id.as_str());
            }
            handle_payload(payload, self.account, self.pending, self.events)?;
            Ok(None)
        }
    }

    impl<M: Fn() -> bool> OrderLine for SharedLine<'_, M> {
        async fn stage_send(&mut self, payload: Vec<u8>) -> Result<()> {
            self.replies.sent(&payload)?;
            if let Err(error) = self.connection.send_payload(payload).await {
                // FU-B: the reconnect also drops the unanswered key pushed above.
                let exit = write_failure(error, *self.heartbeats, self.pending, self.events);
                self.failure = Some(exit);
                bail!("Rithmic order line write failed during the ledger snapshot");
            }
            Ok(())
        }

        async fn stage_next(&mut self, read: StageRead) -> Result<Vec<u8>> {
            loop {
                // FU5: run_connected's read call and failure handling; FU-A: its expiry arm.
                let event = tokio::select! {
                    event = self.connection.next_event_guarded(self.maintenance) => event,
                    () = tokio::time::sleep(Duration::from_millis(100)), if self.pending.is_some() => {
                        if let Some(exit) = expired_exit(self.pending, *self.heartbeats) {
                            self.failure = Some(exit);
                            bail!("Rithmic order command timed out during the ledger snapshot");
                        }
                        continue;
                    }
                };
                let payload = match event {
                    Ok(ConnectionEvent::HeartbeatConfirmed) => {
                        *self.heartbeats = self.heartbeats.saturating_add(1);
                        continue;
                    }
                    Ok(ConnectionEvent::Payload(payload)) => payload,
                    Err(error) => {
                        let maintenance = (self.maintenance)();
                        let exit = read_failure(
                            error,
                            maintenance,
                            *self.heartbeats,
                            self.pending,
                            self.events,
                        );
                        self.failure = Some(exit);
                        bail!("Rithmic order line failed during the ledger snapshot");
                    }
                };
                match self.route(payload, read) {
                    Ok(Some(payload)) => return Ok(payload),
                    Ok(None) => {}
                    Err(error) => {
                        self.failure = Some(payload_failure(error, self.pending, self.events));
                        bail!("Rithmic order stream failed during the ledger snapshot");
                    }
                }
            }
        }

        fn take_live_update(&mut self) -> bool {
            std::mem::take(&mut self.live_update)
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
    fn post_maintenance_order_retries_quiesce_after_three_unstable_connections() {
        let mut recovery = MaintenanceRecoveryBudget::default();
        recovery.observe_maintenance();

        for (attempt, exhausted) in [(1, false), (2, false), (3, true)] {
            let ConnectedExit::Retry { connection_stable } = retry_exit(1) else {
                panic!("expected retry exit");
            };
            assert!(!connection_stable);
            assert_eq!(
                post_maintenance_retry_exhausted(&mut recovery, connection_stable,),
                exhausted,
                "attempt {attempt}",
            );
        }
    }

    #[test]
    fn cold_start_order_retries_do_not_consume_post_maintenance_budget() {
        let mut recovery = MaintenanceRecoveryBudget::default();

        for _ in 0..10 {
            assert!(!post_maintenance_retry_exhausted(&mut recovery, false));
        }
    }

    #[test]
    fn two_order_heartbeats_clear_post_maintenance_retry_budget() {
        let mut recovery = MaintenanceRecoveryBudget::default();
        recovery.observe_maintenance();
        let ConnectedExit::Retry { connection_stable } = retry_exit(2) else {
            panic!("expected retry exit");
        };

        assert!(connection_stable);
        assert!(!post_maintenance_retry_exhausted(
            &mut recovery,
            connection_stable,
        ));
        assert!(!post_maintenance_retry_exhausted(&mut recovery, false));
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
                "Rithmic order runtime paused for maintenance"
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
    async fn forced_logout_stops_connected_runtime_without_reconnect() {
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
            assert!(timeout(Duration::from_millis(1_500), listener.accept())
                .await
                .is_err());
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
        let error = event_rx
            .recv_timeout(Duration::from_secs(2))
            .unwrap()
            .unwrap_err();
        assert!(error.to_string().contains("terminated without reconnect"));
        timeout(Duration::from_secs(2), runtime)
            .await
            .unwrap()
            .unwrap();
        server.await.unwrap();
        assert_eq!(generation.load(Ordering::Acquire), 1);
        assert!(!connected.load(Ordering::Acquire));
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

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn protocol_validation_stops_runtime_and_fails_pending_without_reconnect() {
        let _guard = crate::process_guard::flock();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            let mut socket = serve_order_startup(&listener).await;
            let command = timeout(Duration::from_secs(2), socket.next())
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            assert_template(command, 312);
            send(
                &mut socket,
                codec::encode(&protocol::ExchangeOrderNotification {
                    template_id: 352,
                    is_snapshot: Some(false),
                    fcm_id: Some("FCM".to_string()),
                    ib_id: Some("IB".to_string()),
                    account_id: Some("ACCOUNT".to_string()),
                    basket_id: Some("basket-1".to_string()),
                    exchange: Some("CME".to_string()),
                    symbol: Some("NQU6".to_string()),
                    status: Some("OPEN".to_string()),
                    transaction_type: Some(
                        protocol::exchange_order_notification::TransactionType::Buy as i32,
                    ),
                    ..Default::default()
                })
                .unwrap(),
            )
            .await;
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
        let (event_tx, event_rx) = std_mpsc::channel();
        let connected = Arc::new(AtomicBool::new(false));
        let generation = Arc::new(AtomicU64::new(0));
        let (ready_tx, _ready_rx) = std_mpsc::sync_channel(1);
        let lease = ProfileLease::acquire("order-protocol-validation-loopback").unwrap();
        let runtime_generation = Arc::clone(&generation);
        let runtime = tokio::spawn(run_with_connector(
            lease,
            command_rx,
            event_tx,
            Arc::clone(&connected),
            runtime_generation,
            ready_tx,
            None,
            move || {
                let runtime = RuntimeConfig {
                    url: url.clone(),
                    login: login.clone(),
                };
                async move { connect_and_prepare_runtime(runtime, Some("ACCOUNT")).await }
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
        let (submit_tx, submit_rx) = std_mpsc::sync_channel(1);
        command_tx
            .send(Command::Submit {
                order: test_order(),
                deadline: Instant::now() + COMMAND_TIMEOUT,
                reply: submit_tx,
            })
            .await
            .unwrap();

        assert_eq!(
            submit_rx
                .recv_timeout(Duration::from_secs(2))
                .unwrap()
                .unwrap_err()
                .to_string(),
            "Rithmic order command result is ambiguous"
        );
        let error = event_rx
            .recv_timeout(Duration::from_secs(2))
            .unwrap()
            .unwrap_err();
        assert_eq!(
            error.to_string(),
            "Rithmic order stream failed protocol validation"
        );
        assert!(format!("{error:#}").contains("missing Rithmic order notify type"));
        timeout(Duration::from_secs(2), runtime)
            .await
            .unwrap()
            .unwrap();
        server.await.unwrap();
        assert_eq!(generation.load(Ordering::Acquire), 1);
        assert!(!connected.load(Ordering::Acquire));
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
        let commands = [
            Command::Submit {
                order: test_order(),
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
            Command::Shutdown,
        ];

        assert_eq!(
            commands.map(|command| command.is_submission()),
            [true, true, true, false, false, false, false]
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
                    tokio::time::sleep(Duration::from_millis(300)).await;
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
        std_mpsc::Receiver<Result<Option<OrderSnapshot>>>,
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
        let error = handle_payload(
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
        let error = handle_payload(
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

        handle_payload(reject("foreign-request"), &account, &mut pending, &event_tx).unwrap();
        assert!(matches!(pending, Some(Pending::Submit { .. })));
        assert!(matches!(
            reply_rx.try_recv(),
            Err(std_mpsc::TryRecvError::Empty)
        ));

        handle_payload(reject("new-1"), &account, &mut pending, &event_tx).unwrap();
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
        handle_payload(response(&["0"], &[]), &account, &mut pending, &events).unwrap();
        assert!(matches!(pending, Some(Pending::ExitPosition { .. })));
        assert!(matches!(rx.try_recv(), Err(std_mpsc::TryRecvError::Empty)));
        handle_payload(response(&[], &["0"]), &account, &mut pending, &events).unwrap();
        assert!(pending.is_none());
        assert!(rx.recv().unwrap().is_ok());

        let (mut pending, rx) = pending_exit_position();
        handle_payload(response(&[], &["9"]), &account, &mut pending, &events).unwrap();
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

        handle_payload(
            response(&["0"], &[], Some("basket-1")),
            &account,
            &mut pending,
            &events,
        )
        .unwrap();
        assert!(rx.try_recv().is_err());
        assert!(matches!(pending, Some(Pending::Submit { .. })));

        handle_payload(response(&[], &["0"], None), &account, &mut pending, &events).unwrap();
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

        handle_payload(
            response(&["0"], &[], Some("basket-1")),
            &account,
            &mut pending,
            &events,
        )
        .unwrap();
        assert!(rx.try_recv().is_err());
        assert!(matches!(pending, Some(Pending::Submit { .. })));

        handle_payload(response(&[], &["0"], None), &account, &mut pending, &events).unwrap();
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
                handle_payload(response.clone(), &account, &mut pending, &events).unwrap();
                assert!(rx.try_recv().is_err());
                update_pending_from_event(&mut pending, &modify_event).unwrap();
            } else {
                update_pending_from_event(&mut pending, &modify_event).unwrap();
                assert!(rx.try_recv().is_err());
                handle_payload(response.clone(), &account, &mut pending, &events).unwrap();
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

        handle_payload(response, &account, &mut pending, &events).unwrap();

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
        handle_payload(response, &account, &mut pending, &events).unwrap();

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

        handle_payload(
            response(&["0"], &[], "basket-1"),
            &account,
            &mut pending,
            &events,
        )
        .unwrap();
        handle_payload(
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

        handle_payload(response(&["0"], &[]), &account, &mut pending, &events).unwrap();
        assert!(rx.try_recv().is_err());
        handle_payload(response(&[], &["0"]), &account, &mut pending, &events).unwrap();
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
        assert_eq!(rx.recv().unwrap().unwrap().unwrap().basket_id, "basket-1");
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
            ledger_runtime::{
                is_retryable_snapshot_error, order_snapshot, LedgerSnapshotFailure, RecoveryQuery,
            },
        };
        use super::super::shared_line::{SharedLine, StageReplies};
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

        /// Runs a ledger ORDER stage on a SharedLine over a scripted line, then passes
        /// `after` payloads through the runtime path. Returns the sorted snapshot baskets
        /// and the baskets that reached events; fails if the client wrote anything more.
        async fn shared_case<F, Fut>(
            recovery: Option<RecoveryQuery<'_>>,
            after: usize,
            script: F,
        ) -> (Result<Vec<String>>, Vec<String>)
        where
            F: FnOnce(Socket) -> Fut + Send + 'static,
            Fut: Future<Output = Socket> + Send + 'static,
        {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let profile = config::TestProfile::for_loopback(listener.local_addr().unwrap());
            let server = tokio::spawn(async move {
                let mut socket = serve_handshake(&listener).await;
                send(&mut socket, heartbeat_response()).await;
                script(socket).await
            });
            let runtime = config::load(&profile.profile, Plant::Order).unwrap();
            let mut connection =
                transport::connect(&runtime.url, runtime.login, Duration::from_secs(5))
                    .await
                    .unwrap();
            let account = event("open", "unused").account;
            let (events, received) = std_mpsc::channel();
            let (mut replies, mut heartbeats) = (StageReplies::default(), 0);
            let mut line = SharedLine {
                connection: &mut connection,
                account: &account,
                events: &events,
                heartbeats: &mut heartbeats,
                replies: &mut replies,
                live_update: false,
                pending: &mut None,
                maintenance: &|| false,
                failure: None,
            };
            let result = order_snapshot(&mut line, None, recovery).await;
            let result = result.map(|(_, orders, _, _)| orders.into_iter().map(|o| o.basket_id));
            for _ in 0..after {
                let Ok(ConnectionEvent::Payload(payload)) = connection.next_event().await else {
                    panic!("expected a leftover or live payload");
                };
                // run_connected stops on any Err here, so Ok means the runtime stays alive.
                replies
                    .handle(payload, &account, &mut None, &events)
                    .unwrap();
            }
            let server = timeout(Duration::from_secs(5), server).await;
            let mut socket = server.expect("server script finished").unwrap();
            let extra = timeout(Duration::from_millis(200), socket.next()).await;
            assert!(extra.is_err(), "client wrote {extra:?}");
            let baskets = received.try_iter().map(|event| event.unwrap().basket_id);
            (result.map(Iterator::collect), baskets.collect())
        }

        #[tokio::test]
        async fn shared_line_interleaved_notifications_delivered() {
            let _guard = crate::process_guard::flock();
            let (orders, events) = shared_case(None, 0, |mut socket| async move {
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

        #[tokio::test]
        async fn shared_line_live_352_forces_reattempt() {
            let _guard = crate::process_guard::flock();
            let (orders, events) = shared_case(None, 0, |mut socket| async move {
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

        #[tokio::test]
        async fn shared_line_drops_leftovers_after_early_end() {
            let _guard = crate::process_guard::flock();
            let (orders, events) = shared_case(None, 3, |mut socket| async move {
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

        /// Also: a live update before show_orders does not cost a second attempt.
        #[tokio::test]
        async fn shared_line_refuses_order_history() {
            let _guard = crate::process_guard::flock();
            let basket_ids = ["A".to_string()];
            let recovery = RecoveryQuery {
                basket_ids: &basket_ids,
                fill_start_index: 0,
                fill_finish_index: 0,
            };
            let (orders, events) = shared_case(Some(recovery), 0, |mut socket| async move {
                serve_accounts(&mut socket, vec![], Some(live("W"))).await;
                show_orders(&mut socket, vec![snap("A", "ACCOUNT")]).await;
                socket
            })
            .await;
            let error = format!("{:#}", orders.unwrap_err());
            assert!(
                error.contains("not supported on the shared ORDER line"),
                "{error}"
            );
            assert_eq!(events, ["W"]);
        }

        /// The order runtime on a scripted line: ORDER startup, then `script`.
        struct Runtime {
            commands: mpsc::Sender<Command>,
            events: std_mpsc::Receiver<Result<OrderEvent>>,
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

            async fn snapshot(&self) -> std_mpsc::Receiver<Result<OrderStage>> {
                self.send(|deadline, reply| Command::Snapshot {
                    account_id: None,
                    deadline,
                    reply,
                })
                .await
            }

            async fn lookup(&self) -> Result<Option<OrderSnapshot>> {
                wait(self.lookup_sent().await)
            }

            async fn lookup_sent(&self) -> std_mpsc::Receiver<Result<Option<OrderSnapshot>>> {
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
                assert_eq!(stage, expected);
                assert_eq!(baskets(&stage.1), ["A", "B"]);
            }
            runtime.finish().await;
        }

        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        async fn runtime_snapshot_close_preempts() {
            let _guard = crate::process_guard::flock();
            let (started, mut in_flight) = tokio::sync::mpsc::unbounded_channel();
            let runtime = Runtime::start(|mut socket| async move {
                // Each snapshot sends its login request; the close arrives before any answer.
                let login = request(&mut socket, 300).await;
                started.send(()).unwrap();
                let exit = request(&mut socket, 3504).await;
                send(&mut socket, login_info(login, "0")).await;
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
                let login = request(&mut socket, 300).await;
                started.send(()).unwrap();
                let cancel = request(&mut socket, 316).await;
                send(&mut socket, login_info(login, "0")).await;
                let response = protocol::ResponseCancelOrder {
                    template_id: 317,
                    user_msg: vec![cancel],
                    basket_id: Some("X".into()),
                    rp_code: vec!["0".into()],
                    ..Default::default()
                };
                send(&mut socket, codec::encode(&response).unwrap()).await;
                let mut cancelled: protocol::ExchangeOrderNotification =
                    codec::decode(&live("X")).unwrap();
                cancelled.status = Some("cancelled".into());
                send(&mut socket, codec::encode(&cancelled).unwrap()).await;
                serve_accounts(&mut socket, vec![], None).await;
                show_orders(&mut socket, vec![snap("A", "ACCOUNT")]).await;
                socket
            })
            .await;
            let snapshot = runtime.snapshot().await;
            in_flight.recv().await.unwrap();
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
            let error = wait(snapshot).unwrap_err();
            assert!(is_retryable_snapshot_error(&error), "{error:#}");
            wait(exit).unwrap();

            let snapshot = runtime.snapshot().await;
            in_flight.recv().await.unwrap();
            let cancel = runtime
                .send(|deadline, reply| Command::Cancel {
                    basket_id: "X".into(),
                    deadline,
                    reply,
                })
                .await;
            let error = wait(snapshot).unwrap_err();
            assert!(is_retryable_snapshot_error(&error), "{error:#}");
            wait(cancel).unwrap();
            let event = runtime.events.recv_timeout(Duration::from_secs(1)).unwrap();
            assert_eq!(event.unwrap().basket_id, "X");

            assert_eq!(baskets(&wait(runtime.snapshot().await).unwrap().1), ["A"]);
            runtime.finish().await;
        }

        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        async fn runtime_snapshot_expired_or_failed() {
            let _guard = crate::process_guard::flock();
            let runtime = Runtime::start(|mut socket| async move {
                // Nothing is written for the expired snapshot: the first request is this login.
                let login = request(&mut socket, 300).await;
                send(&mut socket, login_info(login, "1")).await;
                show_orders(&mut socket, vec![snap("A", "ACCOUNT")]).await;
                // Deadline passes mid-stage; the late login answer is a dropped leftover.
                let login = request(&mut socket, 300).await;
                tokio::time::sleep(Duration::from_millis(400)).await;
                send(&mut socket, login_info(login, "0")).await;
                show_orders(&mut socket, vec![snap("A", "ACCOUNT")]).await;
                socket
            })
            .await;
            let expired = runtime
                .send(|_, reply| Command::Snapshot {
                    account_id: None,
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
            assert_eq!(baskets(&[runtime.lookup().await.unwrap().unwrap()]), ["A"]);

            let late = runtime
                .send(|_, reply| Command::Snapshot {
                    account_id: None,
                    deadline: Instant::now() + Duration::from_millis(200),
                    reply,
                })
                .await;
            let error = wait(late).unwrap_err();
            assert_eq!(error.to_string(), "Rithmic ledger snapshot timed out");
            assert_eq!(baskets(&[runtime.lookup().await.unwrap().unwrap()]), ["A"]);
            runtime.finish().await;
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
            assert_eq!(baskets(&[runtime.lookup().await.unwrap().unwrap()]), ["C"]);
            runtime.finish().await;
        }

        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        async fn second_snapshot_ignores_old_leftovers() {
            let _guard = crate::process_guard::flock();
            let runtime = Runtime::start(|mut socket| async move {
                let key = early_end(&mut socket).await;
                // The leftovers arrive only after the next snapshot's login request.
                let leftovers = vec![snap("B", "ACCOUNT"), orders_done(key)];
                serve_accounts(&mut socket, leftovers, None).await;
                show_orders(&mut socket, vec![snap("C", "ACCOUNT")]).await;
                socket
            })
            .await;
            let error = format!("{:#}", wait(runtime.snapshot().await).unwrap_err());
            assert!(error.contains("account mismatch"), "{error}");
            assert_eq!(baskets(&wait(runtime.snapshot().await).unwrap().1), ["C"]);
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
            assert_eq!(baskets(&[runtime.lookup().await.unwrap().unwrap()]), ["C"]);
            runtime.finish().await;
        }

        /// FU5: a line failure under the stage stops the runtime exactly as run_connected does.
        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        async fn snapshot_line_failure_stops_runtime_as_run_connected() {
            let _guard = crate::process_guard::flock();
            let invalid = protocol::ExchangeOrderNotification {
                template_id: 352,
                is_snapshot: Some(false),
                ..Default::default()
            };
            let forced = codec::encode(&protocol::ForcedLogout { template_id: 77 }).unwrap();
            for (payload, expected) in [
                (forced, "Rithmic order session terminated without reconnect"),
                (
                    codec::encode(&invalid).unwrap(),
                    "Rithmic order stream failed protocol validation",
                ),
            ] {
                let runtime = Runtime::start(|mut socket| async move {
                    request(&mut socket, 300).await;
                    send(&mut socket, payload).await;
                    socket
                })
                .await;
                assert!(wait(runtime.snapshot().await).is_err());
                let error = runtime.events.recv_timeout(Duration::from_secs(5)).unwrap();
                assert_eq!(error.unwrap_err().to_string(), expected);
                timeout(Duration::from_secs(5), runtime.task)
                    .await
                    .unwrap()
                    .unwrap();
                assert_eq!(runtime.connects.load(Ordering::Acquire), 1);
                assert!(runtime.events.try_recv().is_err());
            }
        }

        /// FU4: a snapshot started while a Lookup is pending lets the Lookup's rows resolve it.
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
            assert_eq!(baskets(&[wait(lookup).unwrap().unwrap()]), ["A"]);
            assert_eq!(baskets(&wait(snapshot).unwrap().1), ["C"]);
            runtime.finish().await;
        }

        /// D3a FU-A: a command past its deadline is reaped under a snapshot as run_connected
        /// reaps it, so a close sent next goes out after the reconnect instead of meeting busy.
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
            // run_connected's expiry arm reason.
            let error = wait(lookup).unwrap_err();
            assert_eq!(
                error.to_string(),
                "Rithmic order command timed out; result is ambiguous"
            );
            assert!(wait(snapshot).is_err());
            runtime.finish_with(2).await;
        }

        /// D3a FU-B: a failed stage write reconnects as begin_command's write error does, so
        /// no unanswered key claims a later Lookup's rows.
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
            assert_eq!(baskets(&[runtime.lookup().await.unwrap().unwrap()]), ["A"]);
            assert_eq!(baskets(&wait(runtime.snapshot().await).unwrap().1), ["C"]);
            runtime.finish_with(2).await;
        }
    }
}

use super::{
    codec,
    session::{
        is_fatal_session_error, is_handshake_rejection, is_retryable_session_error,
        LoginParameters, RithmicSession,
    },
};
use anyhow::{ensure, Context, Result};
use chrono::{DateTime, Datelike, Duration as ChronoDuration, TimeZone, Timelike, Utc, Weekday};
use futures_util::{SinkExt, StreamExt};
use std::error::Error;
use std::future::Future;
use std::path::PathBuf;
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc,
};
use std::time::Duration;
use tokio::net::TcpStream;
use tokio::time::{sleep_until, timeout, Instant};
use tokio_tungstenite::{
    connect_async, tungstenite::protocol::Message, MaybeTlsStream, WebSocketStream,
};
use tracing::{info, warn};

// Owner 2026-11-29: measured 0.51 s logout+close round trip + 1.4 s for three TCP retransmits; under docker's 10 s stop grace.
pub(crate) const LOGOUT_BUDGET: Duration = Duration::from_secs(2);

type RithmicSocket = WebSocketStream<MaybeTlsStream<TcpStream>>;
#[cfg(test)]
pub(crate) use super::capture::{
    test_owner_writer, Direction as CaptureDirection, TestWriterState,
};
#[derive(Clone)]
pub(crate) struct MaintenanceGuard(Arc<dyn Fn() -> bool + Send + Sync>);

impl MaintenanceGuard {
    pub(crate) fn is_active(&self) -> bool {
        (self.0)()
    }
}

impl AsRef<dyn Fn() -> bool + Send + Sync + 'static> for MaintenanceGuard {
    fn as_ref(&self) -> &(dyn Fn() -> bool + Send + Sync + 'static) {
        &*self.0
    }
}

pub(crate) fn maintenance_guard_from_clock<N>(clock: N) -> MaintenanceGuard
where
    N: Fn() -> DateTime<Utc> + Send + Sync + 'static,
{
    MaintenanceGuard(Arc::new(move || maintenance_active(clock())))
}

pub(crate) fn maintenance_guard() -> MaintenanceGuard {
    maintenance_guard_from_clock(production_now)
}

#[cfg(test)]
pub(crate) fn test_maintenance_guard_from_bool<F>(active: F) -> MaintenanceGuard
where
    F: Fn() -> bool + Send + Sync + 'static,
{
    MaintenanceGuard(Arc::new(active))
}
pub(crate) const MAINTENANCE_POLL_DELAY: Duration = Duration::from_secs(15 * 60);
const POST_MAINTENANCE_VERIFICATION_ATTEMPTS: u8 = 3;
const DAILY_MAINTENANCE_START_MINUTE: u32 = 17 * 60 + 15;
const DAILY_MAINTENANCE_END_MINUTE: u32 = 17 * 60 + 50;
const SUNDAY_VERIFICATION_START_MINUTE: u32 = 12 * 60 + 15;

#[derive(Debug, thiserror::Error)]
#[error("{source}")]
struct RetryableTransportFailure {
    #[source]
    source: anyhow::Error,
}

#[derive(Debug, thiserror::Error)]
#[error("Rithmic maintenance active; provider I/O suppressed")]
struct MaintenanceSuppressed;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum ConnectPhase {
    DiscoveryWebsocket,
    DiscoveryExchange,
    LoginWebsocket,
    LoginExchange,
    InitialHeartbeat,
}

impl ConnectPhase {
    fn as_str(self) -> &'static str {
        match self {
            Self::DiscoveryWebsocket => "discovery_websocket",
            Self::DiscoveryExchange => "discovery_exchange",
            Self::LoginWebsocket => "login_websocket",
            Self::LoginExchange => "login_exchange",
            Self::InitialHeartbeat => "initial_heartbeat",
        }
    }
}

#[derive(Debug, thiserror::Error)]
#[error("{source}")]
struct ConnectPhaseFailure {
    phase: ConnectPhase,
    #[source]
    source: anyhow::Error,
}

fn mark_connect_phase(error: anyhow::Error, phase: ConnectPhase) -> anyhow::Error {
    ConnectPhaseFailure {
        phase,
        source: error,
    }
    .into()
}

pub(crate) fn connect_phase(error: &anyhow::Error) -> &'static str {
    error
        .chain()
        .find_map(|source| {
            source
                .downcast_ref::<ConnectPhaseFailure>()
                .map(|failure| failure.phase.as_str())
        })
        .unwrap_or("unclassified")
}

pub(crate) fn connect_failure_kind(error: &anyhow::Error) -> &'static str {
    if error
        .chain()
        .any(|source| source.downcast_ref::<MaintenanceSuppressed>().is_some())
    {
        "maintenance"
    } else if error.chain().any(is_handshake_rejection) {
        "handshake_rejected"
    } else if is_fatal_session_error(error) {
        "session_fatal"
    } else if is_retryable_transport_error(error) {
        "transport"
    } else {
        "unclassified"
    }
}

#[derive(Debug, thiserror::Error)]
#[error("{0}")]
struct UndecodableMessage(anyhow::Error);

pub(crate) fn is_undecodable_message(error: &anyhow::Error) -> bool {
    error.is::<UndecodableMessage>()
}

fn mark_retryable_transport(error: anyhow::Error) -> anyhow::Error {
    RetryableTransportFailure { source: error }.into()
}

pub(crate) fn is_retryable_transport_error(error: &anyhow::Error) -> bool {
    error
        .chain()
        .any(|source| source.downcast_ref::<RetryableTransportFailure>().is_some())
}

pub(crate) fn is_retryable_connection_error(error: &anyhow::Error) -> bool {
    is_retryable_transport_error(error)
        || is_retryable_session_error(error)
        || error
            .chain()
            .any(|source| source.downcast_ref::<MaintenanceSuppressed>().is_some())
}

#[derive(Debug, thiserror::Error)]
#[error("{source}")]
struct StableConnectionObserved {
    #[source]
    source: anyhow::Error,
}

fn mark_stable_connection(error: anyhow::Error, observed: bool) -> anyhow::Error {
    if observed {
        StableConnectionObserved { source: error }.into()
    } else {
        error
    }
}

pub(crate) fn error_after_stable_connection(error: &anyhow::Error) -> bool {
    error
        .chain()
        .any(|source| source.downcast_ref::<StableConnectionObserved>().is_some())
}

#[cfg(test)]
pub(crate) fn mark_test_stable_connection(error: anyhow::Error) -> anyhow::Error {
    mark_stable_connection(error, true)
}

pub(crate) fn maintenance_retry_delay(now: DateTime<Utc>) -> Option<Duration> {
    if !maintenance_active(now) {
        return None;
    }
    let horizon = now + ChronoDuration::minutes(15);
    let next_second = now.timestamp().checked_add(1).expect("timestamp in range");
    let mut instant = Utc
        .timestamp_opt(next_second, 0)
        .single()
        .expect("timestamp in range");
    while instant <= horizon {
        if !maintenance_active(instant) {
            return Some((instant - now).to_std().unwrap_or(Duration::from_secs(1)));
        }
        instant += ChronoDuration::seconds(1);
    }
    Some(MAINTENANCE_POLL_DELAY)
}

pub(crate) fn maintenance_active(now: DateTime<Utc>) -> bool {
    !cme_equity_open(now) || rithmic_maintenance(now)
}

fn rithmic_maintenance(now: DateTime<Utc>) -> bool {
    let eastern_offset_hours = if eastern_daylight_saving_active(now) {
        -4
    } else {
        -5
    };
    let eastern = now + ChronoDuration::hours(eastern_offset_hours);
    let minute_of_day = eastern.hour() * 60 + eastern.minute();
    let daily_maintenance =
        (DAILY_MAINTENANCE_START_MINUTE..DAILY_MAINTENANCE_END_MINUTE).contains(&minute_of_day);
    match eastern.weekday() {
        Weekday::Mon | Weekday::Tue | Weekday::Wed | Weekday::Thu => daily_maintenance,
        Weekday::Fri => minute_of_day >= DAILY_MAINTENANCE_START_MINUTE,
        Weekday::Sat => true,
        Weekday::Sun => minute_of_day < SUNDAY_VERIFICATION_START_MINUTE,
    }
}

// Source: pandas_market_calendars 5.4.0 CME_Equity. Extend before 2028-12.
fn cme_equity_open(now: DateTime<Utc>) -> bool {
    let eastern_offset_hours = if eastern_daylight_saving_active(now) {
        -4
    } else {
        -5
    };
    let eastern = now + ChronoDuration::hours(eastern_offset_hours);
    let local_date = eastern.date_naive();
    let minute = eastern.hour() * 60 + eastern.minute();
    let trade_date = if minute >= 18 * 60 {
        local_date + ChronoDuration::days(1)
    } else {
        local_date
    };
    let first_trade_date = chrono::NaiveDate::from_ymd_opt(2026, 1, 2).unwrap();
    let last_trade_date = chrono::NaiveDate::from_ymd_opt(2028, 12, 29).unwrap();
    if trade_date < first_trade_date || trade_date > last_trade_date {
        if should_emit_horizon_warning(&HORIZON_WARNING_EMITTED) {
            tracing::warn!(table_end = %last_trade_date, "CME equity calendar horizon closed; extend before table end");
        }
        return false;
    }
    if !matches!(
        trade_date.weekday(),
        Weekday::Mon | Weekday::Tue | Weekday::Wed | Weekday::Thu | Weekday::Fri
    ) {
        return false;
    }
    let date = trade_date.format("%Y-%m-%d").to_string();
    if matches!(
        date.as_str(),
        "2026-01-01" | "2026-12-25" | "2027-01-01" | "2027-12-24" | "2028-12-25"
    ) {
        return false;
    }
    let close_minute = match date.as_str() {
        "2026-01-19" | "2026-02-16" | "2026-05-25" | "2026-06-19" | "2026-07-03" | "2026-09-07"
        | "2026-11-26" | "2026-11-27" | "2026-12-24" | "2027-01-18" | "2027-02-15"
        | "2027-05-31" | "2027-06-18" | "2027-07-05" | "2027-09-06" | "2027-11-25"
        | "2027-11-26" | "2028-01-17" | "2028-02-21" | "2028-05-29" | "2028-06-19"
        | "2028-07-03" | "2028-07-04" | "2028-09-04" | "2028-11-23" | "2028-11-24" => 13 * 60,
        "2026-04-03" | "2027-03-26" | "2028-04-14" => 9 * 60 + 15,
        _ => 17 * 60,
    };
    if minute >= 18 * 60 {
        true
    } else if local_date == trade_date {
        minute < close_minute
    } else {
        false
    }
}

#[cfg(test)]
thread_local! {
    static TEST_NOW: std::cell::Cell<DateTime<Utc>> = std::cell::Cell::new(Utc.with_ymd_and_hms(2026, 9, 21, 16, 0, 0).unwrap());
}

static HORIZON_WARNING_EMITTED: AtomicBool = AtomicBool::new(false);

fn should_emit_horizon_warning(emitted: &AtomicBool) -> bool {
    !emitted.swap(true, Ordering::Relaxed)
}

fn production_now() -> DateTime<Utc> {
    #[cfg(test)]
    {
        return TEST_NOW.with(std::cell::Cell::get);
    }
    #[cfg(not(test))]
    {
        Utc::now()
    }
}

#[cfg(test)]
pub(crate) fn set_test_now(now: DateTime<Utc>) {
    TEST_NOW.with(|clock| clock.set(now));
}

fn eastern_daylight_saving_active(now: DateTime<Utc>) -> bool {
    let year = now.year();
    let march_first = Utc.with_ymd_and_hms(year, 3, 1, 0, 0, 0).unwrap();
    let november_first = Utc.with_ymd_and_hms(year, 11, 1, 0, 0, 0).unwrap();
    let second_sunday_march = 1 + days_until_sunday(march_first.weekday()) + 7;
    let first_sunday_november = 1 + days_until_sunday(november_first.weekday());
    let starts = Utc
        .with_ymd_and_hms(year, 3, second_sunday_march, 7, 0, 0)
        .unwrap();
    let ends = Utc
        .with_ymd_and_hms(year, 11, first_sunday_november, 6, 0, 0)
        .unwrap();
    now >= starts && now < ends
}

fn days_until_sunday(weekday: Weekday) -> u32 {
    (7 - weekday.num_days_from_sunday()) % 7
}

#[derive(Clone, Copy, Debug)]
pub(crate) enum PayloadFailureKind {
    HandlerLockPayload,
    HandlerLockPreparation,
    ResetQueue,
    FrontMonthValidation,
    RolloverRequired,
    MarketDecode,
    MinuteBarInvariant,
    SubscriptionRejected,
    CandleQueueFull,
    CandleQueueClosed,
}

#[derive(Debug)]
pub(crate) struct PayloadFailure {
    kind: PayloadFailureKind,
    template_id: Option<i32>,
    payload_len: Option<usize>,
}

impl PayloadFailure {
    pub(crate) fn new(kind: PayloadFailureKind) -> Self {
        Self {
            kind,
            template_id: None,
            payload_len: None,
        }
    }

    pub(crate) fn attach_transport(&mut self, template_id: Option<i32>, payload_len: usize) {
        self.template_id = template_id;
        self.payload_len = Some(payload_len);
    }

    pub(crate) fn operation(&self) -> &'static str {
        use PayloadFailureKind::*;
        match self.kind {
            HandlerLockPreparation | ResetQueue => "prepare_connection",
            _ => "handle_payload",
        }
    }
    pub(crate) fn stage(&self) -> &'static str {
        use PayloadFailureKind::*;
        match self.kind {
            HandlerLockPayload | HandlerLockPreparation => "handler_lock",
            ResetQueue => "startup_reset",
            FrontMonthValidation | RolloverRequired => "front_month",
            MarketDecode => "market_decode",
            MinuteBarInvariant => "minute_bar",
            SubscriptionRejected => "subscription",
            CandleQueueFull | CandleQueueClosed => "candle_handoff",
        }
    }
    pub(crate) fn stable_error_code(&self) -> &'static str {
        use PayloadFailureKind::*;
        match self.kind {
            HandlerLockPayload | HandlerLockPreparation => "handler_lock_poisoned",
            ResetQueue => "reset_queue_unavailable",
            FrontMonthValidation => "front_month_validation_failed",
            RolloverRequired => "rollover_required",
            MarketDecode => "malformed_market_payload",
            MinuteBarInvariant => "minute_bar_invariant",
            SubscriptionRejected => "subscription_rejected",
            CandleQueueFull => "candle_queue_full",
            CandleQueueClosed => "candle_queue_closed",
        }
    }
    pub(crate) fn disposition(&self) -> &'static str {
        use PayloadFailureKind::*;
        match self.kind {
            FrontMonthValidation | RolloverRequired | SubscriptionRejected => "controlled_halt",
            _ => "fatal_service_exit",
        }
    }
    pub(crate) fn state_effect(&self) -> &'static str {
        use PayloadFailureKind::*;
        match self.kind {
            HandlerLockPayload => "mutation_unknown",
            HandlerLockPreparation => "preparation_state_unknown",
            ResetQueue => "builder_reset_downstream_not_notified",
            CandleQueueFull | CandleQueueClosed => "builder_advanced_candle_not_handed_off",
            _ => "none",
        }
    }
    pub(crate) fn safe_cause(&self) -> &'static str {
        use PayloadFailureKind::*;
        match self.kind {
            HandlerLockPayload | HandlerLockPreparation => "live handler lock unavailable",
            ResetQueue => "aggregation reset handoff failed",
            FrontMonthValidation => "front-month validation failed",
            RolloverRequired => "configured contract is not front month",
            MarketDecode => "market payload validation failed",
            MinuteBarInvariant => "minute-bar invariant failed",
            SubscriptionRejected => "market-data subscription rejected",
            CandleQueueFull => "candle forwarding queue full",
            CandleQueueClosed => "candle forwarding queue closed",
        }
    }
    pub(crate) fn template_id(&self) -> Option<i32> {
        self.template_id
    }
    pub(crate) fn payload_len(&self) -> Option<usize> {
        self.payload_len
    }
}

impl std::fmt::Display for PayloadFailure {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(formatter, "component=rithmic task=live_market_data operation={} stage={} template_id={} payload_len={} stable_error_code={} disposition={} state_effect={} safe_cause={}", self.operation(), self.stage(), self.template_id.map_or_else(|| "unknown".to_string(), |value| value.to_string()), self.payload_len.map_or_else(|| "unknown".to_string(), |value| value.to_string()), self.stable_error_code(), self.disposition(), self.state_effect(), self.safe_cause())
    }
}

impl std::error::Error for PayloadFailure {}

#[cfg(test)]
impl PayloadFailureKind {
    #[allow(dead_code)]
    pub(crate) fn latched_login_refusal() -> anyhow::Error {
        use std::os::unix::fs::DirBuilderExt;
        let temp = tempfile::tempdir().unwrap();
        let dir = temp.path().join("rithmic-sessions");
        std::fs::DirBuilder::new().mode(0o700).create(&dir).unwrap();
        std::fs::write(dir.join("login-rejected.75.73.json"), "{}").unwrap();
        let key = super::session_registry::SessionKey {
            user: "u".into(),
            system: "s".into(),
            plant: "ticker".into(),
            profile: "p".into(),
        };
        match session_reservation_target(Some((dir, key)), None) {
            Ok(_) => panic!("a latched ID must be refused"),
            Err(error) => error,
        }
    }
}

pub(crate) fn is_controlled_halt(error: &anyhow::Error) -> bool {
    error.chain().any(|source| {
        source
            .downcast_ref::<PayloadFailure>()
            .is_some_and(|failure| failure.disposition() == "controlled_halt")
    })
}

#[derive(Debug, PartialEq)]
enum IncomingMessage {
    Payload(Vec<u8>),
    ReplyPong(Vec<u8>),
    Ignore,
    Closed,
}

pub(crate) struct ConnectionCore {
    socket: RithmicSocket,
    session: RithmicSession,
    login_ledger: super::login_ledger::LoginGuard,
    session_reservation: super::session_registry::Reservation,
    response_timeout: Duration,
    heartbeat_deadline: Instant,
    awaiting_heartbeat: bool,
    maintenance_active: MaintenanceGuard,
    capture_connection_id: u64,
    capture: super::capture::CaptureHandle,
    #[cfg(test)]
    fail_next_send: bool,
}

/// A connection whose RequestLogout write was attempted; `finish` waits for ResponseLogout and closes.
pub(crate) struct LoggingOut {
    connection: ConnectionCore,
    deadline: Instant,
    sent: bool,
}

/// Only `send_logout` and `Drop` take the core out, and both consume the wrapper.
pub(crate) struct RithmicConnection(Option<ConnectionCore>);

impl std::ops::Deref for RithmicConnection {
    type Target = ConnectionCore;
    fn deref(&self) -> &ConnectionCore {
        self.0
            .as_ref()
            .expect("Rithmic connection core is present until consumed")
    }
}

impl std::ops::DerefMut for RithmicConnection {
    fn deref_mut(&mut self) -> &mut ConnectionCore {
        self.0
            .as_mut()
            .expect("Rithmic connection core is present until consumed")
    }
}

/// Plan :407 (R2f): dropping a live connection decides the logout. The entry ends now, so the same
/// profile can reconnect at once; RequestLogout and Close run on the finisher. Panicking, or no
/// finisher built: nothing is sent and Reservation::drop keeps the residual.
impl Drop for RithmicConnection {
    fn drop(&mut self) {
        let Some(mut core) = self.0.take() else {
            return;
        };
        if std::thread::panicking() {
            return;
        }
        let Some(finisher) = super::logout_finisher::started() else {
            return;
        };
        core.session_reservation.end_provisionally();
        finisher.spawn_tracked(async move {
            core.send_logout(LOGOUT_BUDGET).await.finish().await;
        });
    }
}

impl RithmicConnection {
    pub(crate) async fn close(self, budget: Duration) -> bool {
        self.send_logout(budget).await.finish().await
    }

    pub(crate) async fn send_logout(mut self, budget: Duration) -> LoggingOut {
        let core = self
            .0
            .take()
            .expect("Rithmic connection core is present until consumed");
        core.send_logout(budget).await
    }
}

impl ConnectionCore {
    /// R2h: sent from the live connection, so a failure or cancel after login_ok drops it into the Drop logout.
    async fn send_initial_heartbeat(&mut self, frame: Vec<u8>) -> Result<()> {
        ensure_provider_io_allowed(self.maintenance_active.as_ref())?;
        #[cfg(test)]
        super::login_ledger::wait_before_heartbeat_for_test().await;
        send_binary(&mut self.socket, frame, self.response_timeout).await?;
        self.heartbeat_deadline = deadline_after(self.response_timeout)?;
        Ok(())
    }

    /// Q2=B: once RequestLogout is written the registry entry ends at once (residual until ResponseLogout).
    async fn send_logout(mut self, budget: Duration) -> LoggingOut {
        let budget = budget.min(LOGOUT_BUDGET);
        let deadline = deadline_after(budget).unwrap_or_else(|_| Instant::now());
        let mut sent = false;
        if let Ok(frame) = self.session.begin_logout() {
            let wait = deadline.saturating_duration_since(Instant::now());
            match send_binary(&mut self.socket, frame, wait).await {
                Ok(()) => {
                    self.login_ledger.logout("logout_sent", None);
                    self.session_reservation.end_provisionally();
                    sent = true;
                }
                Err(_) => self
                    .login_ledger
                    .logout("logout_failed", Some("write_failed")),
            }
        }
        LoggingOut {
            connection: self,
            deadline,
            sent,
        }
    }
}

impl LoggingOut {
    pub(crate) async fn finish(self) -> bool {
        let LoggingOut {
            connection: mut this,
            deadline,
            sent,
        } = self;
        let remaining = || deadline.saturating_duration_since(Instant::now());
        let mut logged_out = false;

        if sent {
            loop {
                let wait = remaining();
                if wait.is_zero() {
                    this.login_ledger.logout("logout_timeout", None);
                    break;
                }
                match timeout(wait, this.socket.next()).await {
                    Ok(Some(Ok(message))) => match classify_message(message) {
                        Ok(IncomingMessage::Payload(payload))
                            if matches!(codec::template_id(&payload), Ok(13)) =>
                        {
                            match this.session.accept_logout(&payload) {
                                Ok(()) => {
                                    this.session_reservation.mark_logged_out();
                                    this.session_reservation.end_now();
                                    this.login_ledger.logout("logout_ok", None);
                                    logged_out = true;
                                }
                                Err(_) => {
                                    this.login_ledger.logout("logout_failed", Some("rejected"));
                                }
                            }
                            break;
                        }
                        Ok(IncomingMessage::Payload(_)) | Ok(IncomingMessage::Ignore) => {}
                        Ok(IncomingMessage::ReplyPong(payload)) => {
                            if await_write(
                                this.socket.send(Message::Pong(payload.into())),
                                remaining(),
                                "Rithmic Pong write",
                            )
                            .await
                            .is_err()
                            {
                                this.login_ledger
                                    .logout("logout_failed", Some("receive_failed"));
                                break;
                            }
                        }
                        Ok(IncomingMessage::Closed) | Err(_) => {
                            this.login_ledger
                                .logout("logout_failed", Some("receive_failed"));
                            break;
                        }
                    },
                    Ok(None) | Ok(Some(Err(_))) => {
                        this.login_ledger
                            .logout("logout_failed", Some("receive_failed"));
                        break;
                    }
                    Err(_) => {
                        this.login_ledger.logout("logout_timeout", None);
                        break;
                    }
                }
            }
        }

        let wait = remaining();
        let close_sent = await_write(
            this.socket.send(Message::Close(Some(
                tokio_tungstenite::tungstenite::protocol::CloseFrame {
                    code:
                        tokio_tungstenite::tungstenite::protocol::frame::coding::CloseCode::Normal,
                    reason: "".into(),
                },
            ))),
            wait,
            "Rithmic close write",
        )
        .await
        .is_ok();
        if close_sent {
            while !remaining().is_zero() {
                match timeout(remaining(), this.socket.next()).await {
                    Ok(Some(Ok(Message::Close(_)))) | Ok(None) | Ok(Some(Err(_))) | Err(_) => break,
                    Ok(Some(Ok(_))) => continue,
                }
            }
        }
        logged_out
    }
}

#[derive(Debug, PartialEq)]
pub(crate) enum ConnectionEvent {
    HeartbeatConfirmed,
    Payload(Vec<u8>),
}

#[derive(Clone, Copy)]
pub(crate) struct ReconnectPolicy {
    initial_backoff: Duration,
    max_backoff: Duration,
}

impl ReconnectPolicy {
    pub(crate) fn new(initial_backoff: Duration, max_backoff: Duration) -> Result<Self> {
        ensure!(
            !initial_backoff.is_zero(),
            "Rithmic reconnect initial_backoff must be positive"
        );
        ensure!(
            initial_backoff <= max_backoff,
            "Rithmic reconnect max_backoff must not be below initial_backoff"
        );
        Ok(Self {
            initial_backoff,
            max_backoff,
        })
    }
}

pub(crate) struct ReconnectRuntimeConfig<N> {
    response_timeout: Duration,
    policy: ReconnectPolicy,
    maintenance_now: N,
    maintenance_poll_delay: Duration,
    verification_budget: bool,
    stop: Option<tokio::sync::watch::Receiver<bool>>,
}

impl<N> ReconnectRuntimeConfig<N> {
    pub(crate) fn new(
        response_timeout: Duration,
        policy: ReconnectPolicy,
        maintenance_now: N,
    ) -> Self {
        Self {
            response_timeout,
            policy,
            maintenance_now,
            maintenance_poll_delay: MAINTENANCE_POLL_DELAY,
            verification_budget: true,
            stop: None,
        }
    }

    pub(crate) fn with_stop(mut self, stop: tokio::sync::watch::Receiver<bool>) -> Self {
        self.stop = Some(stop);
        self
    }

    pub(crate) fn with_maintenance_poll_delay(mut self, delay: Duration) -> Self {
        self.maintenance_poll_delay = delay;
        self
    }

    pub(crate) fn without_verification_budget(mut self) -> Self {
        self.verification_budget = false;
        self
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ConnectionPreparation {
    Startup,
    Retry,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum PayloadOutcome {
    Handled,
    RuntimeVerified,
}

#[derive(Default)]
pub(crate) struct MaintenanceRecoveryBudget {
    verification_required: bool,
    failed_attempts: u8,
}

impl MaintenanceRecoveryBudget {
    pub(crate) fn observe_maintenance(&mut self) {
        self.verification_required = true;
        self.failed_attempts = 0;
    }

    pub(crate) fn connection_stable(&mut self) {
        self.verification_required = false;
        self.failed_attempts = 0;
    }

    pub(crate) fn transport_failure_exhausted(&mut self) -> bool {
        if !self.verification_required {
            return false;
        }
        self.failed_attempts = self.failed_attempts.saturating_add(1);
        self.failed_attempts >= POST_MAINTENANCE_VERIFICATION_ATTEMPTS
    }
}

pub(crate) async fn run_with_reconnect<F, P, N>(
    url: &str,
    login: LoginParameters,
    startup_payloads: Vec<Vec<u8>>,
    mut prepare_connection: P,
    mut handle_payload: F,
    runtime: ReconnectRuntimeConfig<N>,
) -> Result<()>
where
    F: FnMut(Vec<u8>) -> Result<PayloadOutcome>,
    P: FnMut(ConnectionPreparation) -> Result<()>,
    N: Fn() -> DateTime<Utc> + Send + Sync + 'static,
{
    let ReconnectRuntimeConfig {
        response_timeout,
        policy,
        maintenance_now,
        maintenance_poll_delay,
        verification_budget,
        mut stop,
    } = runtime;
    let maintenance_now = Arc::new(maintenance_now);
    let mut backoffs = ReconnectBackoffs::new(policy);
    let mut maintenance_recovery = MaintenanceRecoveryBudget::default();
    let mut stable_connection_observed = false;

    loop {
        if stop_requested(&stop) {
            return Ok(());
        }
        if maintenance_active(maintenance_now()) {
            maintenance_recovery.observe_maintenance();
            info!(
                delay_seconds = maintenance_poll_delay.as_secs_f64(),
                "Rithmic maintenance active; provider connection suppressed"
            );
            let delay = maintenance_retry_delay(maintenance_now())
                .map_or(maintenance_poll_delay, |until_open| {
                    until_open.min(maintenance_poll_delay)
                });
            info!(
                delay_seconds = delay.as_secs_f64(),
                "Rithmic maintenance retry scheduled"
            );
            if wait_for_stop(&mut stop, tokio::time::sleep(delay)).await {
                return Ok(());
            }
            continue;
        }
        let guard_clock = Arc::clone(&maintenance_now);
        let connection_guard = maintenance_guard_from_clock(move || guard_clock());
        let retry_cause = match connect_with_maintenance_guard(
            url,
            login.clone(),
            response_timeout,
            connection_guard,
        )
        .await
        {
            Ok(mut connection) => {
                let outcome: Result<RetryCause> = async {
                    let mut startup_pending = true;
                    let mut heartbeat_confirmations = 0_u32;
                    Ok('connected: loop {
                    if stop_requested(&stop) {
                        break 'connected RetryCause::Transport;
                    }
                    if maintenance_active(maintenance_now()) {
                        info!("Rithmic maintenance started; closing active provider session");
                        break 'connected RetryCause::Maintenance;
                    }
                    match connection
                        .next_event_guarded_with_stop(
                            || maintenance_active(maintenance_now()),
                            &mut stop,
                        )
                        .await
                    {
                        Ok(None) => break 'connected RetryCause::Transport,
                        Ok(Some(ConnectionEvent::HeartbeatConfirmed)) => {
                            heartbeat_confirmations = heartbeat_confirmations.saturating_add(1);
                            if startup_pending {
                                if maintenance_active(maintenance_now()) {
                                    break 'connected RetryCause::Maintenance;
                                }
                                prepare_connection(ConnectionPreparation::Startup)
                                    .context("Rithmic startup preparation failed")?;
                                for payload in &startup_payloads {
                                    if stop_requested(&stop) {
                                        break 'connected RetryCause::Transport;
                                    }
                                    if maintenance_active(maintenance_now()) {
                                        break 'connected RetryCause::Maintenance;
                                    }
                                    let template_id = codec::template_id(payload)
                                        .context("invalid Rithmic startup payload")?;
                                    if let Err(error) =
                                        connection.send_payload(payload.clone()).await
                                    {
                                        warn!(%error, "Rithmic startup write failed; reconnecting");
                                        break 'connected RetryCause::Transport;
                                    }
                                    info!(
                                        template_id,
                                        payload_len = payload.len(),
                                        "Rithmic startup payload sent"
                                    );
                                }
                                startup_pending = false;
                            }
                            if heartbeat_establishes_stability(heartbeat_confirmations) {
                                backoffs.connection_stable();
                            }
                        }
                        Ok(Some(ConnectionEvent::Payload(payload))) => {
                            match handle_payload_with_diagnostics(payload, &mut handle_payload) {
                                Ok(outcome) => observe_payload_outcome(
                                    outcome,
                                    &mut stable_connection_observed,
                                    &mut maintenance_recovery,
                                ),
                                Err(error) => {
                                    return Err(mark_stable_connection(
                                        error,
                                        stable_connection_observed,
                                    ));
                                }
                            }
                        }
                        Err(error) => {
                            if maintenance_active(maintenance_now()) {
                                break 'connected RetryCause::Maintenance;
                            }
                            let classified = classify_connection_error(
                                error,
                                "fatal Rithmic session failure",
                                "Rithmic connection lost; reconnecting",
                            );
                            match classified {
                                Ok(cause) => break 'connected cause,
                                Err(error) => {
                                    return Err(mark_stable_connection(
                                        error,
                                        stable_connection_observed,
                                    ));
                                }
                            }
                        }
                    }
                    })
                }
                .await;
                connection.close(LOGOUT_BUDGET).await;
                let retry_cause = outcome?;
                if stop_requested(&stop) {
                    return Ok(());
                }
                retry_cause
            }
            Err(_error) if maintenance_active(maintenance_now()) => RetryCause::Maintenance,
            Err(error) => match classify_connection_error(
                error,
                "fatal Rithmic handshake failure",
                "Rithmic connection failed; reconnecting",
            ) {
                Ok(cause) => cause,
                Err(error) => {
                    return Err(mark_stable_connection(error, stable_connection_observed));
                }
            },
        };

        if retry_cause == RetryCause::Maintenance {
            prepare_connection(ConnectionPreparation::Retry)
                .context("Rithmic maintenance preparation failed")?;
            continue;
        }
        let mut delay = backoffs.next_delay(retry_cause);
        prepare_connection(ConnectionPreparation::Retry)
            .context("Rithmic retry preparation failed")?;
        if verification_budget && maintenance_recovery.transport_failure_exhausted() {
            if maintenance_recovery.failed_attempts == POST_MAINTENANCE_VERIFICATION_ATTEMPTS {
                warn!(
                    attempts = POST_MAINTENANCE_VERIFICATION_ATTEMPTS,
                    runtime_state = "not_ready",
                    delay_seconds = maintenance_poll_delay.as_secs_f64(),
                    "Rithmic post-maintenance verification failed; one more try after the delay"
                );
                delay = maintenance_poll_delay;
            } else {
                warn!(
                    runtime_state = "not_ready",
                    provider_io = "quiescent",
                    "Rithmic post-maintenance verification exhausted; provider I/O quiescent until the next maintenance window"
                );
                while !maintenance_active(maintenance_now()) {
                    let poll = tokio::time::sleep(maintenance_poll_delay);
                    if wait_for_stop(&mut stop, poll).await {
                        return Ok(());
                    }
                }
                continue;
            }
        }
        if wait_for_stop(&mut stop, tokio::time::sleep(delay)).await {
            return Ok(());
        }
    }
}

fn observe_payload_outcome(
    outcome: PayloadOutcome,
    stable_connection_observed: &mut bool,
    maintenance_recovery: &mut MaintenanceRecoveryBudget,
) {
    if outcome == PayloadOutcome::RuntimeVerified {
        *stable_connection_observed = true;
        maintenance_recovery.connection_stable();
    }
}

fn handle_payload_with_diagnostics<F>(
    payload: Vec<u8>,
    handle_payload: &mut F,
) -> Result<PayloadOutcome>
where
    F: FnMut(Vec<u8>) -> Result<PayloadOutcome>,
{
    let payload_len = payload.len();
    let template_id = codec::template_id(&payload).ok();
    match handle_payload(payload) {
        Ok(outcome) => Ok(outcome),
        Err(mut error) => {
            if let Some(failure) = error.downcast_mut::<PayloadFailure>() {
                failure.attach_transport(template_id, payload_len);
                return Err(error);
            }
            Err(error.context(format!(
                "Rithmic payload handler failed: template_id={} payload_len={payload_len}",
                template_id.map_or_else(|| "unknown".to_string(), |value| value.to_string())
            )))
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub(super) enum RetryCause {
    Transport,
    Maintenance,
}

fn stop_requested(stop: &Option<tokio::sync::watch::Receiver<bool>>) -> bool {
    stop.as_ref()
        .is_some_and(|receiver| *receiver.borrow() || receiver.has_changed().is_err())
}

async fn wait_for_stop<F: std::future::Future>(
    stop: &mut Option<tokio::sync::watch::Receiver<bool>>,
    future: F,
) -> bool {
    let Some(receiver) = stop.as_mut() else {
        future.await;
        return false;
    };
    if *receiver.borrow() {
        return true;
    }
    tokio::select! {
        _ = future => false,
        _ = receiver.wait_for(|stopped| *stopped) => true,
    }
}

pub(super) async fn stop_changed(stop: &mut Option<tokio::sync::watch::Receiver<bool>>) {
    if let Some(receiver) = stop.as_mut() {
        let _ = receiver.wait_for(|stopped| *stopped).await;
    } else {
        std::future::pending::<()>().await;
    }
}

pub(super) struct ReconnectBackoffs {
    policy: ReconnectPolicy,
    transport: Duration,
}

impl ReconnectBackoffs {
    pub(super) fn new(policy: ReconnectPolicy) -> Self {
        Self {
            transport: policy.initial_backoff,
            policy,
        }
    }

    fn connection_stable(&mut self) {
        self.transport = self.policy.initial_backoff;
    }

    pub(super) fn next_delay(&mut self, cause: RetryCause) -> Duration {
        let backoff = match cause {
            RetryCause::Transport => &mut self.transport,
            RetryCause::Maintenance => return Duration::ZERO,
        };
        let delay = *backoff;
        *backoff = next_backoff(*backoff, self.policy.max_backoff);
        delay
    }
}

fn classify_connection_error(
    error: anyhow::Error,
    fatal_context: &str,
    retry_message: &str,
) -> Result<RetryCause> {
    if is_fatal_session_error(&error) {
        return Err(error.context(fatal_context.to_string()));
    }
    if !is_retryable_connection_error(&error) {
        return Err(error.context(fatal_context.to_string()));
    }
    warn!(%error, "{retry_message}");
    Ok(RetryCause::Transport)
}

fn next_backoff(current: Duration, maximum: Duration) -> Duration {
    current.saturating_mul(2).min(maximum)
}

pub(crate) fn heartbeat_establishes_stability(confirmations: u32) -> bool {
    confirmations >= 2
}

pub(crate) async fn connect(
    url: &str,
    login: LoginParameters,
    response_timeout: Duration,
) -> Result<RithmicConnection> {
    connect_with_maintenance_guard(url, login, response_timeout, maintenance_guard()).await
}

pub(crate) async fn connect_with_maintenance_guard(
    url: &str,
    login: LoginParameters,
    response_timeout: Duration,
    maintenance_active: MaintenanceGuard,
) -> Result<RithmicConnection> {
    let capture = super::capture::process_capture().clone();
    connect_with_maintenance_guard_and_capture(
        url,
        login,
        response_timeout,
        maintenance_active,
        capture,
    )
    .await
}

#[cfg(test)]
pub(crate) async fn connect_with_capture(
    url: &str,
    login: LoginParameters,
    response_timeout: Duration,
    capture: super::capture::CaptureHandle,
) -> Result<RithmicConnection> {
    connect_with_maintenance_guard_and_capture(
        url,
        login,
        response_timeout,
        maintenance_guard(),
        capture,
    )
    .await
}

pub(super) async fn connect_with_maintenance_guard_and_capture(
    url: &str,
    login: LoginParameters,
    response_timeout: Duration,
    maintenance_active: MaintenanceGuard,
    capture: super::capture::CaptureHandle,
) -> Result<RithmicConnection> {
    let plant = login.plant_label();
    let reservation_target = login.session_registry().map(|(dir, profile)| {
        use super::session_registry::SessionKey;
        (
            PathBuf::from(dir),
            SessionKey {
                user: login.user().to_owned(),
                system: login.system_name().to_owned(),
                plant: plant.to_owned(),
                profile: profile.to_owned(),
            },
        )
    });
    let hourly_login_cap = login.hourly_login_cap();
    let mut session = RithmicSession::new(login);

    ensure_provider_io_allowed(maintenance_active.as_ref())
        .map_err(|error| mark_connect_phase(error, ConnectPhase::DiscoveryWebsocket))?;
    let mut session_reservation = session_reservation_target(reservation_target, hourly_login_cap)?;
    ensure_provider_io_allowed(maintenance_active.as_ref())
        .map_err(|error| mark_connect_phase(error, ConnectPhase::DiscoveryWebsocket))?;
    let (mut discovery, _) = match timeout(response_timeout, connect_async(url)).await {
        Ok(Ok(connection)) => {
            super::login_ledger::socket(plant, "system_info", Ok(()));
            connection
        }
        Ok(Err(error)) => {
            super::login_ledger::socket(plant, "system_info", Err("websocket_connect_failed"));
            return Err(mark_connect_phase(
                mark_retryable_transport(error.into()),
                ConnectPhase::DiscoveryWebsocket,
            ));
        }
        Err(error) => {
            super::login_ledger::socket(plant, "system_info", Err("websocket_connect_timeout"));
            return Err(mark_connect_phase(
                mark_retryable_transport(
                    anyhow::Error::new(error).context("Rithmic system-info connection timed out"),
                ),
                ConnectPhase::DiscoveryWebsocket,
            ));
        }
    };
    let discovery_exchange = async {
        ensure_provider_io_allowed(maintenance_active.as_ref())?;
        send_binary(
            &mut discovery,
            session.begin_system_info()?,
            response_timeout,
        )
        .await?;
        ensure_provider_io_allowed(maintenance_active.as_ref())?;
        let response = receive_binary_guarded(
            &mut discovery,
            response_timeout,
            maintenance_active.as_ref(),
        )
        .await?;
        session.reject_terminal(&response)?;
        session.accept_system_info(&response)
    }
    .await;
    discovery_exchange
        .map_err(|error| mark_connect_phase(error, ConnectPhase::DiscoveryExchange))?;
    drop(discovery);

    ensure_provider_io_allowed(maintenance_active.as_ref())
        .map_err(|error| mark_connect_phase(error, ConnectPhase::LoginWebsocket))?;
    let (mut socket, _) = match timeout(response_timeout, connect_async(url)).await {
        Ok(Ok(connection)) => {
            super::login_ledger::socket(plant, "login", Ok(()));
            connection
        }
        Ok(Err(error)) => {
            super::login_ledger::socket(plant, "login", Err("websocket_connect_failed"));
            return Err(mark_connect_phase(
                mark_retryable_transport(error.into()),
                ConnectPhase::LoginWebsocket,
            ));
        }
        Err(error) => {
            super::login_ledger::socket(plant, "login", Err("websocket_connect_timeout"));
            return Err(mark_connect_phase(
                mark_retryable_transport(
                    anyhow::Error::new(error).context("Rithmic login connection timed out"),
                ),
                ConnectPhase::LoginWebsocket,
            ));
        }
    };
    let mut login_ledger = super::login_ledger::LoginGuard::new(plant);
    let login_exchange = async {
        session.mark_reconnected()?;
        ensure_provider_io_allowed(maintenance_active.as_ref())?;
        let frame = session.begin_login()?;
        session_reservation
            .mark_login_sent()
            .map_err(anyhow::Error::new)?;
        ensure_provider_io_allowed(maintenance_active.as_ref())?;
        super::login_ledger::login_sent(plant);
        send_binary(&mut socket, frame, response_timeout).await?;
        ensure_provider_io_allowed(maintenance_active.as_ref())?;
        let response =
            receive_binary_guarded(&mut socket, response_timeout, maintenance_active.as_ref())
                .await?;
        session.reject_terminal(&response)?;
        let heartbeat = session.accept_login(&response)?;
        login_ledger.login_ok();
        Ok::<_, anyhow::Error>(heartbeat)
    }
    .await;
    let login_exchange = match login_exchange {
        Ok(value) => value,
        Err(error) => {
            if session.state() == super::session::SessionState::Failed {
                let (reason, code) = super::session::failure_diagnostics(&error);
                if let Some(code) = super::session::login_rejection(&error) {
                    session_reservation.latch_login_reject(code);
                }
                super::login_ledger::rejected(plant, reason, code);
            }
            return Err(mark_connect_phase(error, ConnectPhase::LoginExchange));
        }
    };

    // The deadline is a stale placeholder until the heartbeat is sent; next_event never runs before then.
    let mut connection = RithmicConnection(Some(ConnectionCore {
        socket,
        session,
        login_ledger,
        session_reservation,
        response_timeout,
        heartbeat_deadline: Instant::now(),
        awaiting_heartbeat: true,
        maintenance_active,
        capture_connection_id: super::capture::next_connection_id(),
        capture,
        #[cfg(test)]
        fail_next_send: false,
    }));
    connection
        .send_initial_heartbeat(login_exchange)
        .await
        .map_err(|error| mark_connect_phase(error, ConnectPhase::InitialHeartbeat))?;
    Ok(connection)
}

fn session_reservation_target(
    target: Option<(PathBuf, super::session_registry::SessionKey)>,
    hourly_login_cap: Option<usize>,
) -> Result<super::session_registry::Reservation> {
    use super::session_registry::{Refusal, Registry};

    let Some((dir, key)) = target else {
        return Err(mark_connect_phase(
            anyhow::Error::new(Refusal::RegistryUnavailable(
                "session registry is not configured".into(),
            )),
            ConnectPhase::DiscoveryWebsocket,
        ));
    };
    let registry = Registry::shared(dir).map_err(|refusal| {
        mark_connect_phase(
            anyhow::Error::new(refusal),
            ConnectPhase::DiscoveryWebsocket,
        )
    })?;
    registry
        .reserve_capped(&key, hourly_login_cap)
        .map_err(|refusal| {
            mark_connect_phase(
                anyhow::Error::new(refusal),
                ConnectPhase::DiscoveryWebsocket,
            )
        })
}

fn ensure_provider_io_allowed<N>(maintenance_active: &N) -> Result<()>
where
    N: Fn() -> bool + ?Sized,
{
    if maintenance_active() {
        return Err(MaintenanceSuppressed.into());
    }
    Ok(())
}

impl ConnectionCore {
    #[cfg(test)]
    pub(crate) fn fail_next_send_for_test(&mut self) {
        self.fail_next_send = true;
    }

    pub(crate) async fn send_payload(&mut self, payload: Vec<u8>) -> Result<()> {
        let capture = self.capture.clone();
        self.send_payload_with_capture(payload, &capture).await
    }

    async fn send_payload_with_capture(
        &mut self,
        payload: Vec<u8>,
        capture: &super::capture::CaptureHandle,
    ) -> Result<()> {
        ensure_provider_io_allowed(self.maintenance_active.as_ref())?;
        let template_id = codec::capture_template_id(&payload);
        if template_id.is_none() {
            capture.note_auth_exclusion();
        }
        if payload.len() > 256 * 1024 {
            capture.note_oversize();
        }
        if matches!(template_id, Some(10 | 11)) {
            capture.note_auth_exclusion();
        }
        if super::capture::eligible_template(super::capture::Direction::Outbound, template_id) {
            #[cfg(test)]
            let inject_send_failure = std::mem::take(&mut self.fail_next_send);
            #[cfg(not(test))]
            let inject_send_failure = false;
            let socket = &mut self.socket;
            let response_timeout = self.response_timeout;
            return super::capture::before_outbound_write(
                capture,
                template_id,
                payload,
                self.capture_connection_id,
                move |payload| async move {
                    if inject_send_failure {
                        Err(mark_retryable_transport(anyhow::anyhow!(
                            "Rithmic binary write timed out"
                        )))
                    } else {
                        send_binary(socket, payload, response_timeout).await
                    }
                },
            )
            .await;
        }
        send_binary(&mut self.socket, payload, self.response_timeout).await
    }

    pub(crate) async fn next_event(&mut self) -> Result<ConnectionEvent> {
        self.next_event_guarded(|| false).await
    }

    pub(crate) async fn next_event_guarded<N>(
        &mut self,
        maintenance_active: N,
    ) -> Result<ConnectionEvent>
    where
        N: Fn() -> bool,
    {
        let connection_guard = self.maintenance_active.clone();
        self.next_event_guarded_inner(move || connection_guard.is_active() || maintenance_active())
            .await
    }

    async fn next_event_guarded_inner<N>(
        &mut self,
        maintenance_active: N,
    ) -> Result<ConnectionEvent>
    where
        N: Fn() -> bool,
    {
        let capture = self.capture.clone();
        self.next_event_guarded_with_capture(maintenance_active, &capture)
            .await
    }

    async fn next_event_guarded_with_stop<N>(
        &mut self,
        maintenance_active: N,
        stop: &mut Option<tokio::sync::watch::Receiver<bool>>,
    ) -> Result<Option<ConnectionEvent>>
    where
        N: Fn() -> bool,
    {
        let capture = self.capture.clone();
        self.next_event_guarded_with_optional_stop(maintenance_active, &capture, Some(stop))
            .await
    }

    async fn next_event_guarded_with_capture<N>(
        &mut self,
        maintenance_active: N,
        capture: &super::capture::CaptureHandle,
    ) -> Result<ConnectionEvent>
    where
        N: Fn() -> bool,
    {
        self.next_event_guarded_with_optional_stop(maintenance_active, capture, None)
            .await
            .map(|event| event.expect("no stop receiver on legacy read path"))
    }

    async fn next_event_guarded_with_optional_stop<N>(
        &mut self,
        maintenance_active: N,
        capture: &super::capture::CaptureHandle,
        mut stop: Option<&mut Option<tokio::sync::watch::Receiver<bool>>>,
    ) -> Result<Option<ConnectionEvent>>
    where
        N: Fn() -> bool,
    {
        loop {
            ensure_provider_io_allowed(&maintenance_active)?;
            let message = if let Some(stop) = stop.as_deref_mut() {
                tokio::select! {
                    message = self.socket.next() => Some(message),
                    () = sleep_until(self.heartbeat_deadline) => None,
                    () = stop_changed(stop) => return Ok(None),
                }
            } else {
                tokio::select! {
                    message = self.socket.next() => Some(message),
                    () = sleep_until(self.heartbeat_deadline) => None,
                }
            };
            ensure_provider_io_allowed(&maintenance_active)?;

            if let Some(message) = message {
                let message = match message {
                    Some(Ok(message)) => message,
                    Some(Err(error)) => {
                        return Err(mark_retryable_transport(error.into()));
                    }
                    None => {
                        return Err(mark_retryable_transport(anyhow::anyhow!(
                            "Rithmic connection ended"
                        )));
                    }
                };
                match classify_message(message)? {
                    IncomingMessage::Payload(payload) => {
                        let template_id = codec::capture_template_id(&payload);
                        if template_id.is_none() {
                            capture.note_auth_exclusion();
                        }
                        if payload.len() > 256 * 1024 {
                            capture.note_oversize();
                        }
                        if matches!(template_id, Some(10 | 11)) {
                            capture.note_auth_exclusion();
                        }
                        let accepted_control = super::capture::before_action(
                            capture,
                            super::capture::Direction::Inbound,
                            template_id,
                            payload.len(),
                            self.capture_connection_id,
                            &payload,
                            || {
                                codec::template_id(&payload).map_err(UndecodableMessage)?;
                                self.session.accept_control(&payload)
                            },
                        )?;
                        if accepted_control {
                            ensure!(
                                self.awaiting_heartbeat,
                                "Rithmic sent an unexpected heartbeat response"
                            );
                            self.awaiting_heartbeat = false;
                            self.heartbeat_deadline =
                                deadline_after(self.session.heartbeat_interval()?)?;
                            return Ok(Some(ConnectionEvent::HeartbeatConfirmed));
                        }
                        return Ok(Some(ConnectionEvent::Payload(payload)));
                    }
                    IncomingMessage::ReplyPong(payload) => {
                        ensure!(
                            !maintenance_active(),
                            "Rithmic maintenance started before Pong write"
                        );
                        await_write(
                            self.socket.send(Message::Pong(payload.into())),
                            self.response_timeout,
                            "Rithmic Pong write",
                        )
                        .await?;
                    }
                    IncomingMessage::Ignore => {}
                    IncomingMessage::Closed => {
                        return Err(mark_retryable_transport(anyhow::anyhow!(
                            "Rithmic connection closed"
                        )));
                    }
                }
                continue;
            }

            if self.awaiting_heartbeat {
                return Err(mark_retryable_transport(anyhow::anyhow!(
                    "Rithmic heartbeat response timed out"
                )));
            }
            ensure!(
                !maintenance_active(),
                "Rithmic maintenance started before heartbeat write"
            );
            send_binary(
                &mut self.socket,
                self.session.heartbeat()?,
                self.response_timeout,
            )
            .await?;
            self.awaiting_heartbeat = true;
            self.heartbeat_deadline = deadline_after(self.response_timeout)?;
        }
    }

    #[cfg(test)]
    fn state(&self) -> super::session::SessionState {
        self.session.state()
    }
}

fn deadline_after(delay: Duration) -> Result<Instant> {
    Instant::now()
        .checked_add(delay)
        .context("Rithmic timer delay exceeds Instant range")
}

async fn send_binary(socket: &mut RithmicSocket, payload: Vec<u8>, wait: Duration) -> Result<()> {
    await_write(
        socket.send(Message::Binary(payload.into())),
        wait,
        "Rithmic binary write",
    )
    .await
}

async fn receive_binary(socket: &mut RithmicSocket, wait: Duration) -> Result<Vec<u8>> {
    receive_binary_guarded(socket, wait, &|| false).await
}

async fn receive_binary_guarded<N>(
    socket: &mut RithmicSocket,
    wait: Duration,
    maintenance_active: &N,
) -> Result<Vec<u8>>
where
    N: Fn() -> bool + ?Sized,
{
    match timeout(
        wait,
        receive_protocol_payload_guarded(socket, wait, maintenance_active),
    )
    .await
    {
        Ok(result) => result,
        Err(error) => Err(mark_retryable_transport(
            anyhow::Error::new(error).context("Rithmic response timed out"),
        )),
    }
}

async fn receive_protocol_payload(socket: &mut RithmicSocket, wait: Duration) -> Result<Vec<u8>> {
    receive_protocol_payload_guarded(socket, wait, &|| false).await
}

async fn receive_protocol_payload_guarded<N>(
    socket: &mut RithmicSocket,
    wait: Duration,
    maintenance_active: &N,
) -> Result<Vec<u8>>
where
    N: Fn() -> bool + ?Sized,
{
    while let Some(message) = socket.next().await {
        let message = message.map_err(|error| mark_retryable_transport(error.into()))?;
        match classify_message(message)? {
            IncomingMessage::Payload(payload) => return Ok(payload),
            IncomingMessage::ReplyPong(payload) => {
                ensure_provider_io_allowed(maintenance_active)?;
                await_write(
                    socket.send(Message::Pong(payload.into())),
                    wait,
                    "Rithmic Pong write",
                )
                .await?
            }
            IncomingMessage::Ignore => {}
            IncomingMessage::Closed => {
                return Err(mark_retryable_transport(anyhow::anyhow!(
                    "Rithmic connection closed"
                )));
            }
        }
    }
    Err(mark_retryable_transport(anyhow::anyhow!(
        "Rithmic connection ended"
    )))
}

async fn await_write<F, E>(write: F, wait: Duration, operation: &str) -> Result<()>
where
    F: Future<Output = std::result::Result<(), E>>,
    E: Error + Send + Sync + 'static,
{
    match timeout(wait, write).await {
        Ok(Ok(())) => Ok(()),
        Ok(Err(error)) => Err(mark_retryable_transport(anyhow::Error::new(error))),
        Err(error) => Err(mark_retryable_transport(
            anyhow::Error::new(error).context(format!("{operation} timed out")),
        )),
    }
}

fn classify_message(message: Message) -> Result<IncomingMessage> {
    match message {
        Message::Binary(payload) => Ok(IncomingMessage::Payload(payload.to_vec())),
        Message::Ping(payload) => Ok(IncomingMessage::ReplyPong(payload.to_vec())),
        Message::Pong(_) => Ok(IncomingMessage::Ignore),
        Message::Close(_) => Ok(IncomingMessage::Closed),
        _ => Err(UndecodableMessage(anyhow::anyhow!(
            "Rithmic sent a non-binary protocol message"
        ))
        .into()),
    }
}

#[cfg(test)]
#[path = "transport/transport_capture_business_owner_tests.rs"]
mod capture_business_owner_tests;
#[cfg(test)]
#[path = "capture/lifecycle_tests.rs"]
mod capture_lifecycle_tests;
#[cfg(test)]
#[path = "transport/transport_capture_path_tests.rs"]
mod capture_path_tests;

#[cfg(test)]
#[path = "transport/transport_capture_sink_matrix.rs"]
mod capture_sink_matrix;

#[cfg(test)]
#[path = "transport/login_ledger_tests.rs"]
mod login_ledger_tests;
#[cfg(test)]
#[path = "transport/logout_tests.rs"]
mod logout_tests;
#[cfg(test)]
#[path = "transport/oneshot_logout_tests.rs"]
mod oneshot_logout_tests;
#[cfg(test)]
#[path = "transport/reconnect_logout_tests.rs"]
mod reconnect_logout_tests;
#[cfg(test)]
#[path = "transport/stop_logout_tests.rs"]
mod stop_logout_tests;

#[cfg(test)]
pub(crate) mod tests {

    use super::super::session::{Plant, RithmicSession, SessionState};
    use super::super::{codec, protocol};
    use super::*;
    use std::sync::OnceLock;
    use std::sync::{
        atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
        Arc, Mutex,
    };
    use tokio::net::TcpListener;
    use tokio::sync::oneshot;
    use tokio_tungstenite::accept_async;

    fn utc(value: &str) -> DateTime<Utc> {
        DateTime::parse_from_rfc3339(value)
            .unwrap()
            .with_timezone(&Utc)
    }

    #[test]
    fn retry_and_stability_markers_remain_independent() {
        let retryable = mark_retryable_transport(anyhow::anyhow!("socket unavailable"));
        assert!(is_retryable_transport_error(&retryable));
        assert!(!error_after_stable_connection(&retryable));

        let stable = mark_stable_connection(retryable, true);
        assert!(is_retryable_transport_error(&stable));
        assert!(error_after_stable_connection(&stable));
    }

    fn outside_maintenance() -> DateTime<Utc> {
        utc("2026-09-21T16:00:00Z")
    }

    #[tokio::test]
    async fn reconnect_connection_guard_blocks_gate_closing_after_loop_check() {
        let _guard = crate::process_guard::flock();
        let temp = tempfile::tempdir().unwrap();
        let ledger = temp.path().join("login.jsonl");
        super::super::login_ledger::set_test_path(ledger.clone());
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}", listener.local_addr().unwrap());
        let clock_calls = Arc::new(AtomicUsize::new(0));
        let clock_counter = Arc::clone(&clock_calls);
        let runtime = ReconnectRuntimeConfig::new(
            Duration::from_secs(1),
            ReconnectPolicy::new(Duration::from_millis(1), Duration::from_millis(2)).unwrap(),
            move || {
                if clock_counter.fetch_add(1, Ordering::SeqCst) == 0 {
                    utc("2026-09-21T16:00:00Z")
                } else {
                    utc("2026-09-19T16:00:00Z")
                }
            },
        );
        let runtime_task = tokio::spawn(async move {
            run_with_reconnect(
                &url,
                login(),
                Vec::new(),
                |_| Ok(()),
                |_| Ok(PayloadOutcome::Handled),
                runtime,
            )
            .await
        });

        assert!(
            tokio::time::timeout(Duration::from_millis(100), listener.accept())
                .await
                .is_err(),
            "the connection guard must reject the socket after the loop-top clock check"
        );
        assert!(clock_calls.load(Ordering::SeqCst) >= 2);
        assert!(
            !std::fs::read_to_string(&ledger)
                .unwrap_or_default()
                .lines()
                .any(|line| line.contains("login_sent")),
            "a blocked connection must not write login_sent"
        );
        runtime_task.abort();
        assert!(tokio::time::timeout(Duration::from_secs(1), runtime_task)
            .await
            .unwrap()
            .is_err());
    }

    #[tokio::test]
    async fn reconnect_connection_guard_allows_always_open_clock() {
        let _guard = crate::process_guard::flock();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}", listener.local_addr().unwrap());
        let runtime = ReconnectRuntimeConfig::new(
            Duration::from_secs(1),
            ReconnectPolicy::new(Duration::from_millis(1), Duration::from_millis(2)).unwrap(),
            || utc("2026-09-21T16:00:00Z"),
        );
        let runtime_task = tokio::spawn(async move {
            run_with_reconnect(
                &url,
                login(),
                Vec::new(),
                |_| Ok(()),
                |_| Ok(PayloadOutcome::Handled),
                runtime,
            )
            .await
        });

        let (stream, _) = tokio::time::timeout(Duration::from_secs(1), listener.accept())
            .await
            .expect("always-open clock should reach the fake listener")
            .unwrap();
        drop(stream);
        runtime_task.abort();
        assert!(tokio::time::timeout(Duration::from_secs(1), runtime_task)
            .await
            .unwrap()
            .is_err());
    }

    #[test]
    fn maintenance_state_matrix_covers_daylight_and_standard_time() {
        for (timestamp, expected) in [
            ("2026-09-14T21:14:59Z", true),
            ("2026-09-14T21:15:00Z", true),
            ("2026-09-14T21:49:59Z", true),
            ("2026-09-14T21:50:00Z", true),
            ("2026-09-18T20:59:59Z", false),
            ("2026-09-18T21:15:00Z", true),
            ("2026-09-19T12:00:00Z", true),
            ("2026-09-20T16:14:59Z", true),
            ("2026-09-20T16:15:00Z", true),
            ("2026-12-14T21:59:59Z", false),
            ("2026-12-14T22:15:00Z", true),
            ("2026-12-14T22:50:00Z", true),
            ("2026-12-18T21:59:59Z", false),
            ("2026-12-18T22:15:00Z", true),
            ("2026-12-20T17:14:59Z", true),
            ("2026-12-20T17:15:00Z", true),
        ] {
            assert_eq!(maintenance_active(utc(timestamp)), expected, "{timestamp}");
        }
    }

    #[test]
    fn cme_equity_calendar_oracle_covers_all_305_rows() {
        let rows = include_str!("transport/cme_equity_boundaries.tsv");
        let mut count = 0;
        for row in rows.lines().skip(2) {
            let fields: Vec<_> = row.split('\t').collect();
            assert_eq!(fields.len(), 4, "{row}");
            assert_eq!(
                cme_equity_open(utc(fields[0])),
                fields[1] == "open",
                "{row}"
            );
            count += 1;
        }
        assert_eq!(count, 305);
    }

    #[test]
    fn cme_equity_design_boundaries_cover_dst_standard_maintenance_and_holidays() {
        for (local, expected) in [
            ("2026-09-20T17:59:00-04:00", false),
            ("2026-09-20T18:00:00-04:00", true),
            ("2026-09-21T16:59:00-04:00", true),
            ("2026-09-21T17:00:00-04:00", false),
            ("2026-09-21T17:59:00-04:00", false),
            ("2026-09-21T18:00:00-04:00", true),
            ("2026-09-25T17:00:00-04:00", false),
            ("2026-09-26T12:00:00-04:00", false),
            ("2026-12-13T17:59:00-05:00", false),
            ("2026-12-13T18:00:00-05:00", true),
            ("2026-12-14T16:59:00-05:00", true),
            ("2026-12-14T17:00:00-05:00", false),
            ("2026-12-25T12:00:00-05:00", false),
            ("2026-11-26T12:59:00-05:00", true),
            ("2026-11-26T13:00:00-05:00", false),
            ("2029-01-02T11:00:00-05:00", false),
        ] {
            let instant = DateTime::parse_from_rfc3339(local)
                .unwrap()
                .with_timezone(&Utc);
            assert_eq!(cme_equity_open(instant), expected, "{local}");
        }
        assert!(maintenance_active(utc("2026-12-14T22:15:00Z")));
        assert!(!maintenance_active(utc("2026-12-14T21:50:00Z")));
    }

    #[test]
    fn maintenance_retry_delay_tracks_next_gate_open() {
        assert_eq!(
            maintenance_retry_delay(utc("2026-09-20T21:59:00Z")),
            Some(Duration::from_secs(60))
        );
        assert_eq!(
            maintenance_retry_delay(utc("2026-09-19T16:00:00Z")),
            Some(Duration::from_secs(900))
        );
        assert_eq!(
            maintenance_retry_delay(utc("2028-12-29T22:00:00Z")),
            Some(Duration::from_secs(900))
        );
        assert_eq!(maintenance_retry_delay(utc("2026-09-21T16:00:00Z")), None);
    }

    #[test]
    fn maintenance_retry_delay_is_exact_for_fractional_and_whole_seconds() {
        assert_eq!(
            maintenance_retry_delay(utc("2026-09-20T21:59:59.500Z")),
            Some(Duration::from_millis(500))
        );
        assert_eq!(
            maintenance_retry_delay(utc("2026-09-20T21:59:59Z")),
            Some(Duration::from_secs(1))
        );
    }

    #[test]
    fn horizon_warning_decision_is_once_across_threads() {
        let emitted = Arc::new(AtomicBool::new(false));
        let results = Arc::new(std::sync::Mutex::new(Vec::new()));
        let mut threads = Vec::new();
        for _ in 0..2 {
            let emitted = Arc::clone(&emitted);
            let results = Arc::clone(&results);
            threads.push(std::thread::spawn(move || {
                results
                    .lock()
                    .unwrap()
                    .push(should_emit_horizon_warning(&emitted));
            }));
        }
        for thread in threads {
            thread.join().unwrap();
        }
        let results = results.lock().unwrap();
        assert_eq!(results.iter().filter(|value| **value).count(), 1);
        assert_eq!(results.iter().filter(|value| !**value).count(), 1);
    }

    #[test]
    fn maintenance_guard_clock_controls_gate() {
        let guard = maintenance_guard_from_clock(|| utc("2026-09-19T16:00:00Z"));
        assert!(guard.is_active());
    }

    #[test]
    fn maintenance_retry_never_requests_provider_io() {
        assert_eq!(
            maintenance_retry_delay(utc("2026-09-19T16:00:00Z")),
            Some(Duration::from_secs(900))
        );
        assert_eq!(maintenance_retry_delay(utc("2026-09-21T16:00:00Z")), None);
    }

    #[test]
    fn maintenance_suppression_is_explicitly_retryable() {
        let error = ensure_provider_io_allowed(&|| true).unwrap_err();

        assert!(error.downcast_ref::<MaintenanceSuppressed>().is_some());
        assert!(is_retryable_connection_error(&error));
        assert!(!is_fatal_session_error(&error));
    }

    #[test]
    fn only_provider_verified_payload_clears_maintenance_recovery_episode() {
        let mut recovery = MaintenanceRecoveryBudget::default();
        let mut stable = false;
        recovery.observe_maintenance();

        observe_payload_outcome(PayloadOutcome::Handled, &mut stable, &mut recovery);
        assert!(!stable);
        assert!(!recovery.transport_failure_exhausted());
        assert!(!recovery.transport_failure_exhausted());
        assert!(recovery.transport_failure_exhausted());

        recovery.observe_maintenance();
        observe_payload_outcome(PayloadOutcome::RuntimeVerified, &mut stable, &mut recovery);
        assert!(stable);
        assert!(!recovery.transport_failure_exhausted());
        assert!(!recovery.verification_required);
    }

    #[test]
    fn post_maintenance_recovery_budget_quiesces_after_three_failures() {
        let mut budget = MaintenanceRecoveryBudget::default();

        assert!(!budget.transport_failure_exhausted());
        budget.observe_maintenance();
        assert!(!budget.transport_failure_exhausted());
        assert!(!budget.transport_failure_exhausted());
        assert!(budget.transport_failure_exhausted());
    }

    #[test]
    fn cold_start_transport_failures_do_not_consume_post_maintenance_budget() {
        let mut budget = MaintenanceRecoveryBudget::default();

        for _ in 0..10 {
            assert!(!budget.transport_failure_exhausted());
        }
        assert!(!budget.verification_required);
        assert_eq!(budget.failed_attempts, 0);
    }

    #[tokio::test]
    async fn runtime_tries_once_more_after_the_delay_then_quiesces() {
        let _guard = crate::process_guard::flock();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}", listener.local_addr().unwrap());
        drop(listener);
        let checks = Arc::new(AtomicUsize::new(0));
        let runtime_checks = Arc::clone(&checks);
        let attempts = Arc::new(AtomicUsize::new(0));
        let runtime_attempts = Arc::clone(&attempts);
        let policy =
            ReconnectPolicy::new(Duration::from_millis(1), Duration::from_millis(1)).unwrap();

        let runtime = tokio::spawn(async move {
            run_with_reconnect(
                &url,
                login(),
                vec![],
                move |_| {
                    runtime_attempts.fetch_add(1, Ordering::SeqCst);
                    Ok(())
                },
                |_| Ok(PayloadOutcome::Handled),
                ReconnectRuntimeConfig::new(Duration::from_millis(50), policy, move || {
                    if runtime_checks.fetch_add(1, Ordering::SeqCst) == 0 {
                        utc("2026-09-20T16:00:00Z")
                    } else {
                        outside_maintenance()
                    }
                })
                .with_maintenance_poll_delay(Duration::from_millis(200)),
            )
            .await
        });

        timeout(Duration::from_secs(2), async {
            while attempts.load(Ordering::SeqCst) < 3 {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .unwrap();
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(attempts.load(Ordering::SeqCst), 3);
        timeout(Duration::from_secs(2), async {
            while attempts.load(Ordering::SeqCst) < 4 {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .unwrap();
        tokio::time::sleep(Duration::from_millis(500)).await;
        assert_eq!(attempts.load(Ordering::SeqCst), 4);
        assert!(!runtime.is_finished());
        runtime.abort();
    }

    #[tokio::test]
    async fn fourth_failure_waits_for_next_session_then_reconnects() {
        let _guard = crate::process_guard::flock();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let url = format!("ws://{address}");
        drop(listener);
        let closed = Arc::new(AtomicBool::new(true));
        let runtime_closed = Arc::clone(&closed);
        let attempts = Arc::new(AtomicUsize::new(0));
        let runtime_attempts = Arc::clone(&attempts);
        let policy =
            ReconnectPolicy::new(Duration::from_millis(1), Duration::from_millis(1)).unwrap();
        let runtime = tokio::spawn(async move {
            run_with_reconnect(
                &url,
                login(),
                vec![],
                move |_| {
                    runtime_attempts.fetch_add(1, Ordering::SeqCst);
                    Ok(())
                },
                |_| Ok(PayloadOutcome::Handled),
                ReconnectRuntimeConfig::new(Duration::from_secs(1), policy, move || {
                    if runtime_closed.load(Ordering::SeqCst) {
                        utc("2026-09-20T16:00:00Z")
                    } else {
                        outside_maintenance()
                    }
                })
                .with_maintenance_poll_delay(Duration::from_millis(100)),
            )
            .await
        });
        let attempts_reach = |count: usize| {
            let attempts = Arc::clone(&attempts);
            async move {
                timeout(Duration::from_secs(5), async {
                    while attempts.load(Ordering::SeqCst) < count {
                        tokio::time::sleep(Duration::from_millis(1)).await;
                    }
                })
                .await
                .unwrap();
                tokio::time::sleep(Duration::from_millis(400)).await;
                assert_eq!(attempts.load(Ordering::SeqCst), count);
            }
        };

        tokio::time::sleep(Duration::from_millis(300)).await;
        assert_eq!(attempts.load(Ordering::SeqCst), 0);
        for total in [4, 8] {
            closed.store(false, Ordering::SeqCst);
            attempts_reach(total).await;
            closed.store(true, Ordering::SeqCst);
            tokio::time::sleep(Duration::from_millis(300)).await;
            assert_eq!(attempts.load(Ordering::SeqCst), total);
        }
        let listener = TcpListener::bind(address).await.unwrap();
        closed.store(false, Ordering::SeqCst);
        let _socket = timeout(Duration::from_secs(5), serve_handshake(&listener, 30.0))
            .await
            .expect("no connection in the next session");
        runtime.abort();
    }

    #[tokio::test]
    async fn cold_start_keeps_retrying_after_three_real_connect_failures() {
        let _guard = crate::process_guard::flock();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}", listener.local_addr().unwrap());
        drop(listener);
        let attempts = Arc::new(AtomicUsize::new(0));
        let runtime_attempts = Arc::clone(&attempts);
        let policy =
            ReconnectPolicy::new(Duration::from_millis(1), Duration::from_millis(1)).unwrap();

        let runtime = tokio::spawn(async move {
            run_with_reconnect(
                &url,
                login(),
                vec![],
                move |_| {
                    runtime_attempts.fetch_add(1, Ordering::SeqCst);
                    Ok(())
                },
                |_| Ok(PayloadOutcome::Handled),
                ReconnectRuntimeConfig::new(Duration::from_millis(50), policy, outside_maintenance),
            )
            .await
        });

        timeout(Duration::from_secs(1), async {
            while attempts.load(Ordering::SeqCst) < 4 {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .unwrap();
        assert!(!runtime.is_finished());
        runtime.abort();
    }

    #[tokio::test]
    async fn maintenance_after_handshake_runs_retry_preparation_before_quiescing() {
        let _guard = crate::process_guard::flock();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}", listener.local_addr().unwrap());
        let maintenance = Arc::new(AtomicBool::new(false));
        let server_maintenance = Arc::clone(&maintenance);
        let server = tokio::spawn(async move {
            let _socket = serve_handshake(&listener, 30.0).await;
            server_maintenance.store(true, Ordering::Release);
            tokio::time::sleep(Duration::from_secs(1)).await;
        });
        let clock_maintenance = Arc::clone(&maintenance);
        let preparations = Arc::new(Mutex::new(Vec::new()));
        let observed_preparations = Arc::clone(&preparations);
        let policy =
            ReconnectPolicy::new(Duration::from_millis(1), Duration::from_millis(1)).unwrap();
        let runtime = tokio::spawn(async move {
            run_with_reconnect(
                &url,
                login(),
                vec![],
                move |preparation| {
                    observed_preparations.lock().unwrap().push(preparation);
                    Ok(())
                },
                |_| Ok(PayloadOutcome::Handled),
                ReconnectRuntimeConfig::new(Duration::from_secs(1), policy, move || {
                    if clock_maintenance.load(Ordering::Acquire) {
                        utc("2026-09-20T16:00:00Z")
                    } else {
                        outside_maintenance()
                    }
                })
                .with_maintenance_poll_delay(Duration::from_secs(60)),
            )
            .await
        });

        timeout(Duration::from_secs(2), async {
            while preparations.lock().unwrap().is_empty() {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .unwrap();
        assert_eq!(
            *preparations.lock().unwrap(),
            [ConnectionPreparation::Retry]
        );
        assert!(!runtime.is_finished());
        runtime.abort();
        server.abort();
    }

    #[test]
    fn stable_connection_clears_post_maintenance_recovery_budget() {
        let mut budget = MaintenanceRecoveryBudget::default();

        budget.observe_maintenance();
        assert!(!budget.transport_failure_exhausted());
        budget.connection_stable();
        assert!(!budget.transport_failure_exhausted());
        assert!(!budget.verification_required);
        assert_eq!(budget.failed_attempts, 0);
    }

    #[test]
    fn websocket_message_classification_matrix() {
        assert_eq!(
            classify_message(Message::Binary(vec![1].into())).unwrap(),
            IncomingMessage::Payload(vec![1])
        );
        assert_eq!(
            classify_message(Message::Ping(vec![2].into())).unwrap(),
            IncomingMessage::ReplyPong(vec![2])
        );
        assert_eq!(
            classify_message(Message::Pong(vec![3].into())).unwrap(),
            IncomingMessage::Ignore
        );
        assert_eq!(
            classify_message(Message::Close(None)).unwrap(),
            IncomingMessage::Closed
        );
        assert!(classify_message(Message::Text("invalid".into())).is_err());
    }

    #[tokio::test]
    async fn websocket_write_timeout_is_bounded() {
        let write = std::future::pending::<std::io::Result<()>>();

        let error = await_write(write, Duration::from_millis(1), "test write")
            .await
            .unwrap_err();

        assert!(error.to_string().contains("test write timed out"));
    }

    #[tokio::test]
    async fn schedules_heartbeats_and_returns_non_control_payloads() {
        let _guard = crate::process_guard::flock();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}", listener.local_addr().unwrap());

        let server = tokio::spawn(async move {
            let mut socket = serve_handshake(&listener, 0.05).await;
            socket.send(Message::Pong(Vec::new().into())).await.unwrap();
            socket
                .send(Message::Binary(
                    codec::encode(&protocol::ResponseHeartbeat {
                        template_id: 19,
                        ..Default::default()
                    })
                    .unwrap()
                    .into(),
                ))
                .await
                .unwrap();
            tokio::time::sleep(Duration::from_millis(45)).await;
            socket.send(Message::Ping(vec![1].into())).await.unwrap();
            assert!(matches!(
                socket.next().await.unwrap().unwrap(),
                Message::Pong(_)
            ));
            assert_template(socket.next().await.unwrap().unwrap(), 18);
            socket
                .send(Message::Binary(
                    codec::encode(&protocol::ResponseHeartbeat {
                        template_id: 19,
                        ..Default::default()
                    })
                    .unwrap()
                    .into(),
                ))
                .await
                .unwrap();
            socket
                .send(Message::Binary(
                    codec::encode(&protocol::RequestLogout {
                        template_id: 12,
                        ..Default::default()
                    })
                    .unwrap()
                    .into(),
                ))
                .await
                .unwrap();
        });

        let mut connection = connect(&url, login(), Duration::from_secs(1))
            .await
            .unwrap();

        assert_eq!(connection.state(), SessionState::Active);
        assert_eq!(
            connection.next_event().await.unwrap(),
            ConnectionEvent::HeartbeatConfirmed
        );
        assert_eq!(
            connection.next_event().await.unwrap(),
            ConnectionEvent::HeartbeatConfirmed
        );
        let ConnectionEvent::Payload(payload) = connection.next_event().await.unwrap() else {
            panic!("expected Rithmic payload event");
        };
        assert_eq!(codec::template_id(&payload).unwrap(), 12);
        server.await.unwrap();
    }

    #[tokio::test]
    async fn unsolicited_heartbeat_does_not_confirm_or_refresh_deadline() {
        let _guard = crate::process_guard::flock();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            let mut socket = serve_handshake(&listener, 30.0).await;
            send_heartbeat_response(&mut socket).await;
            socket
                .send(Message::Binary(
                    codec::encode(&protocol::ResponseHeartbeat {
                        template_id: 19,
                        ..Default::default()
                    })
                    .unwrap()
                    .into(),
                ))
                .await
                .unwrap();
        });

        let mut connection = connect(&url, login(), Duration::from_secs(1))
            .await
            .unwrap();
        assert_eq!(
            connection.next_event().await.unwrap(),
            ConnectionEvent::HeartbeatConfirmed
        );
        assert!(connection.next_event().await.is_err());
        server.await.unwrap();
    }

    #[tokio::test]
    async fn established_connection_suppresses_all_provider_io_when_maintenance_starts() {
        let _guard = crate::process_guard::flock();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            let _socket = serve_handshake(&listener, 30.0).await;
            tokio::time::sleep(Duration::from_secs(1)).await;
        });
        let maintenance = Arc::new(AtomicBool::new(false));
        let guard_state = Arc::clone(&maintenance);
        let guard = test_maintenance_guard_from_bool(move || guard_state.load(Ordering::Acquire));
        let mut connection =
            connect_with_maintenance_guard(&url, login(), Duration::from_secs(1), guard)
                .await
                .unwrap();

        maintenance.store(true, Ordering::Release);
        let payload = codec::encode(&protocol::RequestMarketDataUpdate {
            template_id: 100,
            ..Default::default()
        })
        .unwrap();

        assert!(connection.send_payload(payload).await.is_err());
        assert!(connection.next_event().await.is_err());
        server.abort();
    }

    async fn connected_cme_closed_session_leaves_without_reconnect(
        next_time: &'static str,
        expect_disconnect: bool,
        test_name: &'static str,
    ) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}", listener.local_addr().unwrap());
        let (connected_tx, connected_rx) = tokio::sync::oneshot::channel();
        let (wake_tx, wake_rx) = tokio::sync::oneshot::channel();
        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut discovery = accept_async(stream).await.unwrap();
            assert_template(discovery.next().await.unwrap().unwrap(), 16);
            discovery
                .send(Message::Pong(Vec::new().into()))
                .await
                .unwrap();
            discovery.send(Message::Ping(vec![1].into())).await.unwrap();
            discovery
                .send(Message::Binary(
                    codec::encode(&protocol::ResponseRithmicSystemInfo {
                        template_id: 17,
                        rp_code: vec!["0".to_string()],
                        system_name: vec!["test-system".to_string()],
                        ..Default::default()
                    })
                    .unwrap()
                    .into(),
                ))
                .await
                .unwrap();
            assert!(matches!(
                discovery.next().await.unwrap().unwrap(),
                Message::Pong(_)
            ));
            let (stream, _) = listener.accept().await.unwrap();
            let mut socket = accept_async(stream).await.unwrap();
            assert_template(socket.next().await.unwrap().unwrap(), 10);
            socket
                .send(Message::Binary(
                    codec::encode(&protocol::ResponseLogin {
                        template_id: 11,
                        rp_code: vec!["0".to_string()],
                        heartbeat_interval: Some(30.0),
                        ..Default::default()
                    })
                    .unwrap()
                    .into(),
                ))
                .await
                .unwrap();
            assert_template(socket.next().await.unwrap().unwrap(), 18);
            send_heartbeat_response(&mut socket).await;
            assert_template(socket.next().await.unwrap().unwrap(), 100);
            let _ = connected_tx.send(());
            let _ = wake_rx.await;
            send_test_payload(&mut socket, 12).await;
            if expect_disconnect {
                let closed = timeout(Duration::from_secs(2), async {
                    let request_message = tokio::select! {
                        accepted = listener.accept() => {
                            let (stream, _) = accepted.unwrap();
                            panic!("{test_name}: unexpected reconnect: {stream:?}");
                        }
                        event = socket.next() => event,
                    };
                    let Message::Binary(payload) = request_message.unwrap().unwrap() else {
                        panic!("{test_name}: expected RequestLogout")
                    };
                    let request: protocol::RequestLogout = codec::decode(&payload).unwrap();
                    assert_eq!(request.template_id, 12);
                    socket
                        .send(Message::Binary(
                            codec::encode(&protocol::ResponseLogout {
                                template_id: 13,
                                rp_code: vec!["0".to_string()],
                                ..Default::default()
                            })
                            .unwrap()
                            .into(),
                        ))
                        .await
                        .unwrap();
                    let close_message = tokio::select! {
                        accepted = listener.accept() => {
                            let (stream, _) = accepted.unwrap();
                            panic!("{test_name}: unexpected reconnect: {stream:?}");
                        }
                        event = socket.next() => event,
                    };
                    match close_message.unwrap().unwrap() {
                        Message::Close(Some(frame)) => assert_eq!(u16::from(frame.code), 1000),
                        other => panic!("{test_name}: expected Close 1000, got {other:?}"),
                    }
                })
                .await
                .is_ok();
                if !closed {
                    return false;
                }
                assert!(
                    timeout(Duration::from_millis(20), listener.accept())
                        .await
                        .is_err(),
                    "{test_name}: listener accepted a reconnect during two poll delays"
                );
                return true;
            }
            let closed = timeout(Duration::from_secs(2), async {
                loop {
                    tokio::select! {
                        accepted = listener.accept() => {
                            let (stream, _) = accepted.unwrap();
                            panic!("{test_name}: unexpected reconnect: {stream:?}");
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
            if closed {
                assert!(
                    timeout(Duration::from_millis(20), listener.accept())
                        .await
                        .is_err(),
                    "{test_name}: listener accepted a reconnect during two poll delays"
                );
            }
            closed
        });
        let clock = Arc::new(std::sync::Mutex::new(utc("2026-09-21T20:00:00Z")));
        let runtime_clock = Arc::clone(&clock);
        let policy =
            ReconnectPolicy::new(Duration::from_millis(1), Duration::from_millis(2)).unwrap();
        let startup_payload = codec::encode(&protocol::RequestMarketDataUpdate {
            template_id: 100,
            ..Default::default()
        })
        .unwrap();
        let runtime = tokio::spawn(async move {
            run_with_reconnect(
                &url,
                login(),
                vec![startup_payload],
                |_| Ok(()),
                |_| Ok(PayloadOutcome::Handled),
                ReconnectRuntimeConfig::new(Duration::from_secs(1), policy, move || {
                    *runtime_clock.lock().unwrap()
                })
                .with_maintenance_poll_delay(Duration::from_millis(10)),
            )
            .await
        });

        timeout(Duration::from_secs(2), connected_rx)
            .await
            .unwrap()
            .unwrap();
        tokio::time::sleep(Duration::from_millis(20)).await;
        *clock.lock().unwrap() = utc(next_time);
        let _ = wake_tx.send(());
        if expect_disconnect {
            assert!(
                timeout(Duration::from_secs(3), server)
                    .await
                    .unwrap()
                    .unwrap(),
                "{test_name}: server did not observe socket closure or a reconnect"
            );
            assert!(
                !runtime.is_finished(),
                "maintenance quiescence should keep the supervisor alive"
            );
        } else {
            tokio::time::sleep(Duration::from_millis(100)).await;
            assert!(
                !runtime.is_finished(),
                "{test_name}: open CME instant must keep session alive"
            );
            assert!(
                !server.is_finished(),
                "{test_name}: server observed an unexpected disconnect"
            );
            runtime.abort();
            server.abort();
        }
        runtime.abort();
    }

    #[tokio::test]
    async fn connected_session_leaves_at_cme_closed_instant_outside_rithmic_maintenance() {
        let _guard = crate::process_guard::flock();
        connected_cme_closed_session_leaves_without_reconnect(
            "2026-09-21T21:05:00Z",
            true,
            "CME closed",
        )
        .await;
    }

    #[tokio::test]
    async fn connected_session_stays_at_cme_open_instant_outside_rithmic_maintenance() {
        let _guard = crate::process_guard::flock();
        connected_cme_closed_session_leaves_without_reconnect(
            "2026-09-21T20:59:00Z",
            false,
            "CME open",
        )
        .await;
    }

    #[tokio::test]
    async fn missing_heartbeat_response_times_out() {
        let _guard = crate::process_guard::flock();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            let _socket = serve_handshake(&listener, 30.0).await;
            tokio::time::sleep(Duration::from_secs(1)).await;
        });

        let mut connection = connect(&url, login(), Duration::from_millis(20))
            .await
            .unwrap();
        assert!(connection.next_event().await.is_err());
        server.abort();
    }

    #[test]
    fn reconnect_policy_rejects_invalid_backoff() {
        assert!(ReconnectPolicy::new(Duration::ZERO, Duration::from_secs(1)).is_err());
        assert!(ReconnectPolicy::new(Duration::from_secs(2), Duration::from_secs(1)).is_err());
        assert_eq!(
            next_backoff(Duration::from_secs(1), Duration::from_secs(10)),
            Duration::from_secs(2)
        );
        assert_eq!(
            next_backoff(Duration::from_secs(8), Duration::from_secs(10)),
            Duration::from_secs(10)
        );
        assert!(!heartbeat_establishes_stability(1));
        assert!(heartbeat_establishes_stability(2));
    }

    #[test]
    fn deadline_range_matrix_fails_closed() {
        assert!(deadline_after(Duration::ZERO).is_ok());
        assert!(deadline_after(Duration::from_secs(30)).is_ok());
        assert!(deadline_after(Duration::MAX).is_err());
    }

    #[test]
    fn reconnect_backoff_state_matrix() {
        let policy = ReconnectPolicy::new(Duration::from_secs(1), Duration::from_secs(8)).unwrap();
        let mut backoffs = ReconnectBackoffs::new(policy);

        assert_eq!(
            backoffs.next_delay(RetryCause::Transport),
            Duration::from_secs(1)
        );
        assert_eq!(
            backoffs.next_delay(RetryCause::Transport),
            Duration::from_secs(2)
        );
        backoffs.connection_stable();
        assert_eq!(
            backoffs.next_delay(RetryCause::Transport),
            Duration::from_secs(1)
        );
    }

    #[test]
    fn connection_error_classification_matrix() {
        let mut session = RithmicSession::new(login());
        session.begin_system_info().unwrap();
        let fatal_response = codec::encode(&protocol::ResponseRithmicSystemInfo {
            template_id: 17,
            rp_code: vec!["9".to_string()],
            system_name: vec!["test-system".to_string()],
            ..Default::default()
        })
        .unwrap();
        let fatal = session.accept_system_info(&fatal_response).unwrap_err();

        assert!(classify_connection_error(fatal, "fatal", "retry").is_err());
        assert_eq!(
            classify_connection_error(
                mark_retryable_transport(anyhow::anyhow!("network")),
                "fatal",
                "retry"
            )
            .unwrap(),
            RetryCause::Transport
        );
        assert!(classify_connection_error(
            anyhow::anyhow!("unknown protocol failure"),
            "fatal",
            "retry"
        )
        .is_err());
    }

    #[tokio::test]
    async fn reconnects_after_transport_failure_and_forwards_payload() {
        let _guard = crate::process_guard::flock();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            let mut socket = serve_handshake(&listener, 30.0).await;
            send_heartbeat_response(&mut socket).await;
            assert_template(socket.next().await.unwrap().unwrap(), 100);
            send_test_payload(&mut socket, 12).await;
            drop(socket);

            let mut socket = serve_handshake(&listener, 30.0).await;
            send_heartbeat_response(&mut socket).await;
            assert_template(socket.next().await.unwrap().unwrap(), 100);
            send_test_payload(&mut socket, 13).await;
        });
        let policy =
            ReconnectPolicy::new(Duration::from_millis(1), Duration::from_millis(10)).unwrap();
        let payloads = Arc::new(Mutex::new(Vec::new()));
        let handler_payloads = Arc::clone(&payloads);
        let preparations = Arc::new(Mutex::new(0_u32));
        let startup_preparations = Arc::clone(&preparations);
        let retries = Arc::new(Mutex::new(0_u32));
        let retry_preparations = Arc::clone(&retries);
        let startup_payload = codec::encode(&protocol::RequestMarketDataUpdate {
            template_id: 100,
            ..Default::default()
        })
        .unwrap();
        let supervisor = tokio::spawn(async move {
            run_with_reconnect(
                &url,
                login_for(Plant::Order),
                vec![startup_payload],
                move |preparation| {
                    match preparation {
                        ConnectionPreparation::Startup => {
                            *startup_preparations.lock().unwrap() += 1
                        }
                        ConnectionPreparation::Retry => *retry_preparations.lock().unwrap() += 1,
                    }
                    Ok(())
                },
                move |payload| {
                    handler_payloads.lock().unwrap().push(payload);
                    Ok(PayloadOutcome::Handled)
                },
                ReconnectRuntimeConfig::new(Duration::from_secs(1), policy, outside_maintenance),
            )
            .await
        });

        timeout(Duration::from_secs(2), async {
            while payloads.lock().unwrap().len() < 2 {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .unwrap();
        let templates: Vec<_> = payloads
            .lock()
            .unwrap()
            .iter()
            .map(|payload| codec::template_id(payload).unwrap())
            .collect();
        assert_eq!(templates, [12, 13]);
        assert_eq!(*preparations.lock().unwrap(), 2);
        assert!(*retries.lock().unwrap() >= 1);

        supervisor.abort();
        server.await.unwrap();
    }

    #[tokio::test]
    async fn ticker_reconnect_after_transport_failure_is_refused_within_residual() {
        let _guard = crate::process_guard::flock();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            let mut socket = serve_handshake(&listener, 30.0).await;
            send_heartbeat_response(&mut socket).await;
            assert_template(socket.next().await.unwrap().unwrap(), 100);
            send_test_payload(&mut socket, 12).await;
            drop(socket);
            assert!(
                timeout(Duration::from_millis(300), listener.accept())
                    .await
                    .is_err(),
                "ticker residual must refuse a second connection"
            );
        });
        let policy =
            ReconnectPolicy::new(Duration::from_millis(1), Duration::from_millis(10)).unwrap();
        let payloads = Arc::new(Mutex::new(Vec::new()));
        let handler_payloads = Arc::clone(&payloads);
        let startup_payload = codec::encode(&protocol::RequestMarketDataUpdate {
            template_id: 100,
            ..Default::default()
        })
        .unwrap();
        let supervisor = tokio::spawn(async move {
            run_with_reconnect(
                &url,
                login(),
                vec![startup_payload],
                |_| Ok(()),
                move |payload| {
                    handler_payloads.lock().unwrap().push(payload);
                    Ok(PayloadOutcome::Handled)
                },
                ReconnectRuntimeConfig::new(Duration::from_secs(1), policy, outside_maintenance),
            )
            .await
        });

        timeout(Duration::from_secs(2), async {
            while payloads.lock().unwrap().is_empty() {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .unwrap();
        server.await.unwrap();
        supervisor.abort();

        let templates: Vec<_> = payloads
            .lock()
            .unwrap()
            .iter()
            .map(|payload| codec::template_id(payload).unwrap())
            .collect();
        assert_eq!(templates, [12]);
    }

    #[tokio::test]
    async fn burst_payloads_are_handled_inline_without_backpressure() {
        let _guard = crate::process_guard::flock();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            let mut socket = serve_handshake(&listener, 30.0).await;
            send_heartbeat_response(&mut socket).await;
            assert_template(socket.next().await.unwrap().unwrap(), 100);
            send_test_payload(&mut socket, 12).await;
            send_test_payload(&mut socket, 13).await;
            send_test_payload(&mut socket, 14).await;
            tokio::time::sleep(Duration::from_millis(100)).await;
        });
        let policy =
            ReconnectPolicy::new(Duration::from_millis(1), Duration::from_millis(10)).unwrap();
        let payloads = Arc::new(Mutex::new(Vec::new()));
        let handler_payloads = Arc::clone(&payloads);
        let startup_payload = codec::encode(&protocol::RequestMarketDataUpdate {
            template_id: 100,
            ..Default::default()
        })
        .unwrap();
        let supervisor = tokio::spawn(async move {
            run_with_reconnect(
                &url,
                login(),
                vec![startup_payload],
                |_| Ok(()),
                move |payload| {
                    handler_payloads.lock().unwrap().push(payload);
                    Ok(PayloadOutcome::Handled)
                },
                ReconnectRuntimeConfig::new(Duration::from_secs(1), policy, outside_maintenance),
            )
            .await
        });

        timeout(Duration::from_secs(1), async {
            while payloads.lock().unwrap().len() < 3 {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .unwrap();
        let templates: Vec<_> = payloads
            .lock()
            .unwrap()
            .iter()
            .map(|payload| codec::template_id(payload).unwrap())
            .collect();
        assert_eq!(templates, [12, 13, 14]);

        supervisor.abort();
        server.await.unwrap();
    }

    #[tokio::test]
    async fn handler_failure_is_terminal_and_stops_following_payload() {
        let _guard = crate::process_guard::flock();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            let mut socket = serve_handshake(&listener, 30.0).await;
            send_heartbeat_response(&mut socket).await;
            socket
                .send(Message::Binary(
                    codec::encode(&protocol::Reject {
                        template_id: 75,
                        user_msg: vec!["subscription".to_string()],
                        rp_code: vec!["permission-denied".to_string()],
                    })
                    .unwrap()
                    .into(),
                ))
                .await
                .unwrap();
            send_test_payload(&mut socket, 12).await;
            tokio::time::sleep(Duration::from_millis(50)).await;
        });
        let policy =
            ReconnectPolicy::new(Duration::from_millis(1), Duration::from_millis(10)).unwrap();
        let templates = Arc::new(Mutex::new(Vec::new()));
        let handler_templates = Arc::clone(&templates);
        let supervisor = tokio::spawn(async move {
            run_with_reconnect(
                &url,
                login(),
                vec![],
                |_| Ok(()),
                move |payload| {
                    let template_id = codec::template_id(&payload)?;
                    handler_templates.lock().unwrap().push(template_id);
                    if template_id == 75 {
                        return Err(
                            PayloadFailure::new(PayloadFailureKind::SubscriptionRejected).into(),
                        );
                    }
                    Ok(PayloadOutcome::Handled)
                },
                ReconnectRuntimeConfig::new(Duration::from_secs(1), policy, outside_maintenance),
            )
            .await
        });

        let error = timeout(Duration::from_secs(1), supervisor)
            .await
            .unwrap()
            .unwrap()
            .unwrap_err();
        assert_eq!(
            error
                .downcast_ref::<PayloadFailure>()
                .unwrap()
                .template_id(),
            Some(75)
        );
        assert_eq!(*templates.lock().unwrap(), [75]);
        server.await.unwrap();
    }

    #[test]
    fn payload_handler_failure_adds_safe_envelope_without_provider_text() {
        let payload = codec::encode(&protocol::Reject {
            template_id: 75,
            user_msg: vec!["do-not-log-this".to_string()],
            rp_code: vec!["also-sensitive".to_string()],
        })
        .unwrap();
        let mut handler = |_| Err(PayloadFailure::new(PayloadFailureKind::MarketDecode).into());

        let error = handle_payload_with_diagnostics(payload, &mut handler).unwrap_err();
        let failure = error.downcast_ref::<PayloadFailure>().unwrap();
        assert_eq!(failure.template_id(), Some(75));
        assert!(failure.payload_len().unwrap() > 0);
        assert_eq!(failure.stage(), "market_decode");
        assert_eq!(failure.state_effect(), "none");
        let formatted = failure.to_string();
        assert!(!formatted.contains("do-not-log-this"));
        assert!(!formatted.contains("also-sensitive"));
    }

    pub(crate) fn fresh_test_registry() -> (PathBuf, String) {
        static ROOT: OnceLock<tempfile::TempDir> = OnceLock::new();
        static NEXT: AtomicU64 = AtomicU64::new(0);
        // shortcut: the per-process root is never removed (a few KB per test run); upgrade if test temp files become a problem.
        let root = ROOT.get_or_init(|| tempfile::tempdir().unwrap());
        let id = NEXT.fetch_add(1, Ordering::Relaxed);
        (
            root.path().join(id.to_string()).join("rithmic-sessions"),
            format!("raw-test-{id}"),
        )
    }

    pub(super) fn login() -> LoginParameters {
        login_for(Plant::Ticker)
    }

    pub(super) fn login_for(plant: Plant) -> LoginParameters {
        let (registry, profile) = fresh_test_registry();
        LoginParameters::new(
            "test-user".to_string(),
            "test-password".to_string(),
            "test-system".to_string(),
            "FluxTrade".to_string(),
            "0.1.0".to_string(),
            plant,
        )
        .unwrap()
        .with_session_registry(registry, profile)
    }

    pub(super) fn unregistered_login() -> LoginParameters {
        LoginParameters::new(
            "test-user".into(),
            "test-password".into(),
            "test-system".into(),
            "FluxTrade".into(),
            "0.1.0".into(),
            super::super::session::Plant::Ticker,
        )
        .unwrap()
    }

    #[test]
    fn connect_diagnostic_phase_and_kind_matrix_is_static() {
        let phases = [
            (ConnectPhase::DiscoveryWebsocket, "discovery_websocket"),
            (ConnectPhase::DiscoveryExchange, "discovery_exchange"),
            (ConnectPhase::LoginWebsocket, "login_websocket"),
            (ConnectPhase::LoginExchange, "login_exchange"),
            (ConnectPhase::InitialHeartbeat, "initial_heartbeat"),
        ];
        for (phase, expected) in phases {
            let error = mark_connect_phase(
                mark_retryable_transport(anyhow::anyhow!(
                    "password=secret account=account-sentinel"
                )),
                phase,
            );
            assert_eq!(connect_phase(&error), expected);
            assert_eq!(connect_failure_kind(&error), "transport");
            assert!(is_retryable_connection_error(&error));
            assert!(!connect_phase(&error).contains("secret"));
            assert!(!connect_failure_kind(&error).contains("account-sentinel"));
        }

        let mut session = RithmicSession::new(login());
        session.begin_system_info().unwrap();
        let response = codec::encode(&protocol::ResponseRithmicSystemInfo {
            template_id: 17,
            rp_code: vec!["0".to_string()],
            system_name: vec!["different-system".to_string()],
            ..Default::default()
        })
        .unwrap();
        let fatal = session.accept_system_info(&response).unwrap_err();
        assert!(is_fatal_session_error(&fatal));
        assert!(!fatal.chain().any(is_handshake_rejection));
        let fatal = mark_connect_phase(fatal, ConnectPhase::LoginExchange);
        assert_eq!(connect_failure_kind(&fatal), "session_fatal");

        let mut session = RithmicSession::new(login());
        session.begin_system_info().unwrap();
        let reject = codec::encode(&protocol::Reject {
            template_id: 75,
            user_msg: vec!["password-secret-sentinel".to_string()],
            rp_code: vec!["provider-code-sentinel".to_string()],
        })
        .unwrap();
        let handshake = session.reject_terminal(&reject).unwrap_err();
        assert!(is_fatal_session_error(&handshake));
        assert!(is_handshake_rejection(
            handshake
                .chain()
                .find(|source| is_handshake_rejection(*source))
                .unwrap()
        ));
        let handshake = mark_connect_phase(handshake, ConnectPhase::DiscoveryExchange);
        assert_eq!(connect_failure_kind(&handshake), "handshake_rejected");
        assert_eq!(
            super::super::ledger_runtime::connect_diagnostics(
                super::super::ledger_runtime::LedgerSnapshotFailure::ORDER_CONNECT,
                &handshake,
            ),
            ("discovery_exchange", "handshake_rejected")
        );
        assert_eq!(
            super::super::ledger_runtime::connect_diagnostics(
                super::super::ledger_runtime::LedgerSnapshotFailure::PNL_CONNECT,
                &handshake,
            ),
            ("discovery_exchange", "handshake_rejected")
        );
        assert_eq!(
            super::super::ledger_runtime::connect_diagnostics(
                super::super::ledger_runtime::LedgerSnapshotFailure::ORDER_HEARTBEAT,
                &handshake,
            ),
            ("unclassified", "unclassified")
        );
        let maintenance =
            mark_connect_phase(MaintenanceSuppressed.into(), ConnectPhase::InitialHeartbeat);
        assert_eq!(connect_failure_kind(&maintenance), "maintenance");
        assert!(is_retryable_connection_error(&maintenance));

        let unknown = mark_connect_phase(
            anyhow::anyhow!("provider text password=secret-sentinel"),
            ConnectPhase::InitialHeartbeat,
        );
        assert_eq!(connect_phase(&unknown), "initial_heartbeat");
        assert_eq!(connect_failure_kind(&unknown), "unclassified");
        assert_eq!(
            connect_phase(&anyhow::anyhow!("missing phase")),
            "unclassified"
        );
        let missing_phase_transport = mark_retryable_transport(anyhow::anyhow!("safe network"));
        assert_eq!(connect_phase(&missing_phase_transport), "unclassified");
        assert_eq!(connect_failure_kind(&missing_phase_transport), "transport");
    }

    #[tokio::test]
    async fn scripted_connect_rejection_keeps_phase_and_does_not_start_login() {
        let _guard = crate::process_guard::flock();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}", listener.local_addr().unwrap());
        let (inspect_tx, inspect_rx) = oneshot::channel();
        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut socket = accept_async(stream).await.unwrap();
            assert_template(socket.next().await.unwrap().unwrap(), 16);
            socket
                .send(Message::Binary(
                    codec::encode(&protocol::Reject {
                        template_id: 75,
                        user_msg: vec!["provider-secret-sentinel".to_string()],
                        rp_code: vec!["unknown-provider-code".to_string()],
                    })
                    .unwrap()
                    .into(),
                ))
                .await
                .unwrap();
            inspect_rx.await.unwrap();
            let second_connection = timeout(Duration::from_millis(25), listener.accept()).await;
            assert!(
                second_connection.is_err(),
                "connect rejection must not open another websocket"
            );
            if let Ok(Some(Ok(message))) = timeout(Duration::from_millis(25), socket.next()).await {
                assert!(
                    !matches!(message, Message::Binary(_)),
                    "connect rejection must not send another binary request"
                );
            }
        });

        let error = match connect(&url, login(), Duration::from_secs(1)).await {
            Ok(_) => panic!("scripted handshake rejection must fail connection"),
            Err(error) => error,
        };
        assert_eq!(connect_phase(&error), "discovery_exchange");
        assert_eq!(connect_failure_kind(&error), "handshake_rejected");
        assert!(error
            .to_string()
            .contains("stable_error_code=rithmic_handshake_rejected"));
        assert!(!error.to_string().contains("provider-secret-sentinel"));
        assert!(!error.to_string().contains("unknown-provider-code"));
        inspect_tx.send(()).unwrap();
        server.await.unwrap();
    }

    #[tokio::test]
    async fn discovery_websocket_failure_has_typed_phase() {
        let _guard = crate::process_guard::flock();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        drop(listener);

        let error = match connect(&format!("ws://{address}"), login(), Duration::from_secs(1)).await
        {
            Ok(_) => panic!("closed local port must reject the websocket connection"),
            Err(error) => error,
        };
        assert_eq!(connect_phase(&error), "discovery_websocket");
        assert_eq!(connect_failure_kind(&error), "transport");
        assert!(is_retryable_connection_error(&error));
    }

    #[tokio::test]
    async fn login_websocket_failure_has_typed_phase() {
        let _guard = crate::process_guard::flock();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut discovery = accept_async(stream).await.unwrap();
            assert_template(discovery.next().await.unwrap().unwrap(), 16);
            drop(listener);
            discovery
                .send(Message::Binary(
                    codec::encode(&protocol::ResponseRithmicSystemInfo {
                        template_id: 17,
                        rp_code: vec!["0".to_string()],
                        system_name: vec!["test-system".to_string()],
                        ..Default::default()
                    })
                    .unwrap()
                    .into(),
                ))
                .await
                .unwrap();
        });

        let error = match connect(&url, login(), Duration::from_secs(1)).await {
            Ok(_) => panic!("the closed listener must reject the login websocket"),
            Err(error) => error,
        };
        server.await.unwrap();
        assert_eq!(connect_phase(&error), "login_websocket");
        assert_eq!(connect_failure_kind(&error), "transport");
        assert!(is_retryable_connection_error(&error));
    }

    #[tokio::test]
    async fn login_exchange_failure_has_typed_phase_and_safe_kind() {
        let _guard = crate::process_guard::flock();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut discovery = accept_async(stream).await.unwrap();
            assert_template(discovery.next().await.unwrap().unwrap(), 16);
            discovery
                .send(Message::Binary(
                    codec::encode(&protocol::ResponseRithmicSystemInfo {
                        template_id: 17,
                        rp_code: vec!["0".to_string()],
                        system_name: vec!["test-system".to_string()],
                        ..Default::default()
                    })
                    .unwrap()
                    .into(),
                ))
                .await
                .unwrap();
            drop(discovery);

            let (stream, _) = listener.accept().await.unwrap();
            let mut login_socket = accept_async(stream).await.unwrap();
            assert_template(login_socket.next().await.unwrap().unwrap(), 10);
            login_socket
                .send(Message::Binary(
                    codec::encode(&protocol::ResponseLogin {
                        template_id: 11,
                        rp_code: vec!["13".to_string(), "secret-user-text".to_string()],
                        heartbeat_interval: Some(30.0),
                        ..Default::default()
                    })
                    .unwrap()
                    .into(),
                ))
                .await
                .unwrap();
        });

        let error = match connect(&url, login(), Duration::from_secs(1)).await {
            Ok(_) => panic!("non-success login response must fail"),
            Err(error) => error,
        };
        server.await.unwrap();
        assert_eq!(connect_phase(&error), "login_exchange");
        assert_eq!(connect_failure_kind(&error), "session_fatal");
        assert!(!is_retryable_connection_error(&error));
        assert!(!error.to_string().contains("secret-user-text"));
    }

    #[tokio::test]
    async fn initial_heartbeat_deadline_failure_has_typed_phase() {
        let _guard = crate::process_guard::flock();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move { serve_handshake(&listener, 30.0).await });

        let error = match connect(&url, login(), Duration::MAX).await {
            Ok(_) => panic!("out-of-range initial heartbeat deadline must fail"),
            Err(error) => error,
        };
        server.await.unwrap();
        assert_eq!(connect_phase(&error), "initial_heartbeat");
        assert_eq!(connect_failure_kind(&error), "unclassified");
        assert!(!is_retryable_connection_error(&error));
    }

    #[tokio::test]
    async fn production_connect_closed_gate_never_opens_discovery_or_writes_ledger() {
        let _guard = crate::process_guard::flock();
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("ledger.jsonl");
        super::super::login_ledger::set_test_path(path.clone());
        set_test_now(utc("2026-09-19T16:00:00Z"));
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}", listener.local_addr().unwrap());
        let error = match connect(&url, login(), Duration::from_secs(1)).await {
            Ok(_) => panic!("closed gate must suppress connect"),
            Err(error) => error,
        };
        assert_eq!(connect_failure_kind(&error), "maintenance");
        assert!(
            tokio::time::timeout(Duration::from_millis(20), listener.accept())
                .await
                .is_err()
        );
        assert!(!path.exists());
        set_test_now(utc("2026-09-21T16:00:00Z"));
    }

    #[tokio::test]
    async fn production_connect_open_gate_reaches_discovery_socket() {
        let _guard = crate::process_guard::flock();
        set_test_now(utc("2026-09-21T16:00:00Z"));
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move { serve_handshake(&listener, 30.0).await });
        let result = connect(&url, login(), Duration::from_millis(50)).await;
        assert!(result.is_ok());
        drop(result);
        let socket = tokio::time::timeout(Duration::from_secs(1), server)
            .await
            .unwrap()
            .unwrap();
        drop(socket);
    }

    #[tokio::test]
    async fn connect_maintenance_diagnostics_do_not_open_provider_socket() {
        let _guard = crate::process_guard::flock();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}", listener.local_addr().unwrap());
        let guard = test_maintenance_guard_from_bool(|| true);
        let error = match connect_with_maintenance_guard(
            &url,
            login(),
            Duration::from_secs(1),
            guard,
        )
        .await
        {
            Ok(_) => panic!("maintenance must suppress provider I/O"),
            Err(error) => error,
        };

        assert_eq!(connect_phase(&error), "discovery_websocket");
        assert_eq!(connect_failure_kind(&error), "maintenance");
        assert!(
            tokio::time::timeout(Duration::from_millis(20), listener.accept())
                .await
                .is_err()
        );
    }

    pub(crate) async fn serve_handshake(
        listener: &TcpListener,
        heartbeat_interval: f64,
    ) -> WebSocketStream<TcpStream> {
        let mut login = serve_login_reply(listener, heartbeat_interval).await;
        assert_template(login.next().await.unwrap().unwrap(), 18);
        login
    }

    /// Serves discovery and the login reply, and leaves the initial heartbeat unread.
    pub(crate) async fn serve_login_reply(
        listener: &TcpListener,
        heartbeat_interval: f64,
    ) -> WebSocketStream<TcpStream> {
        let (stream, _) = listener.accept().await.unwrap();
        let mut discovery = accept_async(stream).await.unwrap();
        assert_template(discovery.next().await.unwrap().unwrap(), 16);
        discovery
            .send(Message::Pong(Vec::new().into()))
            .await
            .unwrap();
        discovery.send(Message::Ping(vec![1].into())).await.unwrap();
        discovery
            .send(Message::Binary(
                codec::encode(&protocol::ResponseRithmicSystemInfo {
                    template_id: 17,
                    rp_code: vec!["0".to_string()],
                    system_name: vec!["test-system".to_string()],
                    ..Default::default()
                })
                .unwrap()
                .into(),
            ))
            .await
            .unwrap();
        assert!(matches!(
            discovery.next().await.unwrap().unwrap(),
            Message::Pong(_)
        ));

        let (stream, _) = listener.accept().await.unwrap();
        let mut login = accept_async(stream).await.unwrap();
        assert_template(login.next().await.unwrap().unwrap(), 10);
        login
            .send(Message::Binary(
                codec::encode(&protocol::ResponseLogin {
                    template_id: 11,
                    rp_code: vec!["0".to_string()],
                    heartbeat_interval: Some(heartbeat_interval),
                    ..Default::default()
                })
                .unwrap()
                .into(),
            ))
            .await
            .unwrap();
        login
    }

    pub(crate) async fn send_heartbeat_response(socket: &mut WebSocketStream<TcpStream>) {
        socket
            .send(Message::Binary(
                codec::encode(&protocol::ResponseHeartbeat {
                    template_id: 19,
                    rp_code: vec!["0".to_string()],
                    ..Default::default()
                })
                .unwrap()
                .into(),
            ))
            .await
            .unwrap();
    }

    async fn send_test_payload(socket: &mut WebSocketStream<TcpStream>, template_id: i32) {
        socket
            .send(Message::Binary(
                codec::encode(&protocol::RequestLogout {
                    template_id,
                    ..Default::default()
                })
                .unwrap()
                .into(),
            ))
            .await
            .unwrap();
    }

    pub(crate) fn assert_template(message: Message, expected: i32) {
        let Message::Binary(payload) = message else {
            panic!("expected binary Rithmic message");
        };
        assert_eq!(codec::template_id(&payload).unwrap(), expected);
    }
}

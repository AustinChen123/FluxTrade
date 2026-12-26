use std::future::Future;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use anyhow::{ensure, Context, Result};

use super::session_registry::{check_latch, Refusal};
use super::{codec, protocol, transport::LOGOUT_BUDGET};
use tokio::sync::Notify;

#[derive(Debug, thiserror::Error)]
#[error("{message}")]
struct FatalSessionError {
    message: String,
    reason: SessionFailureReason,
    provider_response_code: Option<u32>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SessionFailureReason {
    ResponseCodeRejected,
    ResponseCodeMissing,
    HeartbeatIntervalMissing,
    HeartbeatIntervalInvalid,
    ForcedLogout,
    HandshakeRejected,
    SystemUnavailable,
}

impl SessionFailureReason {
    fn as_str(self) -> &'static str {
        match self {
            Self::ResponseCodeRejected => "response_code_rejected",
            Self::ResponseCodeMissing => "response_code_missing",
            Self::HeartbeatIntervalMissing => "heartbeat_interval_missing",
            Self::HeartbeatIntervalInvalid => "heartbeat_interval_invalid",
            Self::ForcedLogout => "forced_logout",
            Self::HandshakeRejected => "handshake_rejected",
            Self::SystemUnavailable => "system_unavailable",
        }
    }
}

impl FatalSessionError {
    fn new(
        message: impl Into<String>,
        reason: SessionFailureReason,
        provider_response_code: Option<u32>,
    ) -> Self {
        Self {
            message: message.into(),
            reason,
            provider_response_code,
        }
    }
}

#[derive(Debug, thiserror::Error)]
#[error("{source}")]
struct RetryableSessionError {
    #[source]
    source: anyhow::Error,
}

pub(crate) fn is_fatal_session_error(error: &anyhow::Error) -> bool {
    error.chain().any(|source| {
        source.downcast_ref::<FatalSessionError>().is_some()
            || matches!(
                source.downcast_ref::<Refusal>(),
                Some(Refusal::LoginRejectedLatched(_) | Refusal::LoginQuotaExhausted)
            )
    })
}

pub(crate) fn login_rejection(error: &anyhow::Error) -> Option<Option<u32>> {
    let fatal = error
        .chain()
        .find_map(|source| source.downcast_ref::<FatalSessionError>())?;
    matches!(
        fatal.reason,
        SessionFailureReason::ResponseCodeRejected | SessionFailureReason::HandshakeRejected
    )
    .then_some(fatal.provider_response_code)
}

#[derive(Debug, thiserror::Error)]
#[error("{refusal}")]
struct RefusedLogin {
    refusal: Refusal,
    #[source]
    source: anyhow::Error,
}

pub(crate) fn with_latch_path(error: anyhow::Error, login: &LoginParameters) -> anyhow::Error {
    if login_rejection(&error).is_none() {
        return error;
    }
    let Some((dir, _)) = login.session_registry() else {
        return error;
    };
    match check_latch(dir, login.user(), login.system_name()) {
        Err(refusal @ Refusal::LoginRejectedLatched(_)) => RefusedLogin {
            refusal,
            source: error,
        }
        .into(),
        _ => error,
    }
}

fn refusal(error: &anyhow::Error) -> Option<&Refusal> {
    error.chain().find_map(|source| {
        source
            .downcast_ref::<RefusedLogin>()
            .map(|login| &login.refusal)
            .or_else(|| source.downcast_ref())
    })
}

pub(crate) fn failure_diagnostics(error: &anyhow::Error) -> (&'static str, Option<u32>) {
    error
        .chain()
        .find_map(|source| source.downcast_ref::<FatalSessionError>())
        .map(|fatal| (fatal.reason.as_str(), fatal.provider_response_code))
        .unwrap_or(("unclassified", None))
}

pub(crate) fn is_forced_logout(error: &anyhow::Error) -> bool {
    failure_diagnostics(error).0 == SessionFailureReason::ForcedLogout.as_str()
}

pub(crate) fn is_retryable_session_error(error: &anyhow::Error) -> bool {
    error
        .chain()
        .any(|source| source.downcast_ref::<RetryableSessionError>().is_some())
}

pub(crate) fn is_handshake_rejection(error: &(dyn std::error::Error + 'static)) -> bool {
    matches!(error.downcast_ref::<FatalSessionError>(), Some(error)
        if error.reason == SessionFailureReason::HandshakeRejected)
}

const SYSTEM_INFO_REQUEST: i32 = 16;
const SYSTEM_INFO_RESPONSE: i32 = 17;
const LOGIN_REQUEST: i32 = 10;
const LOGIN_RESPONSE: i32 = 11;
const LOGOUT_REQUEST: i32 = 12;
const LOGOUT_RESPONSE: i32 = 13;
const HEARTBEAT_REQUEST: i32 = 18;
const HEARTBEAT_RESPONSE: i32 = 19;
const REJECT: i32 = 75;
const FORCED_LOGOUT: i32 = 77;
const TEMPLATE_VERSION: &str = "3.9";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Plant {
    Ticker,
    Order,
    History,
    Pnl,
}

impl Plant {
    fn protocol_value(self) -> i32 {
        match self {
            Self::Ticker => protocol::request_login::SysInfraType::TickerPlant as i32,
            Self::Order => protocol::request_login::SysInfraType::OrderPlant as i32,
            Self::History => protocol::request_login::SysInfraType::HistoryPlant as i32,
            Self::Pnl => protocol::request_login::SysInfraType::PnlPlant as i32,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SessionState {
    Disconnected,
    AwaitingSystemInfo,
    AwaitingReconnect,
    ReadyToLogin,
    AwaitingLogin,
    Active,
    Closing,
    Closed,
    Failed,
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum ResponseDisposition {
    Processing,
    Succeeded,
    Failed(Vec<String>),
}

const STOPPED: &str = "stopped";
const LOGIN_QUOTA: &str = "waiting_for_login_quota";
const SESSION_WAIT: &str = "waiting_for_session";
const FORCED_LOGOUT_OVER: &str = "reconnected_after_forced_logout";

#[derive(Clone, Debug)]
pub(crate) struct LineState {
    pub(crate) kind: &'static str,
    pub(crate) summary: &'static str,
    pub(crate) cause: String,
    pub(crate) latch_path: Option<PathBuf>,
    pub(crate) since_ms: i64,
}

impl LineState {
    fn new(kind: &'static str, summary: &'static str, cause: String) -> Self {
        Self {
            kind,
            summary,
            cause,
            latch_path: None,
            since_ms: chrono::Utc::now().timestamp_millis(),
        }
    }

    pub(crate) fn stopped(error: &anyhow::Error) -> Self {
        let (latch_path, summary) = match refusal(error) {
            Some(Refusal::LoginRejectedLatched(path)) => (
                Some(path.clone()),
                "login refused; the latch stops ORDER and PNL",
            ),
            _ if login_rejection(error).is_some() => {
                (None, "stopped for good: Rithmic refused the handshake")
            }
            _ => (None, "stopped for good; the log has the cause"),
        };
        Self {
            latch_path,
            ..Self::new(STOPPED, summary, format!("{error:#}"))
        }
    }

    fn waiting(error: &anyhow::Error) -> Option<Self> {
        let (kind, summary) = match refusal(error)? {
            Refusal::LoginQuotaExhausted => (LOGIN_QUOTA, "waits for the hourly login quota"),
            Refusal::PlantCapReached { .. } => (
                SESSION_WAIT,
                "waits: live or leftover sessions fill the session cap",
            ),
            Refusal::SameProfilePlantLive => (
                SESSION_WAIT,
                "waits: another session of this profile is live",
            ),
            Refusal::RegistryUnavailable(_) => {
                (SESSION_WAIT, "waits: the session registry is unavailable")
            }
            Refusal::LoginRejectedLatched(_) => return None,
        };
        Some(Self::new(kind, summary, format!("{error:#}")))
    }
}

#[derive(Default)]
pub(crate) struct LineStop {
    asked: Notify,
    login_sent: AtomicBool,
    login_done: Notify,
    forced_logout: AtomicBool,
    state: Mutex<Option<LineState>>,
}

impl LineStop {
    pub(crate) fn ask(&self) {
        self.asked.notify_one();
    }

    pub(crate) fn state(&self) -> Option<LineState> {
        self.lock_state().clone()
    }

    pub(crate) fn stopped_reason(&self) -> Option<String> {
        self.state()
            .filter(|state| state.kind == STOPPED)
            .map(|state| state.cause)
    }

    pub(crate) fn stopped_for_good(&self, error: &anyhow::Error) {
        *self.lock_state() = Some(LineState::stopped(error));
    }

    fn lock_state(&self) -> std::sync::MutexGuard<'_, Option<LineState>> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn connected(&self) {
        let forced = self.forced_logout.swap(false, Ordering::AcqRel);
        *self.lock_state() = forced.then(|| {
            LineState::new(
                FORCED_LOGOUT_OVER,
                "is connected again after a ForcedLogout",
                "Rithmic forced the session to log out; the line is connected again".into(),
            )
        });
    }

    fn waiting(&self, error: &anyhow::Error) {
        let mut state = self.lock_state();
        let mut next = LineState::waiting(error);
        if let (Some(old), Some(new)) = (state.as_ref(), next.as_mut()) {
            if old.kind == new.kind {
                new.since_ms = old.since_ms;
            }
        }
        *state = next;
    }

    pub(crate) async fn watch_login<T>(
        &self,
        connect: impl Future<Output = Result<T>>,
        retryable: fn(&anyhow::Error) -> bool,
    ) -> Result<T> {
        let result = connect.await;
        match &result {
            Ok(_) => self.connected(),
            Err(error) if retryable(error) => self.waiting(error),
            Err(error) => self.stopped_for_good(error),
        }
        self.login_sent.store(false, Ordering::Release);
        self.login_done.notify_waiters();
        result
    }

    pub(crate) async fn end_line(&self) {
        self.asked.notified().await;
        if self.login_sent.load(Ordering::Acquire) {
            let _ = tokio::time::timeout(LOGOUT_BUDGET, self.login_done.notified()).await;
        }
        *self.lock_state() = None;
    }
}

#[derive(Clone)]
pub(crate) struct LoginParameters {
    user: String,
    password: String,
    system_name: String,
    app_name: String,
    app_version: String,
    plant: Plant,
    session_registry: Option<(PathBuf, String)>,
    aggregated_quotes: Option<bool>,
    hourly_login_cap: Option<usize>,
    stop: Option<Arc<LineStop>>,
}

impl LoginParameters {
    pub(crate) fn with_session_registry(mut self, dir: PathBuf, profile: String) -> Self {
        self.session_registry = Some((dir, profile));
        self
    }

    pub(crate) fn with_full_quotes(mut self) -> Self {
        self.aggregated_quotes = Some(false);
        self
    }

    pub(crate) fn with_hourly_login_cap(mut self, cap: usize) -> Self {
        self.hourly_login_cap = Some(cap);
        self
    }

    pub(crate) fn with_stop(mut self, stop: Arc<LineStop>) -> Self {
        self.stop = Some(stop);
        self
    }

    pub(crate) fn hourly_login_cap(&self) -> Option<usize> {
        self.hourly_login_cap
    }

    pub(crate) fn user(&self) -> &str {
        &self.user
    }

    pub(crate) fn system_name(&self) -> &str {
        &self.system_name
    }

    pub(crate) fn session_registry(&self) -> Option<(&Path, &str)> {
        self.session_registry
            .as_ref()
            .map(|(dir, profile)| (dir.as_path(), profile.as_str()))
    }

    pub(crate) fn plant_label(&self) -> &'static str {
        match self.plant {
            Plant::Ticker => "ticker",
            Plant::Order => "order",
            Plant::History => "history",
            Plant::Pnl => "pnl",
        }
    }

    pub(crate) fn new(
        user: String,
        password: String,
        system_name: String,
        app_name: String,
        app_version: String,
        plant: Plant,
    ) -> Result<Self> {
        for (name, value) in [
            ("user", &user),
            ("password", &password),
            ("system_name", &system_name),
            ("app_name", &app_name),
            ("app_version", &app_version),
        ] {
            ensure!(!value.trim().is_empty(), "Rithmic {name} must not be empty");
        }

        Ok(Self {
            user,
            password,
            system_name,
            app_name,
            app_version,
            plant,
            session_registry: None,
            aggregated_quotes: None,
            hourly_login_cap: None,
            stop: None,
        })
    }
}

pub(crate) struct RithmicSession {
    login: LoginParameters,
    state: SessionState,
    heartbeat_interval: Option<Duration>,
}

impl RithmicSession {
    pub(crate) fn new(login: LoginParameters) -> Self {
        Self {
            login,
            state: SessionState::Disconnected,
            heartbeat_interval: None,
        }
    }

    pub(crate) fn state(&self) -> SessionState {
        self.state
    }

    pub(crate) fn begin_system_info(&mut self) -> Result<Vec<u8>> {
        self.require_state(SessionState::Disconnected)?;
        let frame = codec::encode(&protocol::RequestRithmicSystemInfo {
            template_id: SYSTEM_INFO_REQUEST,
            user_msg: vec![],
        })?;
        self.state = SessionState::AwaitingSystemInfo;
        Ok(frame)
    }

    pub(crate) fn accept_system_info(&mut self, frame: &[u8]) -> Result<()> {
        self.require_state(SessionState::AwaitingSystemInfo)?;
        let result = (|| {
            expect_template(frame, SYSTEM_INFO_RESPONSE)?;
            let response: protocol::ResponseRithmicSystemInfo = codec::decode(frame)?;
            ensure_handshake_success(&response.rp_code, "system-info")?;
            if !response.system_name.contains(&self.login.system_name) {
                return Err(FatalSessionError::new(
                    "configured Rithmic system is unavailable",
                    SessionFailureReason::SystemUnavailable,
                    None,
                )
                .into());
            }
            tracing::info!(
                has_aggregated_quotes = ?response
                    .system_name
                    .iter()
                    .zip(&response.has_aggregated_quotes)
                    .find(|(name, _)| **name == self.login.system_name)
                    .map(|(_, aggregated)| *aggregated),
                "Rithmic system information"
            );
            Ok(())
        })();
        self.finish_response(result, SessionState::AwaitingReconnect)
    }

    pub(crate) fn mark_reconnected(&mut self) -> Result<()> {
        self.require_state(SessionState::AwaitingReconnect)?;
        self.state = SessionState::ReadyToLogin;
        Ok(())
    }

    pub(crate) fn begin_login(&mut self) -> Result<Vec<u8>> {
        self.require_state(SessionState::ReadyToLogin)?;
        let frame = codec::encode(&protocol::RequestLogin {
            template_id: LOGIN_REQUEST,
            template_version: Some(TEMPLATE_VERSION.to_string()),
            user_msg: vec![],
            user: Some(self.login.user.clone()),
            password: Some(self.login.password.clone()),
            app_name: Some(self.login.app_name.clone()),
            app_version: Some(self.login.app_version.clone()),
            system_name: Some(self.login.system_name.clone()),
            infra_type: Some(self.login.plant.protocol_value()),
            mac_addr: vec![],
            os_version: None,
            os_platform: None,
            aggregated_quotes: self.login.aggregated_quotes,
        })?;
        self.state = SessionState::AwaitingLogin;
        if let Some(stop) = &self.login.stop {
            stop.login_sent.store(true, Ordering::Release);
        }
        Ok(frame)
    }

    pub(crate) fn accept_login(&mut self, frame: &[u8]) -> Result<Vec<u8>> {
        self.require_state(SessionState::AwaitingLogin)?;
        let result = (|| {
            expect_template(frame, LOGIN_RESPONSE)?;
            let response: protocol::ResponseLogin = codec::decode(frame)?;
            ensure_handshake_success(&response.rp_code, "login")?;
            let seconds = response.heartbeat_interval.ok_or_else(|| {
                FatalSessionError::new(
                    "Rithmic login response omitted heartbeat_interval",
                    SessionFailureReason::HeartbeatIntervalMissing,
                    None,
                )
            })?;
            let interval = validated_heartbeat_interval(seconds)?;
            self.heartbeat_interval = Some(interval);
            codec::encode(&heartbeat_request())
        })();

        match result {
            Ok(frame) => {
                self.state = SessionState::Active;
                Ok(frame)
            }
            Err(error) => {
                self.state = SessionState::Failed;
                Err(error)
            }
        }
    }

    pub(crate) fn heartbeat_interval(&self) -> Result<Duration> {
        self.require_state(SessionState::Active)?;
        self.heartbeat_interval
            .context("Rithmic heartbeat interval is unavailable")
    }

    pub(crate) fn heartbeat(&self) -> Result<Vec<u8>> {
        self.require_state(SessionState::Active)?;
        codec::encode(&heartbeat_request())
    }

    pub(crate) fn accept_heartbeat(&mut self, frame: &[u8]) -> Result<()> {
        self.require_state(SessionState::Active)?;
        let result = (|| {
            expect_template(frame, HEARTBEAT_RESPONSE)?;
            let response: protocol::ResponseHeartbeat = codec::decode(frame)?;
            if response.rp_code.is_empty() {
                Ok(())
            } else {
                ensure_success(&response.rp_code)
                    .map_err(|source| anyhow::Error::new(RetryableSessionError { source }))
            }
        })();
        self.finish_response(result, SessionState::Active)
    }

    pub(crate) fn accept_control(&mut self, frame: &[u8]) -> Result<bool> {
        match codec::template_id(frame)? {
            HEARTBEAT_RESPONSE => {
                self.accept_heartbeat(frame)?;
                Ok(true)
            }
            FORCED_LOGOUT => self.accept_forced_logout(frame).map(|()| true),
            _ => Ok(false),
        }
    }

    pub(crate) fn reject_terminal(&mut self, frame: &[u8]) -> Result<()> {
        match codec::template_id(frame)? {
            REJECT => self.accept_handshake_reject(frame),
            FORCED_LOGOUT => self.accept_forced_logout(frame),
            _ => Ok(()),
        }
    }

    pub(crate) fn begin_logout(&mut self) -> Result<Vec<u8>> {
        self.require_state(SessionState::Active)?;
        let frame = codec::encode(&protocol::RequestLogout {
            template_id: LOGOUT_REQUEST,
            user_msg: vec![],
        })?;
        self.state = SessionState::Closing;
        Ok(frame)
    }

    pub(crate) fn accept_logout(&mut self, frame: &[u8]) -> Result<()> {
        self.require_state(SessionState::Closing)?;
        let result = (|| {
            expect_template(frame, LOGOUT_RESPONSE)?;
            let response: protocol::ResponseLogout = codec::decode(frame)?;
            ensure_success(&response.rp_code)
        })();
        self.finish_response(result, SessionState::Closed)
    }

    fn accept_handshake_reject(&mut self, frame: &[u8]) -> Result<()> {
        expect_template(frame, REJECT)?;
        let code = codec::decode::<protocol::Reject>(frame)
            .ok()
            .and_then(|response| canonical_non_success_code(response.rp_code.first()?));
        self.state = SessionState::Failed;
        Err(FatalSessionError::new(
            "stable_error_code=rithmic_handshake_rejected",
            SessionFailureReason::HandshakeRejected,
            code,
        )
        .into())
    }

    fn accept_forced_logout(&mut self, frame: &[u8]) -> Result<()> {
        expect_template(frame, FORCED_LOGOUT)?;
        let _: protocol::ForcedLogout = codec::decode(frame)?;
        self.state = SessionState::Failed;
        if let Some(stop) = &self.login.stop {
            stop.forced_logout.store(true, Ordering::Release);
        }
        Err(FatalSessionError::new(
            "Rithmic forced the session to log out",
            SessionFailureReason::ForcedLogout,
            None,
        )
        .into())
    }

    fn require_state(&self, expected: SessionState) -> Result<()> {
        ensure!(
            self.state == expected,
            "invalid Rithmic session transition: expected {expected:?}, found {:?}",
            self.state
        );
        Ok(())
    }

    fn finish_response(&mut self, result: Result<()>, success: SessionState) -> Result<()> {
        match result {
            Ok(()) => {
                self.state = success;
                Ok(())
            }
            Err(error) => {
                self.state = SessionState::Failed;
                Err(error)
            }
        }
    }
}

fn heartbeat_request() -> protocol::RequestHeartbeat {
    protocol::RequestHeartbeat {
        template_id: HEARTBEAT_REQUEST,
        ..Default::default()
    }
}

fn validated_heartbeat_interval(seconds: f64) -> Result<Duration> {
    if !seconds.is_finite() || seconds <= 0.0 {
        return Err(FatalSessionError::new(
            "Rithmic heartbeat_interval must be finite and positive",
            SessionFailureReason::HeartbeatIntervalInvalid,
            None,
        )
        .into());
    }
    let interval = Duration::try_from_secs_f64(seconds).map_err(|_| {
        FatalSessionError::new(
            "Rithmic heartbeat_interval is out of range",
            SessionFailureReason::HeartbeatIntervalInvalid,
            None,
        )
    })?;
    if interval.is_zero() {
        return Err(FatalSessionError::new(
            "Rithmic heartbeat_interval is below timer resolution",
            SessionFailureReason::HeartbeatIntervalInvalid,
            None,
        )
        .into());
    }
    Instant::now().checked_add(interval).ok_or_else(|| {
        anyhow::Error::new(FatalSessionError::new(
            "Rithmic heartbeat_interval exceeds timer range",
            SessionFailureReason::HeartbeatIntervalInvalid,
            None,
        ))
    })?;
    Ok(interval)
}

fn expect_template(frame: &[u8], expected: i32) -> Result<()> {
    let actual = codec::template_id(frame)?;
    ensure!(
        actual == expected,
        "unexpected Rithmic template: expected {expected}, received {actual}"
    );
    Ok(())
}

pub(super) fn ensure_success(rp_codes: &[String]) -> Result<()> {
    let code = rp_codes
        .first()
        .context("Rithmic response omitted rp_code")?;
    ensure!(code == "0", "Rithmic response code {code}");
    Ok(())
}

pub(super) fn classify_response_codes(
    rq_handler_rp_codes: &[String],
    rp_codes: &[String],
) -> Result<ResponseDisposition> {
    ensure!(
        rq_handler_rp_codes.is_empty() || rp_codes.is_empty(),
        "Rithmic response has conflicting status codes"
    );
    if let Some(code) = rq_handler_rp_codes.first() {
        return if code == "0" {
            Ok(ResponseDisposition::Processing)
        } else {
            Ok(ResponseDisposition::Failed(rq_handler_rp_codes.to_vec()))
        };
    }
    if let Some(code) = rp_codes.first() {
        return if code == "0" {
            Ok(ResponseDisposition::Succeeded)
        } else {
            Ok(ResponseDisposition::Failed(rp_codes.to_vec()))
        };
    }
    anyhow::bail!("Rithmic response omitted status codes")
}

fn ensure_handshake_success(rp_codes: &[String], phase: &str) -> Result<()> {
    let code = rp_codes.first().ok_or_else(|| {
        FatalSessionError::new(
            format!("Rithmic {phase} handshake response omitted rp_code"),
            SessionFailureReason::ResponseCodeMissing,
            None,
        )
    })?;
    if code != "0" {
        let safe_code = code
            .parse::<u32>()
            .map(|value| value.to_string())
            .unwrap_or_else(|_| "unrecognized".to_string());
        let message = format!("Rithmic {phase} handshake response code {safe_code}");
        return Err(FatalSessionError::new(
            message,
            SessionFailureReason::ResponseCodeRejected,
            canonical_non_success_code(code),
        )
        .into());
    }
    Ok(())
}

fn canonical_non_success_code(code: &str) -> Option<u32> {
    if code.is_empty() || !code.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    let value = code.parse::<u32>().ok()?;
    (value != 0 && value.to_string() == code).then_some(value)
}

#[cfg(test)]
pub(crate) fn handshake_rejection_with_contexts() -> anyhow::Error {
    let login = LoginParameters::new(
        "test-user".to_string(),
        "test-password".to_string(),
        "test-system".to_string(),
        "FluxTrade".to_string(),
        "0.1.0".to_string(),
        Plant::Ticker,
    )
    .expect("test login parameters should be valid");
    let mut session = RithmicSession::new(login);
    session
        .begin_system_info()
        .expect("test session should enter the system-info handshake");
    let reject = codec::encode(&protocol::Reject {
        template_id: REJECT,
        user_msg: vec!["provider-user-sentinel".to_string()],
        rp_code: vec![
            "provider-code-sentinel".to_string(),
            "provider-detail-sentinel".to_string(),
        ],
    })
    .expect("test reject should encode");

    session
        .reject_terminal(&reject)
        .expect_err("handshake reject should fail the session")
        .context("outer handshake context")
        .context("terminal owner context")
}

#[cfg(test)]
impl super::transport::PayloadFailureKind {
    #[allow(dead_code)]
    pub(crate) fn quota_login_refusal() -> anyhow::Error {
        anyhow::Error::new(Refusal::LoginQuotaExhausted)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn new_login_has_no_session_registry_target() {
        let login = LoginParameters::new(
            "user".into(),
            "password".into(),
            "system".into(),
            "app".into(),
            "version".into(),
            Plant::Ticker,
        )
        .unwrap();
        assert_eq!(login.session_registry(), None);
    }

    fn login(plant: Plant) -> LoginParameters {
        LoginParameters::new(
            "test-user".to_string(),
            "test-password".to_string(),
            "test-system".to_string(),
            "FluxTrade".to_string(),
            "0.1.0".to_string(),
            plant,
        )
        .unwrap()
    }

    fn system_info(systems: &[&str], rp_code: &str) -> Vec<u8> {
        codec::encode(&protocol::ResponseRithmicSystemInfo {
            template_id: SYSTEM_INFO_RESPONSE,
            user_msg: vec![],
            rp_code: vec![rp_code.to_string()],
            system_name: systems.iter().map(|value| (*value).to_string()).collect(),
            has_aggregated_quotes: vec![],
        })
        .unwrap()
    }

    fn login_response(interval: Option<f64>, rp_code: &str) -> Vec<u8> {
        codec::encode(&protocol::ResponseLogin {
            template_id: LOGIN_RESPONSE,
            rp_code: vec![rp_code.to_string()],
            heartbeat_interval: interval,
            ..Default::default()
        })
        .unwrap()
    }

    fn heartbeat_response(rp_code: &str) -> Vec<u8> {
        codec::encode(&protocol::ResponseHeartbeat {
            template_id: HEARTBEAT_RESPONSE,
            rp_code: vec![rp_code.to_string()],
            ..Default::default()
        })
        .unwrap()
    }

    fn activate(plant: Plant) -> RithmicSession {
        let mut session = RithmicSession::new(login(plant));
        session.begin_system_info().unwrap();
        session
            .accept_system_info(&system_info(&["test-system"], "0"))
            .unwrap();
        session.mark_reconnected().unwrap();
        session.begin_login().unwrap();
        session
            .accept_login(&login_response(Some(30.0), "0"))
            .unwrap();
        session
    }

    fn handshake_sessions() -> [RithmicSession; 2] {
        let mut discovery = RithmicSession::new(login(Plant::Ticker));
        discovery.begin_system_info().unwrap();

        let mut login_session = RithmicSession::new(login(Plant::Ticker));
        login_session.begin_system_info().unwrap();
        login_session
            .accept_system_info(&system_info(&["test-system"], "0"))
            .unwrap();
        login_session.mark_reconnected().unwrap();
        login_session.begin_login().unwrap();

        [discovery, login_session]
    }

    #[test]
    fn other_logins_unchanged() {
        for plant in [Plant::Ticker, Plant::Order, Plant::History, Plant::Pnl] {
            let mut session = RithmicSession::new(login(plant));
            session.begin_system_info().unwrap();
            session
                .accept_system_info(&system_info(&["test-system"], "0"))
                .unwrap();
            session.mark_reconnected().unwrap();
            let request: protocol::RequestLogin =
                codec::decode(&session.begin_login().unwrap()).unwrap();
            assert_eq!(request.aggregated_quotes, None, "{plant:?}");
        }
    }

    #[test]
    fn login_heartbeat_logout_lifecycle_matrix() {
        for plant in [Plant::Ticker, Plant::Order, Plant::History, Plant::Pnl] {
            let mut session = activate(plant);
            assert_eq!(session.state(), SessionState::Active);
            assert_eq!(
                session.heartbeat_interval().unwrap(),
                Duration::from_secs(30)
            );
            assert_eq!(
                codec::template_id(&session.heartbeat().unwrap()).unwrap(),
                18
            );
            session.accept_heartbeat(&heartbeat_response("0")).unwrap();

            session.begin_logout().unwrap();
            let response = codec::encode(&protocol::ResponseLogout {
                template_id: LOGOUT_RESPONSE,
                user_msg: vec![],
                rp_code: vec!["0".to_string()],
            })
            .unwrap();
            session.accept_logout(&response).unwrap();
            assert_eq!(session.state(), SessionState::Closed);
        }
    }

    #[test]
    fn login_requires_system_info_and_reconnect_boundary() {
        let mut session = RithmicSession::new(login(Plant::Ticker));

        assert!(session.begin_login().is_err());
        assert_eq!(session.state(), SessionState::Disconnected);

        session.begin_system_info().unwrap();
        session
            .accept_system_info(&system_info(&["test-system"], "0"))
            .unwrap();
        assert!(session.begin_login().is_err());
        assert_eq!(session.state(), SessionState::AwaitingReconnect);

        session.mark_reconnected().unwrap();
        assert!(session.begin_login().is_ok());
        assert_eq!(session.state(), SessionState::AwaitingLogin);
    }

    #[test]
    fn login_request_maps_each_plant() {
        for (plant, expected) in [
            (
                Plant::Ticker,
                protocol::request_login::SysInfraType::TickerPlant,
            ),
            (
                Plant::Order,
                protocol::request_login::SysInfraType::OrderPlant,
            ),
            (
                Plant::History,
                protocol::request_login::SysInfraType::HistoryPlant,
            ),
            (Plant::Pnl, protocol::request_login::SysInfraType::PnlPlant),
        ] {
            let mut session = RithmicSession::new(login(plant));
            session.begin_system_info().unwrap();
            session
                .accept_system_info(&system_info(&["test-system"], "0"))
                .unwrap();
            session.mark_reconnected().unwrap();

            let frame = session.begin_login().unwrap();
            let request: protocol::RequestLogin = codec::decode(&frame).unwrap();
            assert_eq!(request.template_id, LOGIN_REQUEST);
            assert_eq!(request.template_version.as_deref(), Some(TEMPLATE_VERSION));
            assert_eq!(request.infra_type, Some(expected as i32));
        }
    }

    #[test]
    fn unavailable_system_fails_closed() {
        let mut session = RithmicSession::new(login(Plant::Ticker));
        session.begin_system_info().unwrap();

        let error = session
            .accept_system_info(&system_info(&["another-system"], "0"))
            .unwrap_err();
        assert!(is_fatal_session_error(&error));
        assert_eq!(session.state(), SessionState::Failed);
        assert_eq!(failure_diagnostics(&error), ("system_unavailable", None));
    }

    #[test]
    fn response_error_fails_closed() {
        let mut session = RithmicSession::new(login(Plant::Ticker));
        session.begin_system_info().unwrap();

        let error = session
            .accept_system_info(&system_info(&["test-system"], "9"))
            .unwrap_err();
        assert!(is_fatal_session_error(&error));
        assert!(!error.chain().any(is_handshake_rejection));
        assert!(error.to_string().contains("system-info"));
        assert_eq!(session.state(), SessionState::Failed);
        assert_eq!(
            failure_diagnostics(&error),
            ("response_code_rejected", Some(9))
        );
    }

    #[test]
    fn login_error_preserves_phase_without_untrusted_server_detail() {
        let mut session = RithmicSession::new(login(Plant::Ticker));
        session.begin_system_info().unwrap();
        session
            .accept_system_info(&system_info(&["test-system"], "0"))
            .unwrap();
        session.mark_reconnected().unwrap();
        session.begin_login().unwrap();
        let response = codec::encode(&protocol::ResponseLogin {
            template_id: LOGIN_RESPONSE,
            rp_code: vec!["13".to_string(), "session unavailable".to_string()],
            ..Default::default()
        })
        .unwrap();

        let error = session.accept_login(&response).unwrap_err();

        assert!(is_fatal_session_error(&error));
        assert!(!error.chain().any(is_handshake_rejection));
        assert_eq!(
            error.to_string(),
            "Rithmic login handshake response code 13"
        );
        assert!(!error.to_string().contains("session unavailable"));
        assert_eq!(session.state(), SessionState::Failed);
        assert_eq!(
            failure_diagnostics(&error),
            ("response_code_rejected", Some(13))
        );
    }

    #[test]
    fn heartbeat_failure_remains_retryable() {
        let mut session = activate(Plant::Ticker);

        let error = session
            .accept_heartbeat(&heartbeat_response("9"))
            .unwrap_err();

        assert!(!is_fatal_session_error(&error));
        assert!(is_retryable_session_error(&error));
        assert_eq!(session.state(), SessionState::Failed);
    }

    #[test]
    fn active_heartbeat_accepts_absent_code_but_keeps_present_codes_strict() {
        for plant in [Plant::Ticker, Plant::Order, Plant::History, Plant::Pnl] {
            let empty = codec::encode(&protocol::ResponseHeartbeat {
                template_id: HEARTBEAT_RESPONSE,
                ..Default::default()
            })
            .unwrap();
            let mut session = activate(plant);
            session.accept_heartbeat(&empty).unwrap();
            assert_eq!(session.state(), SessionState::Active);

            for rp_code in ["0", "9", "", "unknown"] {
                let response = heartbeat_response(rp_code);
                let mut session = activate(plant);
                match rp_code {
                    "0" => {
                        session.accept_heartbeat(&response).unwrap();
                        assert_eq!(session.state(), SessionState::Active);
                    }
                    _ => {
                        let error = session.accept_heartbeat(&response).unwrap_err();
                        assert!(is_retryable_session_error(&error));
                        assert_eq!(session.state(), SessionState::Failed);
                    }
                }
            }
        }
    }

    #[test]
    fn absent_code_compatibility_does_not_relax_heartbeat_state_or_frame_validation() {
        let empty = codec::encode(&protocol::ResponseHeartbeat {
            template_id: HEARTBEAT_RESPONSE,
            ..Default::default()
        })
        .unwrap();
        let mut not_active = RithmicSession::new(login(Plant::Ticker));
        assert!(not_active.accept_heartbeat(&empty).is_err());

        let wrong_template = codec::encode(&protocol::ResponseHeartbeat {
            template_id: 18,
            ..Default::default()
        })
        .unwrap();
        let mut active = activate(Plant::Ticker);
        assert!(active.accept_heartbeat(&wrong_template).is_err());
        assert_eq!(active.state(), SessionState::Failed);

        let mut active = activate(Plant::Ticker);
        assert!(active.accept_heartbeat(&[0xff]).is_err());
        assert_eq!(active.state(), SessionState::Failed);
    }

    #[test]
    fn missing_response_code_fails_closed_in_each_response_state() {
        let empty_system_info = codec::encode(&protocol::ResponseRithmicSystemInfo {
            template_id: SYSTEM_INFO_RESPONSE,
            system_name: vec!["test-system".to_string()],
            ..Default::default()
        })
        .unwrap();
        let mut system_info_session = RithmicSession::new(login(Plant::Ticker));
        system_info_session.begin_system_info().unwrap();
        let error = system_info_session
            .accept_system_info(&empty_system_info)
            .unwrap_err();
        assert_eq!(failure_diagnostics(&error), ("response_code_missing", None));
        assert_eq!(system_info_session.state(), SessionState::Failed);

        let empty_login = codec::encode(&protocol::ResponseLogin {
            template_id: LOGIN_RESPONSE,
            heartbeat_interval: Some(30.0),
            ..Default::default()
        })
        .unwrap();
        let mut login_session = RithmicSession::new(login(Plant::Ticker));
        login_session.begin_system_info().unwrap();
        login_session
            .accept_system_info(&system_info(&["test-system"], "0"))
            .unwrap();
        login_session.mark_reconnected().unwrap();
        login_session.begin_login().unwrap();
        let error = login_session.accept_login(&empty_login).unwrap_err();
        assert_eq!(failure_diagnostics(&error), ("response_code_missing", None));
        assert_eq!(login_session.state(), SessionState::Failed);

        let empty_heartbeat = codec::encode(&protocol::ResponseHeartbeat {
            template_id: HEARTBEAT_RESPONSE,
            ..Default::default()
        })
        .unwrap();
        let mut heartbeat_session = activate(Plant::Ticker);
        heartbeat_session
            .accept_heartbeat(&empty_heartbeat)
            .unwrap();
        assert_eq!(heartbeat_session.state(), SessionState::Active);

        let empty_logout = codec::encode(&protocol::ResponseLogout {
            template_id: LOGOUT_RESPONSE,
            ..Default::default()
        })
        .unwrap();
        let mut logout_session = activate(Plant::Ticker);
        logout_session.begin_logout().unwrap();
        let error = logout_session.accept_logout(&empty_logout).unwrap_err();
        assert_eq!(failure_diagnostics(&error), ("unclassified", None));
        assert_eq!(logout_session.state(), SessionState::Failed);
    }

    #[test]
    fn invalid_heartbeat_interval_matrix_fails_closed() {
        for interval in [
            None,
            Some(0.0),
            Some(-1.0),
            Some(f64::NAN),
            Some(f64::INFINITY),
            Some(f64::MAX),
            Some(seconds_beyond_instant_range()),
            Some(f64::MIN_POSITIVE),
        ] {
            let mut session = RithmicSession::new(login(Plant::Ticker));
            session.begin_system_info().unwrap();
            session
                .accept_system_info(&system_info(&["test-system"], "0"))
                .unwrap();
            session.mark_reconnected().unwrap();
            session.begin_login().unwrap();

            let error = session
                .accept_login(&login_response(interval, "0"))
                .unwrap_err();
            assert!(is_fatal_session_error(&error));
            assert_eq!(
                failure_diagnostics(&error).0,
                if interval.is_none() {
                    "heartbeat_interval_missing"
                } else {
                    "heartbeat_interval_invalid"
                }
            );
            assert_eq!(session.state(), SessionState::Failed);
        }
    }

    #[test]
    fn decoded_login_code_diagnostics_are_canonical_and_survive_nested_context() {
        for (rp_code, expected) in [
            ("7", Some(7)),
            ("4294967295", Some(u32::MAX)),
            ("0", None),
            ("07", None),
            ("+7", None),
            ("4294967296", None),
            ("٧", None),
            ("provider-secret-7", None),
        ] {
            let mut session = RithmicSession::new(login(Plant::Ticker));
            session.begin_system_info().unwrap();
            session
                .accept_system_info(&system_info(&["test-system"], "0"))
                .unwrap();
            session.mark_reconnected().unwrap();
            session.begin_login().unwrap();
            let response = login_response(Some(30.0), rp_code);
            let result = session.accept_login(&response);
            if rp_code == "0" {
                assert!(result.is_ok());
                assert_eq!(session.state(), SessionState::Active);
            } else {
                let error = result.expect_err("non-success login code must fail");
                assert_eq!(session.state(), SessionState::Failed);
                assert_eq!(
                    failure_diagnostics(&error),
                    ("response_code_rejected", expected)
                );

                let nested = error.context("outer caller context");
                assert_eq!(
                    failure_diagnostics(&nested),
                    ("response_code_rejected", expected)
                );
            }
        }
    }

    fn seconds_beyond_instant_range() -> f64 {
        let mut seconds = u64::MAX as f64;
        loop {
            if let Ok(duration) = Duration::try_from_secs_f64(seconds) {
                if Instant::now().checked_add(duration).is_none() {
                    return seconds;
                }
            }
            seconds /= 2.0;
            assert!(seconds >= 1.0, "platform Instant has no finite upper bound");
        }
    }

    #[test]
    fn active_reject_is_payload_but_forced_logout_is_fatal() {
        let reject = codec::encode(&protocol::Reject {
            template_id: REJECT,
            user_msg: vec![],
            rp_code: vec!["permission-denied".to_string()],
        })
        .unwrap();
        let mut rejected_request = activate(Plant::Ticker);
        assert!(!rejected_request.accept_control(&reject).unwrap());
        assert_eq!(rejected_request.state(), SessionState::Active);

        let forced_logout = codec::encode(&protocol::ForcedLogout {
            template_id: FORCED_LOGOUT,
        })
        .unwrap();
        let mut terminated = activate(Plant::Ticker);
        let error = terminated.accept_control(&forced_logout).unwrap_err();
        assert!(is_fatal_session_error(&error));
        assert!(!error.chain().any(is_handshake_rejection));
        assert_eq!(terminated.state(), SessionState::Failed);
        assert_eq!(failure_diagnostics(&error), ("forced_logout", None));
    }

    #[test]
    fn terminal_message_handshake_phase_matrix_is_fatal() {
        let terminal_frames = [
            codec::encode(&protocol::Reject {
                template_id: REJECT,
                user_msg: vec![],
                rp_code: vec!["permission-denied".to_string()],
            })
            .unwrap(),
            codec::encode(&protocol::ForcedLogout {
                template_id: FORCED_LOGOUT,
            })
            .unwrap(),
        ];

        for frame in terminal_frames {
            let mut discovery_session = RithmicSession::new(login(Plant::Ticker));
            discovery_session.begin_system_info().unwrap();
            let error = discovery_session.reject_terminal(&frame).unwrap_err();
            assert!(is_fatal_session_error(&error));
            assert_eq!(discovery_session.state(), SessionState::Failed);

            let mut login_session = RithmicSession::new(login(Plant::Ticker));
            login_session.begin_system_info().unwrap();
            login_session
                .accept_system_info(&system_info(&["test-system"], "0"))
                .unwrap();
            login_session.mark_reconnected().unwrap();
            login_session.begin_login().unwrap();
            let error = login_session.reject_terminal(&frame).unwrap_err();
            assert!(is_fatal_session_error(&error));
            assert_eq!(login_session.state(), SessionState::Failed);
        }
    }

    #[test]
    fn handshake_reject_error_chain_excludes_provider_controlled_values() {
        const SAFE_MESSAGE: &str = "stable_error_code=rithmic_handshake_rejected";
        const SENTINELS: [&str; 3] = [
            "provider-user-sentinel",
            "provider-code-sentinel",
            "provider-detail-sentinel",
        ];

        for (user_msg, rp_code, expected_code) in [
            (
                vec![SENTINELS[0].to_string()],
                vec![SENTINELS[1].to_string(), SENTINELS[2].to_string()],
                None,
            ),
            (
                vec![],
                vec!["42".to_string(), SENTINELS[2].to_string()],
                Some(42),
            ),
            (vec![], vec!["042".to_string()], None),
            (vec![], vec!["4294967296".to_string()], None),
            (vec![String::new()], vec![String::new()], None),
            (vec![], vec![], None),
        ] {
            let reject = codec::encode(&protocol::Reject {
                template_id: REJECT,
                user_msg,
                rp_code,
            })
            .unwrap();

            for mut session in handshake_sessions() {
                let error = session.reject_terminal(&reject).unwrap_err();
                let error = error
                    .context("outer handshake context")
                    .context("terminal owner");
                let chain = error.chain().map(ToString::to_string).collect::<Vec<_>>();
                let alternate = format!("{error:#}");

                assert!(is_fatal_session_error(&error));
                assert!(error.chain().any(is_handshake_rejection));
                assert_eq!(
                    failure_diagnostics(&error),
                    ("handshake_rejected", expected_code)
                );
                assert_eq!(session.state(), SessionState::Failed);
                assert_eq!(error.root_cause().to_string(), SAFE_MESSAGE);
                assert_eq!(
                    chain,
                    ["terminal owner", "outer handshake context", SAFE_MESSAGE]
                );
                assert_eq!(
                    alternate,
                    format!("terminal owner: outer handshake context: {SAFE_MESSAGE}")
                );
                for sentinel in SENTINELS {
                    assert!(!alternate.contains(sentinel));
                    assert!(chain.iter().all(|layer| !layer.contains(sentinel)));
                }
            }
        }
    }

    #[test]
    fn response_code_phase_matrix_is_explicit() {
        for (handler, terminal, expected) in [
            (vec!["0"], vec![], Some(ResponseDisposition::Processing)),
            (vec![], vec!["0"], Some(ResponseDisposition::Succeeded)),
            (
                vec!["9", "handler failed"],
                vec![],
                Some(ResponseDisposition::Failed(vec![
                    "9".to_string(),
                    "handler failed".to_string(),
                ])),
            ),
            (
                vec![],
                vec!["7", "no data"],
                Some(ResponseDisposition::Failed(vec![
                    "7".to_string(),
                    "no data".to_string(),
                ])),
            ),
            (vec!["0"], vec!["0"], None),
            (vec![], vec![], None),
        ] {
            let handler = handler.into_iter().map(str::to_string).collect::<Vec<_>>();
            let terminal = terminal.into_iter().map(str::to_string).collect::<Vec<_>>();
            let actual = classify_response_codes(&handler, &terminal);
            match expected {
                Some(expected) => assert_eq!(actual.unwrap(), expected),
                None => assert!(actual.is_err()),
            }
        }
    }

    #[test]
    fn empty_login_fields_are_rejected() {
        assert!(LoginParameters::new(
            "".to_string(),
            "test-password".to_string(),
            "test-system".to_string(),
            "FluxTrade".to_string(),
            "0.1.0".to_string(),
            Plant::Ticker,
        )
        .is_err());
    }

    #[test]
    fn each_wait_and_each_stop_has_one_fixed_text_of_its_own() {
        let detail = || "PRIVATE".to_string();
        let handshake =
            |reason| anyhow::Error::from(FatalSessionError::new(detail(), reason, None));
        let forced = LineStop::default();
        forced.forced_logout.store(true, Ordering::Release);
        forced.connected();
        let waits = [
            Refusal::LoginQuotaExhausted,
            Refusal::PlantCapReached {
                live: 0,
                residual: 3,
            },
            Refusal::SameProfilePlantLive,
            Refusal::RegistryUnavailable(detail()),
        ]
        .map(|refusal| LineState::waiting(&anyhow::Error::from(refusal)).unwrap());
        let stops = [
            Refusal::LoginRejectedLatched(detail().into()).into(),
            handshake(SessionFailureReason::ResponseCodeRejected),
            handshake(SessionFailureReason::HeartbeatIntervalMissing),
        ]
        .map(|error| LineState::stopped(&error));
        let states: Vec<_> = waits
            .into_iter()
            .chain(stops)
            .chain(forced.state())
            .map(|state| (state.kind, state.summary))
            .collect();
        assert_eq!(
            states,
            [
                (LOGIN_QUOTA, "waits for the hourly login quota"),
                (
                    SESSION_WAIT,
                    "waits: live or leftover sessions fill the session cap"
                ),
                (
                    SESSION_WAIT,
                    "waits: another session of this profile is live"
                ),
                (SESSION_WAIT, "waits: the session registry is unavailable"),
                (STOPPED, "login refused; the latch stops ORDER and PNL"),
                (STOPPED, "stopped for good: Rithmic refused the handshake"),
                (STOPPED, "stopped for good; the log has the cause"),
                (
                    FORCED_LOGOUT_OVER,
                    "is connected again after a ForcedLogout"
                ),
            ]
        );
    }

    #[test]
    fn a_wait_keeps_its_start_until_its_kind_changes_or_it_ends() {
        let line = LineStop::default();
        let since = || line.state().unwrap().since_ms;
        line.waiting(&Refusal::LoginQuotaExhausted.into());
        line.lock_state().as_mut().unwrap().since_ms = 1;
        line.waiting(&Refusal::LoginQuotaExhausted.into());
        assert_eq!(since(), 1);
        line.waiting(&Refusal::SameProfilePlantLive.into());
        assert!(since() > 1);
        line.waiting(&anyhow::anyhow!("connection reset"));
        assert!(line.state().is_none());
    }
}

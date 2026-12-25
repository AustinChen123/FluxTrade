use super::{
    config,
    ledger::{
        self, Account, AccountIdentity, AccountListEvent, AccountSummarySnapshot, FillHistoryEvent,
        FillSnapshot, InstrumentPositionSnapshot, LoginInfo, OrderHistoryEvent, OrderSnapshot,
        OrderSnapshotEvent, PnlSnapshotEvent,
    },
    session::{self, Plant},
    transport::{self, ConnectionEvent, MaintenanceGuard, RithmicConnection},
};
use anyhow::{ensure, Context, Result};
use std::{collections::HashSet, time::Duration};
use tracing::warn;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct LedgerSnapshotFailure(&'static str, &'static str, &'static str);

impl LedgerSnapshotFailure {
    pub(crate) const REQUEST_VALIDATION: Self = Self::new(
        "request_validation",
        "invalid_ledger_snapshot_request",
        "ledger snapshot request validation failed",
    );
    pub(crate) const ORDER_CONFIG: Self =
        Self::new("order_config", "order_config_failed", "ORDER config failed");
    pub(crate) const ORDER_CONNECT: Self = Self::new(
        "order_connect",
        "order_connect_failed",
        "ORDER connect failed",
    );
    pub(crate) const ORDER_HEARTBEAT: Self = Self::new(
        "order_heartbeat",
        "order_heartbeat_failed",
        "ORDER heartbeat failed",
    );
    pub(crate) const ORDER_LOGIN_INFO: Self = Self::new(
        "order_login_info",
        "order_login_info_failed",
        "ORDER login info failed",
    );
    pub(crate) const ORDER_ACCOUNT_LIST: Self = Self::new(
        "order_account_list",
        "order_account_list_failed",
        "ORDER account list failed",
    );
    pub(crate) const ORDER_SNAPSHOT: Self = Self::new(
        "order_snapshot",
        "order_snapshot_failed",
        "ORDER snapshot failed",
    );
    pub(crate) const ORDER_HISTORY: Self = Self::new(
        "order_history",
        "order_history_failed",
        "ORDER history failed",
    );
    pub(crate) const FILL_HISTORY: Self =
        Self::new("fill_history", "fill_history_failed", "fill history failed");
    pub(crate) const PNL_CONFIG: Self =
        Self::new("pnl_config", "pnl_config_failed", "PNL config failed");
    pub(crate) const PNL_CONNECT: Self =
        Self::new("pnl_connect", "pnl_connect_failed", "PNL connect failed");
    pub(crate) const PNL_HEARTBEAT: Self = Self::new(
        "pnl_heartbeat",
        "pnl_heartbeat_failed",
        "PNL heartbeat failed",
    );
    pub(crate) const PNL_REQUEST: Self =
        Self::new("pnl_request", "pnl_request_failed", "PNL request failed");
    pub(crate) const PNL_SNAPSHOT: Self =
        Self::new("pnl_snapshot", "pnl_snapshot_failed", "PNL snapshot failed");

    pub(crate) const fn new(stage: &'static str, code: &'static str, cause: &'static str) -> Self {
        Self(stage, code, cause)
    }

    pub(crate) fn safe_fields(self) -> [&'static str; 3] {
        [self.0, self.1, self.2]
    }
}

impl std::fmt::Display for LedgerSnapshotFailure {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(self.safe_fields()[2])
    }
}

#[derive(Debug, thiserror::Error)]
#[error("{source}")]
struct RetryableLedgerFailure {
    #[source]
    source: anyhow::Error,
}

pub(crate) fn mark_retryable_ledger(error: anyhow::Error) -> anyhow::Error {
    RetryableLedgerFailure { source: error }.into()
}

pub(crate) fn is_retryable_snapshot_error(error: &anyhow::Error) -> bool {
    transport::is_retryable_connection_error(error)
        || error
            .chain()
            .any(|source| source.downcast_ref::<RetryableLedgerFailure>().is_some())
}

#[allow(dead_code)]
pub(crate) fn connect_diagnostics(
    failure: LedgerSnapshotFailure,
    error: &anyhow::Error,
) -> (&'static str, &'static str) {
    if failure != LedgerSnapshotFailure::ORDER_CONNECT
        && failure != LedgerSnapshotFailure::PNL_CONNECT
    {
        return ("unclassified", "unclassified");
    }
    (
        transport::connect_phase(error),
        transport::connect_failure_kind(error),
    )
}

#[allow(dead_code)]
pub(crate) fn session_failure_diagnostics(
    failure: LedgerSnapshotFailure,
    error: &anyhow::Error,
) -> (&'static str, Option<u32>) {
    if failure != LedgerSnapshotFailure::ORDER_CONNECT
        && failure != LedgerSnapshotFailure::PNL_CONNECT
    {
        return ("unclassified", None);
    }
    session::failure_diagnostics(error)
}

#[cfg(test)]
#[allow(dead_code)]
pub(crate) async fn scripted_connect_failure(failure: LedgerSnapshotFailure) -> anyhow::Error {
    use super::{codec, protocol, session::LoginParameters};
    use futures_util::{SinkExt, StreamExt};
    use tokio::net::TcpListener;
    use tokio_tungstenite::{accept_async, tungstenite::protocol::Message};

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let mut socket = accept_async(stream).await.unwrap();
        assert!(matches!(
            socket.next().await.unwrap().unwrap(),
            Message::Binary(_)
        ));
        socket
            .send(Message::Binary(
                codec::encode(&protocol::Reject {
                    template_id: 75,
                    user_msg: vec!["secret-user-text".to_string()],
                    rp_code: vec!["secret-provider-code".to_string()],
                })
                .unwrap()
                .into(),
            ))
            .await
            .unwrap();
    });

    let (registry, profile) = transport::tests::fresh_test_registry();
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
    let error = match transport::connect(&url, login, Duration::from_secs(1)).await {
        Ok(_) => panic!("scripted handshake rejection must fail connection"),
        Err(error) => error.context(failure),
    };
    server.await.unwrap();
    error
}

#[cfg(test)]
#[allow(dead_code)]
pub(crate) fn scripted_login_failure(rp_code: &str) -> anyhow::Error {
    use super::{codec, protocol, session::LoginParameters};

    let (registry, profile) = transport::tests::fresh_test_registry();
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
    let mut session = super::session::RithmicSession::new(login);
    session.begin_system_info().unwrap();
    let system_info = codec::encode(&protocol::ResponseRithmicSystemInfo {
        template_id: 17,
        rp_code: vec!["0".to_string()],
        system_name: vec!["test-system".to_string()],
        ..Default::default()
    })
    .unwrap();
    session.accept_system_info(&system_info).unwrap();
    session.mark_reconnected().unwrap();
    session.begin_login().unwrap();
    let response = codec::encode(&protocol::ResponseLogin {
        template_id: 11,
        rp_code: vec![rp_code.to_string(), "provider-secret".to_string()],
        heartbeat_interval: Some(30.0),
        ..Default::default()
    })
    .unwrap();
    session
        .accept_login(&response)
        .unwrap_err()
        .context("nested caller context")
}

#[cfg(test)]
#[allow(dead_code)]
pub(crate) fn mark_test_retryable_snapshot_error(error: anyhow::Error) -> anyhow::Error {
    mark_retryable_ledger(error)
}

trait FlattenTimeout<T> {
    fn flatten_timeout(self, message: impl std::fmt::Display + Send + Sync + 'static) -> Result<T>;
}

impl<T> FlattenTimeout<T> for std::result::Result<Result<T>, tokio::time::error::Elapsed> {
    fn flatten_timeout(self, message: impl std::fmt::Display + Send + Sync + 'static) -> Result<T> {
        match self {
            Ok(inner) => inner,
            Err(error) => Err(mark_retryable_ledger(
                anyhow::Error::new(error).context(message),
            )),
        }
    }
}

const RESPONSE_TIMEOUT: Duration = Duration::from_secs(10);
pub(crate) const SNAPSHOT_TIMEOUT: Duration = Duration::from_secs(30);
const HISTORY_TIMEOUT: Duration = Duration::from_secs(120);
const LOGIN_INFO_KEY: &str = "fluxtrade-ledger-login";
const ACCOUNT_LIST_KEY: &str = "fluxtrade-ledger-accounts";
const ORDER_SNAPSHOT_KEY: &str = "fluxtrade-ledger-orders";
const FILL_HISTORY_KEY: &str = "fluxtrade-ledger-fills";
pub(crate) const PNL_SNAPSHOT_KEY: &str = "fluxtrade-ledger-pnl";
const FILL_HISTORY_LIMIT: usize = 10_000;
const ORDER_SNAPSHOT_MAX_ATTEMPTS: usize = 3;

#[derive(Debug)]
pub(crate) struct RecoveryQuery<'a> {
    pub(crate) basket_ids: &'a [String],
    pub(crate) fill_start_index: i32,
    pub(crate) fill_finish_index: i32,
}

pub(crate) struct FillWindow {
    pub(crate) start_index: i32,
    pub(crate) finish_index: i32,
}

#[derive(Debug)]
/// ORDER and PNL snapshots are complete individually but not atomic across plants.
pub(crate) struct RemoteLedgerSnapshot {
    pub(crate) account: Account,
    pub(crate) orders: Vec<OrderSnapshot>,
    // The binary exposes the basic snapshot CLI; recovery history is consumed
    // by the PyO3 library built from the same source module.
    #[allow(dead_code)]
    pub(crate) order_history: Vec<OrderSnapshot>,
    #[allow(dead_code)]
    pub(crate) fills: Vec<FillSnapshot>,
    pub(crate) positions: Vec<InstrumentPositionSnapshot>,
    pub(crate) account_summary: Option<AccountSummarySnapshot>,
}

pub(crate) async fn run(profile: &str, account_id: Option<&str>) -> Result<RemoteLedgerSnapshot> {
    run_with_recovery(profile, account_id, None).await
}

pub(crate) async fn run_with_recovery(
    profile: &str,
    account_id: Option<&str>,
    recovery: Option<RecoveryQuery<'_>>,
) -> Result<RemoteLedgerSnapshot> {
    run_with_recovery_guarded(
        profile,
        account_id,
        recovery,
        transport::maintenance_guard(),
    )
    .await
}

pub(crate) type OrderStage = (
    Account,
    Vec<OrderSnapshot>,
    Vec<OrderSnapshot>,
    Vec<FillSnapshot>,
);

/// The reply a stage read waits for, so a shared ORDER line can tell solicited rows from live updates.
#[derive(Clone, Copy)]
pub(crate) enum StageRead {
    Plain,
    Orders,
    History,
}

/// The ORDER line a stage runs on: a quiet ledger connection or the order runtime's own line.
pub(crate) trait OrderLine {
    async fn stage_send(&mut self, payload: Vec<u8>) -> Result<()>;
    async fn stage_next(&mut self, read: StageRead) -> Result<Vec<u8>>;
    /// R2 on a shared line: a live update for the account arrived during the last Orders read.
    fn take_live_update(&mut self) -> bool {
        false
    }
}

impl OrderLine for RithmicConnection {
    async fn stage_send(&mut self, payload: Vec<u8>) -> Result<()> {
        self.send_payload(payload).await
    }

    async fn stage_next(&mut self, _read: StageRead) -> Result<Vec<u8>> {
        next_payload(self).await
    }
}

/// D11-D2: the ORDER half of a snapshot on a line the caller holds, validated as the full path.
pub(crate) async fn order_snapshot(
    line: &mut impl OrderLine,
    account_id: Option<&str>,
    recovery: Option<RecoveryQuery<'_>>,
) -> Result<OrderStage> {
    let account_id = validate_request(account_id, recovery.as_ref())?;
    order_stage(line, account_id, recovery).await
}

pub(crate) async fn order_stage(
    order_connection: &mut impl OrderLine,
    account_id: Option<&str>,
    recovery: Option<RecoveryQuery<'_>>,
) -> Result<OrderStage> {
    let account = discover_order_account(order_connection, account_id).await?;

    let orders = request_stable_order_snapshot(order_connection, &account.identity)
        .await
        .context(LedgerSnapshotFailure::ORDER_SNAPSHOT)?;
    let (order_history, fills) = if let Some(recovery) = recovery {
        let mut order_history = Vec::new();
        for (index, basket_id) in recovery.basket_ids.iter().enumerate() {
            let request_key = format!("fluxtrade-ledger-order-history-{index}");
            order_connection
                .stage_send(
                    ledger::show_order_history_request(&request_key, &account.identity, basket_id)
                        .context(LedgerSnapshotFailure::ORDER_HISTORY)?,
                )
                .await
                .context(LedgerSnapshotFailure::ORDER_HISTORY)?;
            let mut history = tokio::time::timeout(
                HISTORY_TIMEOUT,
                collect_order_history(order_connection, &account.identity, basket_id, &request_key),
            )
            .await
            .flatten_timeout(format!(
                "Rithmic order history timed out for basket {basket_id}"
            ))
            .context(LedgerSnapshotFailure::ORDER_HISTORY)?;
            order_history.append(&mut history);
        }

        order_connection
            .stage_send(
                ledger::show_fill_history_request(
                    FILL_HISTORY_KEY,
                    &account.identity,
                    recovery.fill_start_index,
                    recovery.fill_finish_index,
                    FILL_HISTORY_LIMIT as i32,
                )
                .context(LedgerSnapshotFailure::FILL_HISTORY)?,
            )
            .await
            .context(LedgerSnapshotFailure::FILL_HISTORY)?;
        let (fills, fill_record_count) = tokio::time::timeout(
            HISTORY_TIMEOUT,
            collect_fills(order_connection, &account.identity),
        )
        .await
        .flatten_timeout("Rithmic fill history timed out")
        .context(LedgerSnapshotFailure::FILL_HISTORY)?;
        if fill_record_count >= FILL_HISTORY_LIMIT {
            return Err(anyhow::anyhow!(
                "Rithmic fill history reached the record limit"
            ))
            .context(LedgerSnapshotFailure::FILL_HISTORY);
        }
        (order_history, fills)
    } else {
        (Vec::new(), Vec::new())
    };
    Ok((account, orders, order_history, fills))
}

async fn run_with_recovery_guarded(
    profile: &str,
    account_id: Option<&str>,
    recovery: Option<RecoveryQuery<'_>>,
    maintenance_active: MaintenanceGuard,
) -> Result<RemoteLedgerSnapshot> {
    let account_id = validate_request(account_id, recovery.as_ref())?;

    let order_runtime =
        config::load(profile, Plant::Order).context(LedgerSnapshotFailure::ORDER_CONFIG)?;
    let mut order_connection = transport::connect_with_maintenance_guard(
        &order_runtime.url,
        order_runtime.login,
        RESPONSE_TIMEOUT,
        maintenance_active.clone(),
    )
    .await
    .context(LedgerSnapshotFailure::ORDER_CONNECT)?;
    let order_stage = async {
        wait_for_heartbeat(&mut order_connection, "ORDER")
            .await
            .context(LedgerSnapshotFailure::ORDER_HEARTBEAT)?;
        order_stage(&mut order_connection, account_id, recovery).await
    }
    .await;
    hand_off_logout(order_connection).await;
    let (account, orders, order_history, fills) = order_stage?;

    let pnl_runtime =
        config::load(profile, Plant::Pnl).context(LedgerSnapshotFailure::PNL_CONFIG)?;
    let mut pnl_connection = transport::connect_with_maintenance_guard(
        &pnl_runtime.url,
        pnl_runtime.login,
        RESPONSE_TIMEOUT,
        maintenance_active,
    )
    .await
    .context(LedgerSnapshotFailure::PNL_CONNECT)?;
    let pnl_stage = async {
        wait_for_heartbeat(&mut pnl_connection, "PNL")
            .await
            .context(LedgerSnapshotFailure::PNL_HEARTBEAT)?;
        pnl_stage(&mut pnl_connection, &account.identity).await
    }
    .await;
    hand_off_logout(pnl_connection).await;
    let (positions, account_summary) = pnl_stage?;

    Ok(RemoteLedgerSnapshot {
        account,
        orders,
        order_history,
        fills,
        positions,
        account_summary,
    })
}

/// D11-D1: one snapshot on ORDER and PNL connections the caller holds, each already past its
/// login heartbeat confirmation. Never logs either out; the caller keeps both on success or error.
#[allow(dead_code)]
pub(crate) async fn snapshot_on_connections(
    order_connection: &mut RithmicConnection,
    pnl_connection: &mut RithmicConnection,
    account_id: Option<&str>,
    recovery: Option<RecoveryQuery<'_>>,
) -> Result<RemoteLedgerSnapshot> {
    let (account, orders, order_history, fills) =
        order_snapshot(order_connection, account_id, recovery).await?;
    let (positions, account_summary) = pnl_stage(pnl_connection, &account.identity).await?;
    Ok(RemoteLedgerSnapshot {
        account,
        orders,
        order_history,
        fills,
        positions,
        account_summary,
    })
}

fn validate_request<'a>(
    account_id: Option<&'a str>,
    recovery: Option<&RecoveryQuery<'_>>,
) -> Result<Option<&'a str>> {
    let account_id =
        normalize_account_id(account_id).context(LedgerSnapshotFailure::REQUEST_VALIDATION)?;
    if let Some(recovery) = recovery {
        validate_recovery_query(recovery).context(LedgerSnapshotFailure::REQUEST_VALIDATION)?;
    }
    Ok(account_id)
}

async fn pnl_stage(
    pnl_connection: &mut RithmicConnection,
    account: &AccountIdentity,
) -> Result<(
    Vec<InstrumentPositionSnapshot>,
    Option<AccountSummarySnapshot>,
)> {
    pnl_connection
        .send_payload(
            ledger::pnl_position_snapshot_request(PNL_SNAPSHOT_KEY, account)
                .context(LedgerSnapshotFailure::PNL_REQUEST)?,
        )
        .await
        .context(LedgerSnapshotFailure::PNL_REQUEST)?;
    tokio::time::timeout(SNAPSHOT_TIMEOUT, collect_pnl(pnl_connection, account))
        .await
        .flatten_timeout("Rithmic PnL snapshot timed out")
        .context(LedgerSnapshotFailure::PNL_SNAPSHOT)
}

/// G-2, Q2=B: every exit after the ORDER or PNL connect writes RequestLogout and hands the
/// ResponseLogout wait to the logout finisher; without a finisher the entry stays residual.
/// Never waits for ResponseLogout here.
async fn hand_off_logout(connection: RithmicConnection) {
    let logging_out = connection.send_logout(transport::LOGOUT_BUDGET).await;
    if let Some(finisher) = super::logout_finisher::global() {
        finisher.spawn_tracked(async move {
            logging_out.finish().await;
        });
    }
}

fn validate_recovery_query(query: &RecoveryQuery<'_>) -> Result<()> {
    ensure!(
        !query.basket_ids.is_empty(),
        "Rithmic recovery requires at least one basket ID"
    );
    let mut unique = HashSet::new();
    for basket_id in query.basket_ids {
        ensure!(
            !basket_id.trim().is_empty(),
            "Rithmic recovery basket ID must not be empty"
        );
        ensure!(
            unique.insert(basket_id),
            "duplicate Rithmic recovery basket ID"
        );
    }
    ensure!(
        query.fill_start_index >= 0 && query.fill_finish_index >= query.fill_start_index,
        "invalid Rithmic recovery fill-history window"
    );
    Ok(())
}

pub(crate) fn normalize_account_id(account_id: Option<&str>) -> Result<Option<&str>> {
    account_id
        .map(|account_id| {
            let account_id = account_id.trim();
            ensure!(
                !account_id.is_empty(),
                "Rithmic ledger account ID must not be empty"
            );
            Ok(account_id)
        })
        .transpose()
}

pub(crate) async fn wait_for_heartbeat(
    connection: &mut RithmicConnection,
    plant: &str,
) -> Result<()> {
    let event = match tokio::time::timeout(RESPONSE_TIMEOUT, connection.next_event()).await {
        Ok(event) => event?,
        Err(error) => {
            return Err(mark_retryable_ledger(
                anyhow::Error::new(error).context(format!("Rithmic {plant} heartbeat timed out")),
            ));
        }
    };
    ensure!(
        event == ConnectionEvent::HeartbeatConfirmed,
        "Rithmic {plant} payload arrived before heartbeat confirmation"
    );
    Ok(())
}

pub(crate) async fn next_payload(connection: &mut RithmicConnection) -> Result<Vec<u8>> {
    loop {
        match connection.next_event().await? {
            ConnectionEvent::HeartbeatConfirmed => {}
            ConnectionEvent::Payload(payload) => return Ok(payload),
        }
    }
}

pub(crate) async fn discover_order_account(
    connection: &mut impl OrderLine,
    account_id: Option<&str>,
) -> Result<Account> {
    discover_order_account_with_login(connection, account_id)
        .await
        .map(|(account, _)| account)
}

pub(crate) async fn discover_order_account_with_login(
    connection: &mut impl OrderLine,
    account_id: Option<&str>,
) -> Result<(Account, LoginInfo)> {
    connection
        .stage_send(
            ledger::login_info_request(LOGIN_INFO_KEY)
                .context(LedgerSnapshotFailure::ORDER_LOGIN_INFO)?,
        )
        .await
        .context(LedgerSnapshotFailure::ORDER_LOGIN_INFO)?;
    let login_info = tokio::time::timeout(SNAPSHOT_TIMEOUT, async {
        let payload = connection.stage_next(StageRead::Plain).await?;
        ledger::decode_login_info(&payload, LOGIN_INFO_KEY)
    })
    .await
    .flatten_timeout("Rithmic login-info snapshot timed out")
    .context(LedgerSnapshotFailure::ORDER_LOGIN_INFO)?;
    super::login_ledger::server_limits(
        "order",
        login_info.tp_max_session_count,
        login_info.op_max_session_count,
    );

    connection
        .stage_send(
            ledger::account_list_request(ACCOUNT_LIST_KEY, &login_info)
                .context(LedgerSnapshotFailure::ORDER_ACCOUNT_LIST)?,
        )
        .await
        .context(LedgerSnapshotFailure::ORDER_ACCOUNT_LIST)?;
    let account = tokio::time::timeout(
        SNAPSHOT_TIMEOUT,
        collect_account(connection, &login_info, account_id),
    )
    .await
    .flatten_timeout("Rithmic account-list snapshot timed out")
    .context(LedgerSnapshotFailure::ORDER_ACCOUNT_LIST)?;
    Ok((account, login_info))
}

async fn collect_account(
    connection: &mut impl OrderLine,
    login_info: &LoginInfo,
    requested_account_id: Option<&str>,
) -> Result<Account> {
    let mut selected = None;
    loop {
        let payload = connection.stage_next(StageRead::Plain).await?;
        if accept_account_event(
            &mut selected,
            ledger::decode_account_list_event(&payload, ACCOUNT_LIST_KEY)?,
            login_info,
            requested_account_id,
        )? {
            return selected.context("Rithmic ledger account was not found");
        }
    }
}

async fn collect_orders(
    connection: &mut impl OrderLine,
    account: &AccountIdentity,
    request_key: &str,
) -> Result<(Vec<OrderSnapshot>, bool)> {
    let mut orders = Vec::new();
    let mut basket_ids = HashSet::new();
    let mut orders_351 = Vec::new();
    let mut basket_ids_351 = HashSet::new();
    let mut interleaved_notification = false;
    loop {
        let payload = connection.stage_next(StageRead::Orders).await?;
        let event = ledger::decode_order_snapshot_event(&payload, request_key, account)?;
        let (rows, ids) = if ledger::is_rithmic_order_notification(&payload)? {
            (&mut orders_351, &mut basket_ids_351)
        } else {
            (&mut orders, &mut basket_ids)
        };
        if accept_order_event(rows, ids, &mut interleaved_notification, event)? {
            orders.extend(
                orders_351
                    .into_iter()
                    .filter(|order| !basket_ids.contains(&order.basket_id)),
            );
            return Ok((orders, interleaved_notification));
        }
    }
}

async fn request_stable_order_snapshot(
    connection: &mut impl OrderLine,
    account: &AccountIdentity,
) -> Result<Vec<OrderSnapshot>> {
    for attempt in 1..=ORDER_SNAPSHOT_MAX_ATTEMPTS {
        let request_key = format!("{ORDER_SNAPSHOT_KEY}-{attempt}");
        connection
            .stage_send(ledger::show_orders_request(&request_key, account)?)
            .await?;
        let (mut orders, interleaved_notification) = tokio::time::timeout(
            SNAPSHOT_TIMEOUT,
            collect_orders(connection, account, &request_key),
        )
        .await
        .flatten_timeout("Rithmic order snapshot timed out")?;
        orders.sort_by(|left, right| left.basket_id.cmp(&right.basket_id));
        let live_update = connection.take_live_update();
        if order_snapshot_attempt_is_authoritative(interleaved_notification || live_update) {
            return Ok(orders);
        }
        warn!(
            attempt,
            "Rithmic order snapshot received a concurrent live notification; retrying"
        );
    }
    anyhow::bail!(
        "Rithmic order snapshot remained concurrent across {ORDER_SNAPSHOT_MAX_ATTEMPTS} attempts"
    )
}

fn order_snapshot_attempt_is_authoritative(interleaved_notification: bool) -> bool {
    !interleaved_notification
}

async fn collect_order_history(
    connection: &mut impl OrderLine,
    account: &AccountIdentity,
    basket_id: &str,
    request_key: &str,
) -> Result<Vec<OrderSnapshot>> {
    let mut history = Vec::new();
    let mut terminal_notification = None;
    loop {
        let payload = connection.stage_next(StageRead::History).await?;
        if accept_order_history_event(
            &mut history,
            &mut terminal_notification,
            ledger::decode_order_history_event(&payload, request_key, account, basket_id)?,
        )? {
            return Ok(history);
        }
    }
}

fn accept_order_history_event(
    history: &mut Vec<OrderSnapshot>,
    terminal_notification: &mut Option<String>,
    event: OrderHistoryEvent,
) -> Result<bool> {
    match event {
        OrderHistoryEvent::Notification(order) => history.push(*order),
        OrderHistoryEvent::NonStateChange | OrderHistoryEvent::Supplemental => {}
        OrderHistoryEvent::TerminalSupplemental(notification) => {
            if let Some(existing) = terminal_notification.as_ref() {
                ensure!(
                    existing == &notification,
                    "conflicting Rithmic terminal order-history notifications"
                );
            } else {
                *terminal_notification = Some(notification);
            }
        }
        OrderHistoryEvent::RequestCompleted => {
            if let Some(notification) = terminal_notification.take() {
                let mut found_complete = false;
                for order in history
                    .iter_mut()
                    .filter(|order| order.notification_type.as_deref() == Some("COMPLETE"))
                {
                    found_complete = true;
                    order.notification_type = Some(notification.clone());
                }
                ensure!(
                    found_complete,
                    "Rithmic terminal order history omitted COMPLETE state"
                );
            }
            return Ok(true);
        }
    }
    Ok(false)
}

async fn collect_fills(
    connection: &mut impl OrderLine,
    account: &AccountIdentity,
) -> Result<(Vec<FillSnapshot>, usize)> {
    let mut fills: Vec<FillSnapshot> = Vec::new();
    let mut record_count = 0;
    loop {
        let payload = connection.stage_next(StageRead::Plain).await?;
        match ledger::decode_fill_history_event(&payload, FILL_HISTORY_KEY, account)? {
            FillHistoryEvent::Fill(fill) => {
                record_count += 1;
                if let Some(existing) = fills
                    .iter()
                    .find(|existing| existing.fill_id == fill.fill_id)
                {
                    ensure!(
                        existing == fill.as_ref(),
                        "conflicting Rithmic fill-history fill ID"
                    );
                    continue;
                }
                fills.push(*fill);
            }
            FillHistoryEvent::RequestCompleted => return Ok((fills, record_count)),
        }
    }
}

async fn collect_pnl(
    connection: &mut RithmicConnection,
    account: &AccountIdentity,
) -> Result<(
    Vec<InstrumentPositionSnapshot>,
    Option<AccountSummarySnapshot>,
)> {
    let mut positions = Vec::new();
    let mut instruments = HashSet::new();
    let mut account_summary = None;
    loop {
        let payload = next_payload(connection).await?;
        if accept_pnl_event(
            &mut positions,
            &mut instruments,
            &mut account_summary,
            ledger::decode_pnl_snapshot_event(&payload, PNL_SNAPSHOT_KEY, account)?,
        )? {
            return Ok((positions, account_summary));
        }
    }
}

fn accept_account_event(
    selected: &mut Option<Account>,
    event: AccountListEvent,
    login_info: &LoginInfo,
    requested_account_id: Option<&str>,
) -> Result<bool> {
    match event {
        AccountListEvent::Account(account) => {
            ensure_login_identity(&account.identity, login_info)?;
            if requested_account_id
                .is_none_or(|account_id| account.identity.account_id == account_id)
            {
                ensure!(
                    selected.is_none(),
                    "multiple Rithmic ledger accounts require --account-id"
                );
                *selected = Some(account);
            }
            Ok(false)
        }
        AccountListEvent::Completed => Ok(true),
    }
}

fn accept_order_event(
    orders: &mut Vec<OrderSnapshot>,
    basket_ids: &mut HashSet<String>,
    interleaved_notification: &mut bool,
    event: OrderSnapshotEvent,
) -> Result<bool> {
    match event {
        OrderSnapshotEvent::Snapshot(order) => {
            ensure!(
                basket_ids.insert(order.basket_id.clone()),
                "duplicate Rithmic order snapshot basket ID"
            );
            orders.push(*order);
            Ok(false)
        }
        OrderSnapshotEvent::InterleavedNotification => {
            *interleaved_notification = true;
            Ok(false)
        }
        OrderSnapshotEvent::RequestCompleted => Ok(true),
    }
}

pub(crate) fn accept_pnl_event(
    positions: &mut Vec<InstrumentPositionSnapshot>,
    instruments: &mut HashSet<(String, String)>,
    account_summary: &mut Option<AccountSummarySnapshot>,
    event: PnlSnapshotEvent,
) -> Result<bool> {
    match event {
        PnlSnapshotEvent::Instrument(position) => {
            ensure!(
                instruments.insert((position.exchange.clone(), position.symbol.clone())),
                "duplicate Rithmic instrument position snapshot"
            );
            positions.push(position);
            Ok(false)
        }
        PnlSnapshotEvent::Account(summary) => {
            ensure!(
                account_summary.replace(summary).is_none(),
                "duplicate Rithmic account summary snapshot"
            );
            Ok(false)
        }
        PnlSnapshotEvent::RequestCompleted => Ok(true),
    }
}

fn ensure_login_identity(account: &AccountIdentity, login_info: &LoginInfo) -> Result<()> {
    ensure!(
        account.fcm_id == login_info.fcm_id && account.ib_id == login_info.ib_id,
        "Rithmic account-list identity mismatch"
    );
    Ok(())
}

#[cfg(test)]
pub(crate) async fn run_with_recovery_guarded_for_test(
    profile: &str,
    account_id: Option<&str>,
    recovery: Option<RecoveryQuery<'_>>,
    maintenance_active: MaintenanceGuard,
) -> Result<RemoteLedgerSnapshot> {
    run_with_recovery_guarded(profile, account_id, recovery, maintenance_active).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal::Decimal;
    use rust_decimal_macros::dec;

    #[test]
    fn safe_failure_ledger_matches_independent_literals() {
        const EXPECTED: &str = "request_validation|invalid_ledger_snapshot_request|ledger snapshot request validation failed
order_config|order_config_failed|ORDER config failed
order_connect|order_connect_failed|ORDER connect failed
order_heartbeat|order_heartbeat_failed|ORDER heartbeat failed
order_login_info|order_login_info_failed|ORDER login info failed
order_account_list|order_account_list_failed|ORDER account list failed
order_snapshot|order_snapshot_failed|ORDER snapshot failed
order_history|order_history_failed|ORDER history failed
fill_history|fill_history_failed|fill history failed
pnl_config|pnl_config_failed|PNL config failed
pnl_connect|pnl_connect_failed|PNL connect failed
pnl_heartbeat|pnl_heartbeat_failed|PNL heartbeat failed
pnl_request|pnl_request_failed|PNL request failed
pnl_snapshot|pnl_snapshot_failed|PNL snapshot failed";
        let actual = [
            LedgerSnapshotFailure::REQUEST_VALIDATION,
            LedgerSnapshotFailure::ORDER_CONFIG,
            LedgerSnapshotFailure::ORDER_CONNECT,
            LedgerSnapshotFailure::ORDER_HEARTBEAT,
            LedgerSnapshotFailure::ORDER_LOGIN_INFO,
            LedgerSnapshotFailure::ORDER_ACCOUNT_LIST,
            LedgerSnapshotFailure::ORDER_SNAPSHOT,
            LedgerSnapshotFailure::ORDER_HISTORY,
            LedgerSnapshotFailure::FILL_HISTORY,
            LedgerSnapshotFailure::PNL_CONFIG,
            LedgerSnapshotFailure::PNL_CONNECT,
            LedgerSnapshotFailure::PNL_HEARTBEAT,
            LedgerSnapshotFailure::PNL_REQUEST,
            LedgerSnapshotFailure::PNL_SNAPSHOT,
        ];
        assert_eq!(actual.len(), 14);
        for (actual, expected) in actual.iter().zip(EXPECTED.lines()) {
            assert_eq!(actual.safe_fields().join("|"), expected);
        }
    }

    #[test]
    fn production_invocation_sites_keep_exact_stage_and_timeout_owners() {
        let production = include_str!("ledger_runtime.rs")
            .split_once("const RESPONSE_TIMEOUT")
            .unwrap()
            .1
            .split_once("#[cfg(test)]")
            .unwrap()
            .0;
        assert!(production.contains(
            "config::load(profile, Plant::Order).context(LedgerSnapshotFailure::ORDER_CONFIG)?"
        ));
        assert!(production.contains(
            "config::load(profile, Plant::Pnl).context(LedgerSnapshotFailure::PNL_CONFIG)?"
        ));
        assert_eq!(
            production
                .matches("LedgerSnapshotFailure::ORDER_LOGIN_INFO")
                .count(),
            3
        );
        assert_eq!(
            production
                .matches("LedgerSnapshotFailure::ORDER_ACCOUNT_LIST")
                .count(),
            3
        );
        assert_eq!(production.matches(".flatten_timeout(").count(), 6);
    }

    #[tokio::test]
    async fn timeout_matrix_keeps_stage_and_original_source() {
        let outer =
            tokio::time::timeout(Duration::ZERO, std::future::pending::<Result<()>>()).await;
        let error = outer
            .flatten_timeout("outer timeout")
            .context(LedgerSnapshotFailure::PNL_SNAPSHOT)
            .unwrap_err();
        assert_eq!(
            error.downcast_ref::<LedgerSnapshotFailure>(),
            Some(&LedgerSnapshotFailure::PNL_SNAPSHOT)
        );
        assert!(error.chain().any(|source| source
            .downcast_ref::<tokio::time::error::Elapsed>()
            .is_some()));
        assert!(is_retryable_snapshot_error(&error));

        let inner: std::result::Result<Result<()>, tokio::time::error::Elapsed> = Ok(Err(
            anyhow::Error::new(std::io::Error::other("inner source")),
        ));
        let error = inner
            .flatten_timeout("outer timeout")
            .context(LedgerSnapshotFailure::PNL_SNAPSHOT)
            .unwrap_err();
        assert_eq!(
            error.downcast_ref::<LedgerSnapshotFailure>(),
            Some(&LedgerSnapshotFailure::PNL_SNAPSHOT)
        );
        assert!(error.downcast_ref::<std::io::Error>().is_some());
        assert!(!is_retryable_snapshot_error(&error));
    }

    fn login_info() -> LoginInfo {
        LoginInfo {
            fcm_id: "FCM".to_string(),
            ib_id: "IB".to_string(),
            user_type: ledger::UserType::Trader,
            tp_max_session_count: None,
            op_max_session_count: None,
        }
    }

    fn identity(fcm_id: &str, ib_id: &str) -> AccountIdentity {
        AccountIdentity {
            fcm_id: fcm_id.to_string(),
            ib_id: ib_id.to_string(),
            account_id: "ACCOUNT".to_string(),
        }
    }

    fn account() -> Account {
        Account {
            identity: identity("FCM", "IB"),
            name: None,
            currency: None,
        }
    }

    fn order() -> OrderSnapshot {
        OrderSnapshot {
            account: identity("FCM", "IB"),
            client_order_id: None,
            window_name: None,
            originator_window_name: None,
            basket_id: "BASKET".to_string(),
            original_basket_id: None,
            linked_basket_ids: None,
            exchange_order_id: None,
            exchange: "CME".to_string(),
            symbol: "NQU6".to_string(),
            status: "OPEN".to_string(),
            notification_type: Some("STATUS".to_string()),
            completion_reason: None,
            report_text: None,
            transaction_type: ledger::TransactionType::Buy,
            quantity: Decimal::ONE,
            price: Some(dec!(20000.25)),
            trigger_price: None,
            price_type: Some("limit".to_string()),
            bracket_type: None,
            filled_quantity: None,
            unfilled_quantity: Some(Decimal::ONE),
            average_fill_price: None,
            timestamp_ms: None,
        }
    }

    fn position() -> InstrumentPositionSnapshot {
        InstrumentPositionSnapshot {
            account: identity("FCM", "IB"),
            exchange: "CME".to_string(),
            symbol: "NQU6".to_string(),
            net_quantity: 1,
            average_open_fill_price: Some(Decimal::ONE),
            open_pnl: None,
            day_pnl: None,
            timestamp_ms: None,
        }
    }

    fn summary() -> AccountSummarySnapshot {
        AccountSummarySnapshot {
            account: identity("FCM", "IB"),
            account_balance: Some(Decimal::ONE),
            cash_on_hand: None,
            available_buying_power: None,
            day_pnl: None,
            net_quantity: Some(1),
            timestamp_ms: None,
        }
    }

    #[test]
    fn account_identity_matrix_fails_closed() {
        let login = login_info();
        for (fcm_id, ib_id, accepted) in [
            ("FCM", "IB", true),
            ("OTHER", "IB", false),
            ("FCM", "OTHER", false),
            ("OTHER", "OTHER", false),
        ] {
            assert_eq!(
                ensure_login_identity(&identity(fcm_id, ib_id), &login).is_ok(),
                accepted
            );
        }
    }

    #[test]
    fn optional_account_id_matrix_is_explicit() {
        assert_eq!(normalize_account_id(None).unwrap(), None);
        assert_eq!(
            normalize_account_id(Some(" ACCOUNT ")).unwrap(),
            Some("ACCOUNT")
        );
        assert!(normalize_account_id(Some("")).is_err());
        assert!(normalize_account_id(Some("  ")).is_err());
    }

    #[test]
    fn recovery_query_matrix_rejects_empty_duplicate_and_invalid_windows() {
        let valid = vec!["BASKET-1".to_string(), "BASKET-2".to_string()];
        let empty: Vec<String> = Vec::new();
        let duplicate = vec!["BASKET-1".to_string(), "BASKET-1".to_string()];
        let blank = vec![" ".to_string()];
        for (basket_ids, start, finish, succeeds) in [
            (valid.as_slice(), 0, 0, true),
            (valid.as_slice(), 1, 2, true),
            (empty.as_slice(), 1, 2, false),
            (duplicate.as_slice(), 1, 2, false),
            (blank.as_slice(), 1, 2, false),
            (valid.as_slice(), -1, 2, false),
            (valid.as_slice(), 2, 1, false),
        ] {
            assert_eq!(
                validate_recovery_query(&RecoveryQuery {
                    basket_ids,
                    fill_start_index: start,
                    fill_finish_index: finish,
                })
                .is_ok(),
                succeeds
            );
        }
    }

    #[test]
    fn account_collection_requires_completion_and_rejects_duplicate_selection() {
        let mut selected = None;
        assert!(!accept_account_event(
            &mut selected,
            AccountListEvent::Account(account()),
            &login_info(),
            Some("ACCOUNT"),
        )
        .unwrap());
        assert!(accept_account_event(
            &mut selected,
            AccountListEvent::Completed,
            &login_info(),
            Some("ACCOUNT"),
        )
        .unwrap());
        assert!(accept_account_event(
            &mut selected,
            AccountListEvent::Account(account()),
            &login_info(),
            Some("ACCOUNT"),
        )
        .is_err());

        let mut inferred = None;
        assert!(!accept_account_event(
            &mut inferred,
            AccountListEvent::Account(account()),
            &login_info(),
            None,
        )
        .unwrap());
        assert!(accept_account_event(
            &mut inferred,
            AccountListEvent::Account(account()),
            &login_info(),
            None,
        )
        .is_err());
    }

    #[test]
    fn order_collection_requires_completion_and_rejects_duplicate_baskets() {
        let mut orders = Vec::new();
        let mut basket_ids = HashSet::new();
        let mut interleaved_notification = false;
        assert!(!accept_order_event(
            &mut orders,
            &mut basket_ids,
            &mut interleaved_notification,
            OrderSnapshotEvent::Snapshot(Box::new(order())),
        )
        .unwrap());
        assert!(!accept_order_event(
            &mut orders,
            &mut basket_ids,
            &mut interleaved_notification,
            OrderSnapshotEvent::InterleavedNotification,
        )
        .unwrap());
        assert!(interleaved_notification);
        assert!(accept_order_event(
            &mut orders,
            &mut basket_ids,
            &mut interleaved_notification,
            OrderSnapshotEvent::RequestCompleted,
        )
        .unwrap());
        assert!(accept_order_event(
            &mut orders,
            &mut basket_ids,
            &mut interleaved_notification,
            OrderSnapshotEvent::Snapshot(Box::new(order())),
        )
        .is_err());
    }

    #[test]
    fn order_snapshot_authority_requires_a_quiet_collection_window() {
        struct Untouched;
        impl OrderLine for Untouched {
            async fn stage_send(&mut self, _: Vec<u8>) -> Result<()> {
                panic!("refused before any write")
            }
            async fn stage_next(&mut self, _: StageRead) -> Result<Vec<u8>> {
                panic!("refused before any read")
            }
        }
        let empty = RecoveryQuery {
            basket_ids: &[],
            fill_start_index: 1,
            fill_finish_index: 2,
        };
        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        let refused = runtime.block_on(order_snapshot(&mut Untouched, None, Some(empty)));
        assert!(refused.is_err());

        for (interleaved, expected) in [(false, true), (true, false)] {
            assert_eq!(
                order_snapshot_attempt_is_authoritative(interleaved),
                expected,
            );
        }
    }

    #[test]
    fn terminal_order_history_merge_is_order_independent() {
        for (terminal, terminal_first) in [
            ("CANCEL", false),
            ("CANCEL", true),
            ("REJECT", false),
            ("REJECT", true),
        ] {
            let mut history = Vec::new();
            let mut terminal_notification = None;
            let mut complete = order();
            complete.status = "COMPLETE".to_string();
            complete.notification_type = Some("COMPLETE".to_string());

            let mut events = vec![
                OrderHistoryEvent::Notification(Box::new(complete)),
                OrderHistoryEvent::TerminalSupplemental(terminal.to_string()),
            ];
            if terminal_first {
                events.reverse();
            }
            for event in events {
                assert!(!accept_order_history_event(
                    &mut history,
                    &mut terminal_notification,
                    event,
                )
                .unwrap());
            }
            assert!(accept_order_history_event(
                &mut history,
                &mut terminal_notification,
                OrderHistoryEvent::RequestCompleted,
            )
            .unwrap());
            assert_eq!(history[0].notification_type.as_deref(), Some(terminal));
        }
    }

    #[test]
    fn terminal_order_history_ambiguity_fails_closed() {
        let mut history = Vec::new();
        let mut terminal_notification = None;
        assert!(!accept_order_history_event(
            &mut history,
            &mut terminal_notification,
            OrderHistoryEvent::TerminalSupplemental("CANCEL".to_string()),
        )
        .unwrap());
        assert!(!accept_order_history_event(
            &mut history,
            &mut terminal_notification,
            OrderHistoryEvent::TerminalSupplemental("CANCEL".to_string()),
        )
        .unwrap());
        assert!(accept_order_history_event(
            &mut history,
            &mut terminal_notification,
            OrderHistoryEvent::TerminalSupplemental("REJECT".to_string()),
        )
        .is_err());

        let mut missing_complete_history = vec![order()];
        let mut cancel = Some("CANCEL".to_string());
        assert!(accept_order_history_event(
            &mut missing_complete_history,
            &mut cancel,
            OrderHistoryEvent::RequestCompleted,
        )
        .is_err());

        let mut first = order();
        first.notification_type = Some("COMPLETE".to_string());
        let mut second = order();
        second.notification_type = Some("COMPLETE".to_string());
        let mut multiple_complete_history = vec![first, second];
        let mut cancel = Some("CANCEL".to_string());
        assert!(accept_order_history_event(
            &mut multiple_complete_history,
            &mut cancel,
            OrderHistoryEvent::RequestCompleted,
        )
        .unwrap());
        assert!(multiple_complete_history
            .iter()
            .all(|order| order.notification_type.as_deref() == Some("CANCEL")));
    }

    #[test]
    fn pnl_collection_requires_completion_and_rejects_duplicate_rows() {
        let mut positions = Vec::new();
        let mut instruments = HashSet::new();
        let mut account_summary = None;
        assert!(!accept_pnl_event(
            &mut positions,
            &mut instruments,
            &mut account_summary,
            PnlSnapshotEvent::Instrument(position()),
        )
        .unwrap());
        assert!(!accept_pnl_event(
            &mut positions,
            &mut instruments,
            &mut account_summary,
            PnlSnapshotEvent::Account(summary()),
        )
        .unwrap());
        assert!(accept_pnl_event(
            &mut positions,
            &mut instruments,
            &mut account_summary,
            PnlSnapshotEvent::RequestCompleted,
        )
        .unwrap());
        assert!(accept_pnl_event(
            &mut positions,
            &mut instruments,
            &mut account_summary,
            PnlSnapshotEvent::Instrument(position()),
        )
        .is_err());
        assert!(accept_pnl_event(
            &mut positions,
            &mut HashSet::new(),
            &mut account_summary,
            PnlSnapshotEvent::Account(summary()),
        )
        .is_err());
    }

    mod held {
        use super::super::super::{codec, protocol};
        use super::*;
        use futures_util::{SinkExt, StreamExt};
        use tokio::net::{TcpListener, TcpStream};
        use tokio_tungstenite::{tungstenite::Message, WebSocketStream};

        type Socket = WebSocketStream<TcpStream>;

        async fn expect_request(socket: &mut Socket, template_id: i32) {
            loop {
                let message = tokio::time::timeout(Duration::from_secs(3), socket.next())
                    .await
                    .expect("client frame within 3 s")
                    .unwrap()
                    .unwrap();
                if let Message::Ping(bytes) = message {
                    socket.send(Message::Pong(bytes)).await.unwrap();
                    continue;
                }
                return transport::tests::assert_template(message, template_id);
            }
        }

        async fn reply(socket: &mut Socket, payload: Vec<u8>) {
            socket.send(Message::Binary(payload.into())).await.unwrap();
        }

        /// Login, then the heartbeat confirmation the client waits for after connect.
        async fn serve_login(listener: &TcpListener) -> Socket {
            let mut socket = transport::tests::serve_handshake(listener, 30.0).await;
            transport::tests::send_heartbeat_response(&mut socket).await;
            socket
        }

        async fn serve_order_snapshot(socket: &mut Socket, live_351: bool) {
            expect_request(socket, 300).await;
            let login_info = protocol::ResponseLoginInfo {
                template_id: 301,
                user_msg: vec![LOGIN_INFO_KEY.into()],
                rp_code: vec!["0".into()],
                fcm_id: Some("FCM".into()),
                ib_id: Some("IB".into()),
                user_type: Some(3),
                ..Default::default()
            };
            reply(socket, codec::encode(&login_info).unwrap()).await;
            expect_request(socket, 302).await;
            let account = protocol::ResponseAccountList {
                template_id: 303,
                user_msg: vec![ACCOUNT_LIST_KEY.into()],
                rq_handler_rp_code: vec!["0".into()],
                fcm_id: Some("FCM".into()),
                ib_id: Some("IB".into()),
                account_id: Some("ACCOUNT".into()),
                ..Default::default()
            };
            reply(socket, codec::encode(&account).unwrap()).await;
            let completed = protocol::ResponseAccountList {
                template_id: 303,
                user_msg: vec![ACCOUNT_LIST_KEY.into()],
                rp_code: vec!["0".into()],
                ..Default::default()
            };
            reply(socket, codec::encode(&completed).unwrap()).await;
            // A live 351 inside attempt 1 makes it non-authoritative, so attempt 2 must follow.
            for attempt in 1..=1 + usize::from(live_351) {
                expect_request(socket, 320).await;
                if live_351 && attempt == 1 {
                    let live = protocol::RithmicOrderNotification {
                        template_id: 351,
                        fcm_id: Some("FCM".into()),
                        ib_id: Some("IB".into()),
                        account_id: Some("ACCOUNT".into()),
                        ..Default::default()
                    };
                    reply(socket, codec::encode(&live).unwrap()).await;
                }
                let orders = protocol::ResponseShowOrders {
                    template_id: 321,
                    user_msg: vec![format!("{ORDER_SNAPSHOT_KEY}-{attempt}")],
                    rp_code: vec!["7".into(), "no data".into()],
                    ..Default::default()
                };
                reply(socket, codec::encode(&orders).unwrap()).await;
            }
        }

        async fn serve_pnl_snapshot(socket: &mut Socket, rp_code: &[&str]) {
            expect_request(socket, 402).await;
            let pnl = protocol::ResponsePnLPositionSnapshot {
                template_id: 403,
                user_msg: vec![PNL_SNAPSHOT_KEY.into()],
                rp_code: rp_code.iter().map(|code| code.to_string()).collect(),
                ..Default::default()
            };
            reply(socket, codec::encode(&pnl).unwrap()).await;
        }

        async fn connect_held(profile: &str, plant: Plant) -> RithmicConnection {
            let runtime = config::load(profile, plant).unwrap();
            let mut connection = transport::connect(&runtime.url, runtime.login, RESPONSE_TIMEOUT)
                .await
                .unwrap();
            wait_for_heartbeat(&mut connection, "held").await.unwrap();
            connection
        }

        /// Runs the scripted snapshots on one held ORDER+PNL pair, then proves no frame
        /// (RequestLogout included) followed and no second login reached the listener.
        async fn run_held_pair(pnl_codes: [&'static [&'static str]; 2]) -> Vec<Result<()>> {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let profile = config::TestProfile::for_loopback(listener.local_addr().unwrap());
            let server = tokio::spawn(async move {
                let mut order = serve_login(&listener).await;
                let mut pnl = serve_login(&listener).await;
                for codes in pnl_codes {
                    serve_order_snapshot(&mut order, false).await;
                    serve_pnl_snapshot(&mut pnl, codes).await;
                }
                (listener, order, pnl)
            });
            let mut order = connect_held(&profile.profile, Plant::Order).await;
            let mut pnl = connect_held(&profile.profile, Plant::Pnl).await;
            let mut results = Vec::new();
            for _ in pnl_codes {
                let result = snapshot_on_connections(&mut order, &mut pnl, None, None).await;
                results.push(result.map(|snapshot| {
                    assert_eq!(snapshot.account.identity.account_id, "ACCOUNT");
                }));
            }
            let (listener, mut order_socket, mut pnl_socket) = server.await.unwrap();
            for socket in [&mut order_socket, &mut pnl_socket] {
                let next = tokio::time::timeout(Duration::from_millis(200), socket.next()).await;
                assert!(next.is_err(), "held connection wrote {next:?}");
            }
            let relogin = tokio::time::timeout(Duration::from_millis(50), listener.accept()).await;
            assert!(relogin.is_err(), "a held snapshot logged in again");
            drop((order, pnl));
            results
        }

        #[tokio::test]
        async fn borrowed_snapshot_keeps_connections() {
            let _guard = crate::process_guard::flock();
            for result in run_held_pair([&["0"], &["0"]]).await {
                result.unwrap();
            }
        }

        #[tokio::test]
        async fn borrowed_snapshot_error_keeps_connection() {
            let _guard = crate::process_guard::flock();
            let results = run_held_pair([&["1", "denied"], &["0"]]).await;
            // Same context the old path reports for this reply (ledger_pnl_stage_failure_still_hands_the_logout_to_the_finisher).
            assert_eq!(
                results[0]
                    .as_ref()
                    .unwrap_err()
                    .downcast_ref::<LedgerSnapshotFailure>(),
                Some(&LedgerSnapshotFailure::PNL_SNAPSHOT)
            );
            // The caller still owns both ends: the next snapshot runs on the same pair.
            assert!(results[1].is_ok());
        }

        #[tokio::test]
        async fn live_order_notification_forces_second_show_orders() {
            let _guard = crate::process_guard::flock();
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let profile = config::TestProfile::for_loopback(listener.local_addr().unwrap());
            let server = tokio::spawn(async move {
                let mut order = serve_login(&listener).await;
                serve_order_snapshot(&mut order, true).await;
            });
            let mut order = connect_held(&profile.profile, Plant::Order).await;
            order_snapshot(&mut order, None, None).await.unwrap();
            // Closing the line fails the server if attempt 2 never came.
            drop(order);
            server.await.unwrap();
        }

        #[tokio::test]
        async fn connected_snapshot_logs_out_order_before_pnl_login() {
            let _guard = crate::process_guard::flock();
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let profile = config::TestProfile::for_loopback(listener.local_addr().unwrap());
            let server = tokio::spawn(async move {
                let mut order = serve_login(&listener).await;
                serve_order_snapshot(&mut order, false).await;
                let mut pnl = transport::tests::serve_handshake(&listener, 30.0).await;
                // Written before the PNL connect began, so it is already readable here.
                expect_request(&mut order, 12).await;
                transport::tests::send_heartbeat_response(&mut pnl).await;
                serve_pnl_snapshot(&mut pnl, &["0"]).await;
                expect_request(&mut pnl, 12).await;
            });
            run_with_recovery_guarded(&profile.profile, None, None, transport::maintenance_guard())
                .await
                .unwrap();
            server.await.unwrap();
        }
    }
}

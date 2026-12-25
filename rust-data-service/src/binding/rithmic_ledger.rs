use crate::rithmic_ledger::{
    ledger::{
        AccountIdentity, AccountSummarySnapshot, FillSnapshot, InstrumentPositionSnapshot,
        OrderSnapshot, TransactionType,
    },
    ledger_runtime::{
        connect_diagnostics, is_retryable_snapshot_error, session_failure_diagnostics,
        LedgerSnapshotFailure, OrderStage, RecoveryQuery, RemoteLedgerSnapshot,
    },
    profile_lock::ProfileLease,
};
use anyhow::Context;
use pyo3::{exceptions::PyRuntimeError, exceptions::PyValueError, prelude::*};

const PROFILE_LEASE_FAILURE: LedgerSnapshotFailure = LedgerSnapshotFailure::new(
    "profile_lease",
    "profile_lease_failed",
    "profile lease failed",
);
const RUNTIME_INITIALIZATION_FAILURE: LedgerSnapshotFailure = LedgerSnapshotFailure::new(
    "runtime_initialization",
    "runtime_initialization_failed",
    "runtime initialization failed",
);
const UNCLASSIFIED_FAILURE: LedgerSnapshotFailure = LedgerSnapshotFailure::new(
    "unclassified_internal",
    "unclassified_ledger_snapshot_failure",
    "ledger snapshot failed before safe classification",
);

#[pyclass(frozen, name = "RithmicLedgerOrder")]
#[derive(Clone)]
pub struct PyLedgerOrder {
    #[pyo3(get)]
    pub client_order_id: Option<String>,
    #[pyo3(get)]
    pub window_name: Option<String>,
    #[pyo3(get)]
    pub originator_window_name: Option<String>,
    #[pyo3(get)]
    pub exchange_order_id: Option<String>,
    #[pyo3(get)]
    pub basket_id: String,
    #[pyo3(get)]
    pub original_basket_id: Option<String>,
    #[pyo3(get)]
    pub linked_basket_ids: Option<String>,
    #[pyo3(get)]
    pub exchange: String,
    #[pyo3(get)]
    pub symbol: String,
    #[pyo3(get)]
    pub status: String,
    #[pyo3(get)]
    pub notification_type: Option<String>,
    #[pyo3(get)]
    pub completion_reason: Option<String>,
    #[pyo3(get)]
    pub report_text: Option<String>,
    #[pyo3(get)]
    pub transaction_type: String,
    #[pyo3(get)]
    pub quantity: String,
    #[pyo3(get)]
    pub price: Option<String>,
    #[pyo3(get)]
    pub trigger_price: Option<String>,
    #[pyo3(get)]
    pub price_type: Option<String>,
    #[pyo3(get)]
    pub bracket_type: Option<String>,
    #[pyo3(get)]
    pub filled_quantity: Option<String>,
    #[pyo3(get)]
    pub unfilled_quantity: Option<String>,
    #[pyo3(get)]
    pub average_fill_price: Option<String>,
    #[pyo3(get)]
    pub timestamp_ms: Option<i64>,
}

#[pyclass(frozen, name = "RithmicLedgerPosition")]
#[derive(Clone)]
pub struct PyLedgerPosition {
    #[pyo3(get)]
    pub exchange: String,
    #[pyo3(get)]
    pub symbol: String,
    #[pyo3(get)]
    pub net_quantity: String,
    #[pyo3(get)]
    pub average_open_fill_price: Option<String>,
    #[pyo3(get)]
    pub open_pnl: Option<String>,
    #[pyo3(get)]
    pub day_pnl: Option<String>,
    #[pyo3(get)]
    pub timestamp_ms: Option<i64>,
}

#[pyclass(frozen, name = "RithmicLedgerFill")]
#[derive(Clone)]
pub struct PyLedgerFill {
    #[pyo3(get)]
    pub basket_id: String,
    #[pyo3(get)]
    pub exchange_order_id: Option<String>,
    #[pyo3(get)]
    pub fill_id: String,
    #[pyo3(get)]
    pub exchange: String,
    #[pyo3(get)]
    pub symbol: String,
    #[pyo3(get)]
    pub transaction_type: String,
    #[pyo3(get)]
    pub fill_quantity: String,
    #[pyo3(get)]
    pub fill_price: String,
    #[pyo3(get)]
    pub cumulative_filled_quantity: Option<String>,
    #[pyo3(get)]
    pub cumulative_average_price: Option<String>,
    #[pyo3(get)]
    pub timestamp_ms: Option<i64>,
}

#[pyclass(frozen, name = "RithmicLedgerAccountSummary")]
#[derive(Clone)]
pub struct PyLedgerAccountSummary {
    #[pyo3(get)]
    pub account_balance: Option<String>,
    #[pyo3(get)]
    pub cash_on_hand: Option<String>,
    #[pyo3(get)]
    pub available_buying_power: Option<String>,
    #[pyo3(get)]
    pub day_pnl: Option<String>,
    #[pyo3(get)]
    pub net_quantity: Option<String>,
    #[pyo3(get)]
    pub timestamp_ms: Option<i64>,
}

#[pyclass(frozen, name = "RithmicLedgerSnapshot")]
pub struct PyLedgerSnapshot {
    #[pyo3(get)]
    pub account_id: String,
    #[pyo3(get)]
    pub account_currency: Option<String>,
    #[pyo3(get)]
    pub sequence: Option<u64>,
    pub(super) account: AccountIdentity,
    orders: Vec<PyLedgerOrder>,
    order_history: Option<Vec<PyLedgerOrder>>,
    fills: Vec<PyLedgerFill>,
    positions: Option<Vec<PyLedgerPosition>>,
    account_summary: Option<PyLedgerAccountSummary>,
}

#[pymethods]
impl PyLedgerSnapshot {
    #[getter]
    fn orders(&self) -> Vec<PyLedgerOrder> {
        self.orders.clone()
    }

    #[getter]
    fn order_history(&self) -> PyResult<Vec<PyLedgerOrder>> {
        self.order_history
            .clone()
            .ok_or_else(|| PyRuntimeError::new_err("rithmic_order_history_unavailable"))
    }

    #[getter]
    fn fills(&self) -> Vec<PyLedgerFill> {
        self.fills.clone()
    }

    #[getter]
    fn positions(&self) -> PyResult<Vec<PyLedgerPosition>> {
        self.positions
            .clone()
            .ok_or_else(|| PyRuntimeError::new_err("rithmic_positions_unknown"))
    }

    #[getter]
    fn account_summary(&self) -> Option<PyLedgerAccountSummary> {
        self.account_summary.clone()
    }
}

#[pyfunction]
#[pyo3(signature = (profile, account_id=None, *, recovery_basket_ids=None, fill_start_index=None, fill_finish_index=None))]
pub fn rithmic_ledger_snapshot(
    py: Python<'_>,
    profile: &str,
    account_id: Option<&str>,
    recovery_basket_ids: Option<Vec<String>>,
    fill_start_index: Option<i32>,
    fill_finish_index: Option<i32>,
) -> PyResult<PyLedgerSnapshot> {
    let recovery = match (
        recovery_basket_ids.as_ref(),
        fill_start_index,
        fill_finish_index,
    ) {
        (None, None, None) => None,
        (Some(basket_ids), Some(start), Some(finish)) => Some(RecoveryQuery {
            basket_ids,
            fill_start_index: start,
            fill_finish_index: finish,
        }),
        _ => {
            return Err(PyValueError::new_err(
                "recovery_basket_ids, fill_start_index, and fill_finish_index must be provided together",
            ));
        }
    };
    let _ = rustls::crypto::ring::default_provider().install_default();
    let result = py.allow_threads(|| -> anyhow::Result<PyLedgerSnapshot> {
        let _lease = ProfileLease::acquire(profile).context(PROFILE_LEASE_FAILURE)?;
        let snapshot = async move {
            match recovery {
                Some(recovery) => {
                    crate::rithmic_ledger::ledger_runtime::run_with_recovery(
                        profile,
                        account_id,
                        Some(recovery),
                    )
                    .await
                }
                None => crate::rithmic_ledger::ledger_runtime::run(profile, account_id).await,
            }
        };
        // G-2: sockets bind to the finisher's I/O driver; a handed-off logout outlives this.
        if let Some(finisher) = crate::rithmic_ledger::logout_finisher::global() {
            return finisher
                .handle()
                .block_on(snapshot)
                .map(PyLedgerSnapshot::from);
        }
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .context(RUNTIME_INITIALIZATION_FAILURE)?;
        runtime.block_on(snapshot).map(PyLedgerSnapshot::from)
    });
    result.map_err(|error| runtime_error(py, error))
}

impl From<RemoteLedgerSnapshot> for PyLedgerSnapshot {
    fn from(snapshot: RemoteLedgerSnapshot) -> Self {
        Self {
            account_id: snapshot.account.identity.account_id.clone(),
            account_currency: snapshot.account.currency,
            sequence: None,
            account: snapshot.account.identity,
            orders: snapshot
                .orders
                .into_iter()
                .map(PyLedgerOrder::from)
                .collect(),
            order_history: Some(
                snapshot
                    .order_history
                    .into_iter()
                    .map(PyLedgerOrder::from)
                    .collect(),
            ),
            fills: snapshot.fills.into_iter().map(PyLedgerFill::from).collect(),
            positions: Some(
                snapshot
                    .positions
                    .into_iter()
                    .map(PyLedgerPosition::from)
                    .collect(),
            ),
            account_summary: snapshot.account_summary.map(PyLedgerAccountSummary::from),
        }
    }
}

impl PyLedgerSnapshot {
    pub(super) fn from_order_line((account, orders, _, fills): OrderStage, sequence: u64) -> Self {
        Self {
            account_id: account.identity.account_id.clone(),
            account_currency: account.currency,
            sequence: Some(sequence),
            account: account.identity,
            orders: orders.into_iter().map(PyLedgerOrder::from).collect(),
            order_history: None,
            fills: fills.into_iter().map(PyLedgerFill::from).collect(),
            positions: None,
            account_summary: None,
        }
    }
}

impl From<FillSnapshot> for PyLedgerFill {
    fn from(fill: FillSnapshot) -> Self {
        Self {
            basket_id: fill.basket_id,
            exchange_order_id: fill.exchange_order_id,
            fill_id: fill.fill_id,
            exchange: fill.exchange,
            symbol: fill.symbol,
            transaction_type: fill.transaction_type,
            fill_quantity: fill.fill_quantity.to_string(),
            fill_price: fill.fill_price.to_string(),
            cumulative_filled_quantity: fill
                .cumulative_filled_quantity
                .map(|value| value.to_string()),
            cumulative_average_price: fill.cumulative_average_price.map(|value| value.to_string()),
            timestamp_ms: fill.timestamp_ms,
        }
    }
}

impl From<OrderSnapshot> for PyLedgerOrder {
    fn from(order: OrderSnapshot) -> Self {
        Self {
            client_order_id: order.client_order_id,
            window_name: order.window_name,
            originator_window_name: order.originator_window_name,
            exchange_order_id: order.exchange_order_id,
            basket_id: order.basket_id,
            original_basket_id: order.original_basket_id,
            linked_basket_ids: order.linked_basket_ids,
            exchange: order.exchange,
            symbol: order.symbol,
            status: order.status,
            notification_type: order.notification_type,
            completion_reason: order.completion_reason,
            report_text: order.report_text,
            transaction_type: match order.transaction_type {
                TransactionType::Buy => "BUY",
                TransactionType::Sell => "SELL",
                TransactionType::ShortSell => "SHORT_SELL",
            }
            .to_string(),
            quantity: order.quantity.to_string(),
            price: order.price.map(|value| value.to_string()),
            trigger_price: order.trigger_price.map(|value| value.to_string()),
            price_type: order.price_type,
            bracket_type: order.bracket_type,
            filled_quantity: order.filled_quantity.map(|value| value.to_string()),
            unfilled_quantity: order.unfilled_quantity.map(|value| value.to_string()),
            average_fill_price: order.average_fill_price.map(|value| value.to_string()),
            timestamp_ms: order.timestamp_ms,
        }
    }
}

impl From<InstrumentPositionSnapshot> for PyLedgerPosition {
    fn from(position: InstrumentPositionSnapshot) -> Self {
        Self {
            exchange: position.exchange,
            symbol: position.symbol,
            net_quantity: position.net_quantity.to_string(),
            average_open_fill_price: position
                .average_open_fill_price
                .map(|value| value.to_string()),
            open_pnl: position.open_pnl.map(|value| value.to_string()),
            day_pnl: position.day_pnl.map(|value| value.to_string()),
            timestamp_ms: position.timestamp_ms,
        }
    }
}

impl From<AccountSummarySnapshot> for PyLedgerAccountSummary {
    fn from(summary: AccountSummarySnapshot) -> Self {
        Self {
            account_balance: summary.account_balance.map(|value| value.to_string()),
            cash_on_hand: summary.cash_on_hand.map(|value| value.to_string()),
            available_buying_power: summary
                .available_buying_power
                .map(|value| value.to_string()),
            day_pnl: summary.day_pnl.map(|value| value.to_string()),
            net_quantity: summary.net_quantity.map(|value| value.to_string()),
            timestamp_ms: summary.timestamp_ms,
        }
    }
}

pub(super) fn runtime_error(py: Python<'_>, error: anyhow::Error) -> PyErr {
    let failure = error
        .downcast_ref::<LedgerSnapshotFailure>()
        .copied()
        .unwrap_or(UNCLASSIFIED_FAILURE);
    let retryable = failure == PROFILE_LEASE_FAILURE || is_retryable_snapshot_error(&error);
    let (connect_phase, connect_failure_kind) = connect_diagnostics(failure, &error);
    let (session_failure_reason, provider_response_code) =
        session_failure_diagnostics(failure, &error);
    let diagnostic = error
        .downcast_ref::<crate::rithmic_ledger::order_field_policy::NumericFieldDiagnostic>()
        .map(ToString::to_string);
    let diagnostic = diagnostic.or_else(|| {
        error
            .downcast_ref::<crate::rithmic_ledger::order_field_policy::QuantityFieldDiagnostic>()
            .map(ToString::to_string)
    });
    let message = diagnostic
        .as_ref()
        .map(|diagnostic| format!("Rithmic ledger snapshot failed: {diagnostic}"))
        .unwrap_or_else(|| "Rithmic ledger snapshot failed".to_string());
    let target = PyRuntimeError::new_err(message)
        .into_value(py)
        .into_bound(py)
        .into_any();
    let [stage, stable_error_code, safe_cause] = failure.safe_fields();
    if let Ok(safe) = super::rithmic_diagnostic::safe_diagnostic(
        py,
        &error,
        stage,
        stable_error_code,
        safe_cause,
        retryable,
        Some((
            connect_phase,
            connect_failure_kind,
            session_failure_reason,
            provider_response_code,
        )),
    ) {
        let _ = super::rithmic_diagnostic::attach_safe_diagnostic(&target, safe);
    }
    if let Some(diagnostic) = diagnostic {
        let _ = target.setattr("diagnostic", diagnostic);
    }
    project_runtime_error_target(
        failure,
        retryable,
        connect_phase,
        connect_failure_kind,
        session_failure_reason,
        provider_response_code,
        target,
    )
}

fn project_runtime_error_target(
    failure: LedgerSnapshotFailure,
    retryable: bool,
    connect_phase: &'static str,
    connect_failure_kind: &'static str,
    session_failure_reason: &'static str,
    provider_response_code: Option<u32>,
    target: Bound<'_, PyAny>,
) -> PyErr {
    if set_diagnostic_attributes(
        &target,
        failure,
        retryable,
        connect_phase,
        connect_failure_kind,
        session_failure_reason,
        provider_response_code,
    )
    .is_err()
    {
        return PyRuntimeError::new_err("Rithmic ledger snapshot failed");
    }
    PyErr::from_value(target)
}

fn set_diagnostic_attributes(
    target: &Bound<'_, PyAny>,
    failure: LedgerSnapshotFailure,
    retryable: bool,
    connect_phase: &'static str,
    connect_failure_kind: &'static str,
    session_failure_reason: &'static str,
    provider_response_code: Option<u32>,
) -> PyResult<()> {
    let [stage, stable_error_code, safe_cause] = failure.safe_fields();
    target
        .setattr("stage", stage)
        .and_then(|_| target.setattr("stable_error_code", stable_error_code))
        .and_then(|_| target.setattr("safe_cause", safe_cause))
        .and_then(|_| target.setattr("retryable", retryable))
        .and_then(|_| target.setattr("connect_phase", connect_phase))
        .and_then(|_| target.setattr("connect_failure_kind", connect_failure_kind))
        .and_then(|_| target.setattr("session_failure_reason", session_failure_reason))
        .and_then(|_| target.setattr("provider_response_code", provider_response_code))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::rithmic_ledger::ledger::{Account, AccountIdentity};
    use pyo3::types::PyModule;
    use rust_decimal_macros::dec;
    use std::ffi::CString;

    fn assert_profile_lease_legacy_tuple(value: &Bound<'_, PyAny>) {
        assert!(value.is_instance_of::<PyRuntimeError>());
        for (attribute, expected) in [
            ("stage", "profile_lease"),
            ("stable_error_code", "profile_lease_failed"),
            ("safe_cause", "profile lease failed"),
            ("connect_phase", "unclassified"),
            ("connect_failure_kind", "unclassified"),
            ("session_failure_reason", "unclassified"),
        ] {
            assert_eq!(
                value
                    .getattr(attribute)
                    .unwrap()
                    .extract::<String>()
                    .unwrap(),
                expected
            );
        }
        assert!(value
            .getattr("retryable")
            .unwrap()
            .extract::<bool>()
            .unwrap());
        assert_eq!(
            value
                .getattr("provider_response_code")
                .unwrap()
                .extract::<Option<u32>>()
                .unwrap(),
            None
        );
    }

    #[test]
    fn decoded_snapshot_diagnostic_reaches_recovery_warning() {
        let _project_import_guard = crate::binding::embedded_python_project_import_lock();
        Python::with_gil(|py| {
            let sys = PyModule::import(py, "sys").unwrap();
            let paths = sys.getattr("path").unwrap();
            let version_info = sys.getattr("version_info").unwrap();
            let major: u8 = version_info.get_item(0).unwrap().extract().unwrap();
            let minor: u8 = version_info.get_item(1).unwrap().extract().unwrap();
            let repository_root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
                .parent()
                .expect("rust-data-service should be inside the repository");
            for path in [
                repository_root.join(format!(
                    "python-strategy/.venv/lib/python{major}.{minor}/site-packages"
                )),
                repository_root.join("python-strategy"),
            ] {
                paths
                    .call_method1("insert", (0, path.to_string_lossy().as_ref()))
                    .unwrap();
            }
            let source_error = crate::rithmic_ledger::ledger::invalid_snapshot_quantity_diagnostic_for_binding_test();
            let projected = runtime_error(py, source_error);
            let value = projected.value(py);
            let diagnostic = value
                .getattr("diagnostic")
                .unwrap()
                .extract::<String>()
                .unwrap();
            assert!(diagnostic.contains("template=351 context=snapshot"));
            assert!(diagnostic.contains("field=quantity present=false raw_i32=N/A"));
            assert!(!diagnostic.contains("BASKET_ID_SECRET_123"));
            assert!(!diagnostic.contains("ORDER_ID_SECRET_456"));

            let source = CString::new(
                r#"
import logging
from src.core.adapters.rithmic_recovery import load_rithmic_recovery_snapshot

class CapturingHandler(logging.Handler):
    def __init__(self):
        super().__init__(logging.WARNING)
        self.messages = []
    def emit(self, record):
        self.messages.append(record.getMessage())

class Order:
    exchange_order_id = "BASKET_ID_SECRET_123"
    timestamp = 1_700_000_000_000

def run(expected_field):
    logger = logging.getLogger("RithmicAdapter")
    logger.setLevel(logging.WARNING)
    handler = CapturingHandler()
    logger.addHandler(handler)
    try:
        try:
            load_rithmic_recovery_snapshot(
                "test-profile", "ACCOUNT_ID_SECRET", [Order()], 1_700_000_200,
                loader=lambda *args, **kwargs: (_ for _ in ()).throw(native_error),
            )
        except RuntimeError:
            pass
    finally:
        logger.removeHandler(handler)
    assert any("template=351 context=snapshot" in message and f"field={expected_field}" in message for message in handler.messages), repr(handler.messages)
    assert all("BASKET_ID_SECRET_123" not in message for message in handler.messages), repr(handler.messages)
    assert all("ORDER_ID_SECRET_456" not in message for message in handler.messages), repr(handler.messages)
"#
                .trim()
                .to_string(),
            )
            .unwrap();
            let filename = CString::new("rithmic_recovery_warning_test.py").unwrap();
            let module_name = CString::new("rithmic_recovery_warning_test").unwrap();
            let module = PyModule::from_code(
                py,
                source.as_c_str(),
                filename.as_c_str(),
                module_name.as_c_str(),
            )
            .unwrap();
            module.setattr("native_error", value).unwrap();
            module
                .getattr("run")
                .unwrap()
                .call1(("quantity",))
                .unwrap_or_else(|error| {
                    panic!("recovery warning integration failed: {}", error.value(py))
                });
            let price_error =
                crate::rithmic_ledger::ledger::invalid_snapshot_price_diagnostic_for_binding_test();
            let projected_price = runtime_error(py, price_error);
            module
                .setattr("native_error", projected_price.value(py))
                .unwrap();
            module
                .getattr("run")
                .unwrap()
                .call1(("price",))
                .unwrap_or_else(|error| {
                    panic!(
                        "recovery price warning integration failed: {}",
                        error.value(py)
                    )
                });
        });
    }

    #[test]
    fn runtime_error_projects_only_the_independent_safe_ledger() {
        const SENTINELS: [&str; 10] = [
            "PROVIDER", "RP", "ACCOUNT", "BASKET", "STATUS", "PROFILE", "URL", "USER", "FCM", "IB",
        ];
        const EXPECTED: &str = "profile_lease|profile_lease_failed|profile lease failed
runtime_initialization|runtime_initialization_failed|runtime initialization failed
request_validation|invalid_ledger_snapshot_request|ledger snapshot request validation failed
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
pnl_snapshot|pnl_snapshot_failed|PNL snapshot failed
unclassified_internal|unclassified_ledger_snapshot_failure|ledger snapshot failed before safe classification";
        let stages = [
            PROFILE_LEASE_FAILURE,
            RUNTIME_INITIALIZATION_FAILURE,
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
            UNCLASSIFIED_FAILURE,
        ];
        assert_eq!(stages.len(), 17);
        assert_eq!(EXPECTED.lines().count(), 17);
        Python::with_gil(|py| {
            for (index, (stage, expected)) in stages.into_iter().zip(EXPECTED.lines()).enumerate() {
                let source = anyhow::Error::new(std::io::Error::other(
                    "provider=PROVIDER rp_code=RP account=ACCOUNT basket=BASKET status=STATUS profile=PROFILE URL=URL user=USER fcm=FCM ib=IB",
                ));
                let source = if index == 16 {
                    source
                } else {
                    source.context(stage)
                };
                assert!(source.downcast_ref::<std::io::Error>().is_some());
                assert_eq!(source.chain().count(), if index == 16 { 1 } else { 2 });
                let error = runtime_error(py, source);
                let value = error.value(py);
                assert!(value.is_instance_of::<PyRuntimeError>());
                assert_eq!(value.get_type().name().unwrap(), "RuntimeError");
                let message = value.to_string();
                let args = value
                    .getattr("args")
                    .unwrap()
                    .extract::<(String,)>()
                    .unwrap();
                assert_eq!(message, "Rithmic ledger snapshot failed");
                assert_eq!(args, ("Rithmic ledger snapshot failed".to_string(),));
                for sentinel in SENTINELS {
                    assert!(!message.contains(sentinel));
                    assert!(!args.0.contains(sentinel));
                }
                let expected: Vec<_> = expected.split('|').collect();
                for (attribute, expected) in ["stage", "stable_error_code", "safe_cause"]
                    .into_iter()
                    .zip(expected)
                {
                    let actual = value
                        .getattr(attribute)
                        .unwrap()
                        .extract::<String>()
                        .unwrap();
                    assert_eq!(actual, expected);
                    for sentinel in SENTINELS {
                        assert!(!actual.contains(sentinel));
                    }
                }
                assert_eq!(
                    value
                        .getattr("retryable")
                        .unwrap()
                        .extract::<bool>()
                        .unwrap(),
                    index == 0
                );
                assert_eq!(
                    value
                        .getattr("connect_phase")
                        .unwrap()
                        .extract::<String>()
                        .unwrap(),
                    "unclassified"
                );
                assert_eq!(
                    value
                        .getattr("connect_failure_kind")
                        .unwrap()
                        .extract::<String>()
                        .unwrap(),
                    "unclassified"
                );
                assert_eq!(
                    value
                        .getattr("session_failure_reason")
                        .unwrap()
                        .extract::<String>()
                        .unwrap(),
                    "unclassified"
                );
                assert_eq!(
                    value
                        .getattr("provider_response_code")
                        .unwrap()
                        .extract::<Option<u32>>()
                        .unwrap(),
                    None
                );
            }
        });
    }

    #[tokio::test]
    async fn actual_connect_error_projects_complete_safe_diagnostics() {
        let _guard = crate::process_guard::flock();
        for failure in [
            LedgerSnapshotFailure::ORDER_CONNECT,
            LedgerSnapshotFailure::PNL_CONNECT,
        ] {
            let error =
                crate::rithmic_ledger::ledger_runtime::scripted_connect_failure(failure).await;
            Python::with_gil(|py| {
                let projected = runtime_error(py, error);
                let value = projected.value(py);
                assert!(value.is_instance_of::<PyRuntimeError>());
                assert_eq!(value.to_string(), "Rithmic ledger snapshot failed");
                assert_eq!(
                    value
                        .getattr("args")
                        .unwrap()
                        .extract::<(String,)>()
                        .unwrap(),
                    ("Rithmic ledger snapshot failed".to_string(),)
                );
                let [stage, code, cause] = failure.safe_fields();
                for (attribute, expected) in [
                    ("stage", stage),
                    ("stable_error_code", code),
                    ("safe_cause", cause),
                    ("connect_phase", "discovery_exchange"),
                    ("connect_failure_kind", "handshake_rejected"),
                    ("session_failure_reason", "handshake_rejected"),
                ] {
                    let actual = value
                        .getattr(attribute)
                        .unwrap()
                        .extract::<String>()
                        .unwrap();
                    assert_eq!(actual, expected);
                    assert!(!actual.contains("secret"));
                }
                assert!(!value
                    .getattr("retryable")
                    .unwrap()
                    .extract::<bool>()
                    .unwrap());
                assert_eq!(
                    value
                        .getattr("provider_response_code")
                        .unwrap()
                        .extract::<Option<u32>>()
                        .unwrap(),
                    None
                );
            });
        }
    }

    #[test]
    fn decoded_login_failure_survives_nested_chain_and_projects_only_static_data() {
        let source = crate::rithmic_ledger::ledger_runtime::scripted_login_failure("13")
            .context(LedgerSnapshotFailure::ORDER_CONNECT);

        Python::with_gil(|py| {
            let error = runtime_error(py, source);
            let value = error.value(py);
            assert_eq!(value.to_string(), "Rithmic ledger snapshot failed");
            assert_eq!(
                value
                    .getattr("session_failure_reason")
                    .unwrap()
                    .extract::<String>()
                    .unwrap(),
                "response_code_rejected"
            );
            assert_eq!(
                value
                    .getattr("provider_response_code")
                    .unwrap()
                    .extract::<Option<u32>>()
                    .unwrap(),
                Some(13)
            );
            assert!(!value
                .getattr("retryable")
                .unwrap()
                .extract::<bool>()
                .unwrap());
            assert!(!value.to_string().contains("provider-secret"));
            assert!(!value
                .getattr("safe_cause")
                .unwrap()
                .to_string()
                .contains("provider-secret"));
        });
    }

    #[test]
    fn connect_failure_projects_only_static_phase_and_kind() {
        Python::with_gil(|py| {
            let target = PyRuntimeError::new_err("Rithmic ledger snapshot failed")
                .into_value(py)
                .into_bound(py)
                .into_any();
            let error = project_runtime_error_target(
                LedgerSnapshotFailure::ORDER_CONNECT,
                false,
                "discovery_exchange",
                "handshake_rejected",
                "handshake_rejected",
                None,
                target,
            );
            let value = error.value(py);
            assert_eq!(
                value
                    .getattr("connect_phase")
                    .unwrap()
                    .extract::<String>()
                    .unwrap(),
                "discovery_exchange"
            );
            assert_eq!(
                value
                    .getattr("connect_failure_kind")
                    .unwrap()
                    .extract::<String>()
                    .unwrap(),
                "handshake_rejected"
            );
            assert_eq!(value.to_string(), "Rithmic ledger snapshot failed");
        });
    }

    #[tokio::test]
    async fn non_connect_failure_ignores_actual_connect_source_markers() {
        let _guard = crate::process_guard::flock();
        let error = crate::rithmic_ledger::ledger_runtime::scripted_connect_failure(
            LedgerSnapshotFailure::ORDER_HEARTBEAT,
        )
        .await;
        Python::with_gil(|py| {
            let error = runtime_error(py, error);
            let value = error.value(py);
            assert_eq!(
                value.getattr("stage").unwrap().extract::<String>().unwrap(),
                "order_heartbeat"
            );
            assert_eq!(
                value
                    .getattr("stable_error_code")
                    .unwrap()
                    .extract::<String>()
                    .unwrap(),
                "order_heartbeat_failed"
            );
            assert_eq!(
                value
                    .getattr("safe_cause")
                    .unwrap()
                    .extract::<String>()
                    .unwrap(),
                "ORDER heartbeat failed"
            );
            assert!(!value
                .getattr("retryable")
                .unwrap()
                .extract::<bool>()
                .unwrap());
            assert_eq!(
                value
                    .getattr("connect_phase")
                    .unwrap()
                    .extract::<String>()
                    .unwrap(),
                "unclassified"
            );
            assert_eq!(
                value
                    .getattr("session_failure_reason")
                    .unwrap()
                    .extract::<String>()
                    .unwrap(),
                "unclassified"
            );
            assert_eq!(
                value
                    .getattr("provider_response_code")
                    .unwrap()
                    .extract::<Option<u32>>()
                    .unwrap(),
                None
            );
            assert_eq!(
                value
                    .getattr("connect_failure_kind")
                    .unwrap()
                    .extract::<String>()
                    .unwrap(),
                "unclassified"
            );
            assert_eq!(value.to_string(), "Rithmic ledger snapshot failed");
        });
    }

    #[test]
    fn connect_attribute_projection_failure_returns_fixed_error_without_partial_target() {
        let source = CString::new(
            r#"
class FailsConnectPhase(RuntimeError):
    def __setattr__(self, name, value):
        if name == "connect_phase":
            raise RuntimeError("connect phase sentinel")
        super().__setattr__(name, value)

class FailsConnectFailureKind(RuntimeError):
    def __setattr__(self, name, value):
        if name == "connect_failure_kind":
            raise RuntimeError("connect kind sentinel")
        super().__setattr__(name, value)

class FailsSessionFailureReason(RuntimeError):
    def __setattr__(self, name, value):
        if name == "session_failure_reason":
            raise RuntimeError("session reason sentinel")
        super().__setattr__(name, value)

class FailsProviderResponseCode(RuntimeError):
    def __setattr__(self, name, value):
        if name == "provider_response_code":
            raise RuntimeError("provider code sentinel")
        super().__setattr__(name, value)
"#,
        )
        .unwrap();
        let filename = CString::new("diagnostic_target_test.py").unwrap();
        let module_name = CString::new("diagnostic_target_test").unwrap();

        Python::with_gil(|py| {
            let module = PyModule::from_code(
                py,
                source.as_c_str(),
                filename.as_c_str(),
                module_name.as_c_str(),
            )
            .unwrap();
            for class_name in [
                "FailsConnectPhase",
                "FailsConnectFailureKind",
                "FailsSessionFailureReason",
                "FailsProviderResponseCode",
            ] {
                let target = module
                    .getattr(class_name)
                    .unwrap()
                    .call1(("diagnostic target sentinel",))
                    .unwrap();
                let error = project_runtime_error_target(
                    LedgerSnapshotFailure::ORDER_CONNECT,
                    false,
                    "discovery_exchange",
                    "handshake_rejected",
                    "handshake_rejected",
                    None,
                    target.into_any(),
                );
                let value = error.value(py);
                assert!(value.is_instance_of::<PyRuntimeError>());
                assert_eq!(value.get_type().name().unwrap(), "RuntimeError");
                assert_eq!(
                    value
                        .getattr("args")
                        .unwrap()
                        .extract::<(String,)>()
                        .unwrap(),
                    ("Rithmic ledger snapshot failed".to_string(),)
                );
                assert_eq!(value.to_string(), "Rithmic ledger snapshot failed");
                for attribute in [
                    "stage",
                    "stable_error_code",
                    "safe_cause",
                    "retryable",
                    "connect_phase",
                    "connect_failure_kind",
                    "session_failure_reason",
                    "provider_response_code",
                ] {
                    assert!(!value.hasattr(attribute).unwrap());
                }
            }
        });
    }

    #[test]
    fn rejected_diagnostic_target_returns_fixed_runtime_error() {
        Python::with_gil(|py| {
            let error = project_runtime_error_target(
                PROFILE_LEASE_FAILURE,
                true,
                "unclassified",
                "unclassified",
                "unclassified",
                None,
                py.None().into_bound(py),
            );
            let value = error.value(py);
            assert!(value.is_instance_of::<PyRuntimeError>());
            assert_eq!(value.to_string(), "Rithmic ledger snapshot failed");
            assert_eq!(
                value
                    .getattr("args")
                    .unwrap()
                    .extract::<(String,)>()
                    .unwrap(),
                ("Rithmic ledger snapshot failed".to_string(),)
            );
        });
    }

    #[test]
    fn safe_diagnostic_attachment_failure_preserves_legacy_retry_fields() {
        let _project_import_guard = crate::binding::embedded_python_project_import_lock();
        Python::with_gil(|py| {
            crate::binding::rithmic_diagnostic::fail_next_attachment_for_test();
            let source = anyhow::anyhow!("injected source").context(PROFILE_LEASE_FAILURE);
            let projected = runtime_error(py, source);
            let value = projected.value(py);
            assert_profile_lease_legacy_tuple(value);
            assert!(!value.hasattr("safe_diagnostic").unwrap());
        });
    }

    #[test]
    fn safe_diagnostic_construction_failure_preserves_legacy_retry_fields() {
        let _project_import_guard = crate::binding::embedded_python_project_import_lock();
        Python::with_gil(|py| {
            crate::binding::rithmic_diagnostic::fail_next_construction_for_test();
            let source = anyhow::anyhow!("construction failure").context(PROFILE_LEASE_FAILURE);
            let projected = runtime_error(py, source);
            let value = projected.value(py);
            assert_profile_lease_legacy_tuple(value);
            assert!(!value.hasattr("safe_diagnostic").unwrap());
        });
    }

    #[test]
    fn native_projection_variants_traverse_real_ledger_classifier_and_recovery_decision() {
        let _project_import_guard = crate::binding::embedded_python_project_import_lock();
        Python::with_gil(|py| {
            let sys = PyModule::import(py, "sys").unwrap();
            let paths = sys.getattr("path").unwrap();
            let version_info = sys.getattr("version_info").unwrap();
            let major: u8 = version_info.get_item(0).unwrap().extract().unwrap();
            let minor: u8 = version_info.get_item(1).unwrap().extract().unwrap();
            let repository_root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
                .parent()
                .expect("rust-data-service should be inside the repository");
            for path in [
                repository_root.join(format!(
                    "python-strategy/.venv/lib/python{major}.{minor}/site-packages"
                )),
                repository_root.join("python-strategy"),
            ] {
                paths
                    .call_method1("insert", (0, path.to_string_lossy().as_ref()))
                    .unwrap();
            }
            let source = CString::new(
                r#"
import logging
from types import SimpleNamespace
from src.core.adapters.rithmic_owned_order_reconciliation import (
    RithmicOwnedOrderReconciler, _classify_ledger_snapshot_failure,
)
from src.core.adapters.rithmic_runtime_recovery import RithmicRuntimeRecoveryService

def run(native_error, expect_detail):
    classified = _classify_ledger_snapshot_failure(native_error)
    assert classified == (
        "RuntimeError", "profile_lease", "profile_lease_failed",
        "profile lease failed", True,
    ), classified
    class Adapter:
        def restore_order_groups(self, _orders): pass
        def close(self): pass
    context = SimpleNamespace(
        db_session_factory=object(),
        list_recoverable_client_orders=lambda: [],
        now_seconds=lambda: 0,
        logger=logging.getLogger("f4-native-classifier"),
    )
    owner = RithmicOwnedOrderReconciler(
        adapter=Adapter(), profile="PROFILE", account_id="ACCOUNT",
        validate_snapshot_identities=lambda _snapshot: None, context=context,
    )
    owner._write_recovery_audit = lambda payload, **_kwargs: payload
    def loader(*_args, **_kwargs): raise native_error
    summary = owner.reconcile(snapshot_loader=loader)
    assert summary["snapshot_retryable"] is True
    assert summary["snapshot_error_stage"] == "profile_lease"
    assert summary["snapshot_error_code"] == "profile_lease_failed"
    assert ("safe_diagnostic" in summary) is expect_detail

    calls = {"halt": 0, "stop": 0, "lockdown": [], "resume": 0, "diagnostics": []}
    service = RithmicRuntimeRecoveryService(
        adapter=Adapter(), profile="PROFILE", account_id="ACCOUNT",
        halt_for_reconcile=lambda **_kw: calls.__setitem__("halt", calls["halt"] + 1) or True,
        stop_order_event_stream=lambda **_kw: calls.__setitem__("stop", calls["stop"] + 1) or True,
        reconcile_owned_orders=lambda *_args: owner.reconcile(snapshot_loader=loader),
        publish_authoritative_summary=lambda _summary: None,
        assert_runtime_leadership=lambda: None,
        start_order_event_stream=lambda: True,
        resume_after_reconcile=lambda: calls.__setitem__("resume", calls["resume"] + 1),
        lockdown=calls["lockdown"].append, logger=logging.getLogger("f4-native-classifier"),
        monotonic_seconds=lambda: 0, maintenance_active=lambda: False,
        diagnostic_sink=lambda diagnostic: calls["diagnostics"].append(diagnostic) or True,
    )
    assert service.run_once() is False
    assert calls["halt"] == calls["stop"] == 1, calls
    assert calls["lockdown"] == [] and calls["resume"] == 0, calls
    assert len(calls["diagnostics"]) == int(expect_detail), calls
"#
                .trim()
                .to_string(),
            )
            .unwrap();
            let filename = CString::new("rithmic_native_classifier_decision.py").unwrap();
            let module_name = CString::new("rithmic_native_classifier_decision").unwrap();
            let module = PyModule::from_code(
                py,
                source.as_c_str(),
                filename.as_c_str(),
                module_name.as_c_str(),
            )
            .unwrap();

            for projection in ["normal", "attachment_failure", "construction_failure"] {
                if projection == "attachment_failure" {
                    crate::binding::rithmic_diagnostic::fail_next_attachment_for_test();
                } else if projection == "construction_failure" {
                    crate::binding::rithmic_diagnostic::fail_next_construction_for_test();
                }
                let error = runtime_error(
                    py,
                    anyhow::anyhow!("injected native source").context(PROFILE_LEASE_FAILURE),
                );
                let value = error.value(py);
                let has_detail = value.hasattr("safe_diagnostic").unwrap();
                assert_eq!(has_detail, projection == "normal");
                module.setattr("native_error", value).unwrap();
                module
                    .getattr("run")
                    .unwrap()
                    .call1((value, has_detail))
                    .unwrap_or_else(|error| {
                        panic!(
                            "native {projection} classifier/recovery decision failed: {}",
                            error.value(py)
                        )
                    });
            }
        });
    }

    #[test]
    fn identical_stage_code_preserves_explicit_retry_disposition() {
        Python::with_gil(|py| {
            for retryable in [false, true] {
                let source = anyhow::anyhow!("safe test failure");
                let source = if retryable {
                    crate::rithmic_ledger::ledger_runtime::mark_test_retryable_snapshot_error(
                        source,
                    )
                } else {
                    source
                }
                .context(LedgerSnapshotFailure::ORDER_CONNECT);
                let error = runtime_error(py, source);
                let value = error.value(py);

                assert_eq!(
                    value
                        .getattr("stable_error_code")
                        .unwrap()
                        .extract::<String>()
                        .unwrap(),
                    "order_connect_failed"
                );
                assert_eq!(
                    value
                        .getattr("retryable")
                        .unwrap()
                        .extract::<bool>()
                        .unwrap(),
                    retryable
                );
            }
        });
    }

    #[test]
    fn profile_lease_failure_uses_public_safe_boundary() {
        let profile = "snapshot-diagnostic-profile-sentinel";
        let lease = ProfileLease::acquire(profile).unwrap();
        Python::with_gil(|py| {
            let error = rithmic_ledger_snapshot(py, profile, None, None, None, None)
                .err()
                .expect("held profile lease must reject the snapshot");
            let value = error.value(py);
            assert_eq!(value.to_string(), "Rithmic ledger snapshot failed");
            assert_eq!(
                value
                    .getattr("args")
                    .unwrap()
                    .extract::<(String,)>()
                    .unwrap(),
                ("Rithmic ledger snapshot failed".to_string(),)
            );
            assert!(!value.to_string().contains(profile));
            assert!(!value.getattr("args").unwrap().to_string().contains(profile));
            for (attribute, expected) in [
                ("stage", "profile_lease"),
                ("stable_error_code", "profile_lease_failed"),
                ("safe_cause", "profile lease failed"),
            ] {
                let actual = value
                    .getattr(attribute)
                    .unwrap()
                    .extract::<String>()
                    .unwrap();
                assert_eq!(actual, expected);
                assert!(!actual.contains(profile));
            }
            assert!(value
                .getattr("retryable")
                .unwrap()
                .extract::<bool>()
                .unwrap());
        });
        drop(lease);
    }

    #[test]
    fn production_seams_keep_gil_release_runtime_context_and_fallback() {
        let source = include_str!("rithmic_ledger.rs");
        let allow_threads = source
            .split_once("let result = py.allow_threads")
            .unwrap()
            .1
            .split_once("\n    });\n")
            .unwrap()
            .0;
        assert!(allow_threads.contains(".map(PyLedgerSnapshot::from)"));
        assert!(allow_threads
            .contains(".build()\n            .context(RUNTIME_INITIALIZATION_FAILURE)?"));
        let runtime_error = source.split_once("fn runtime_error").unwrap().1;
        assert!(runtime_error.contains(
            "project_runtime_error_target(\n        failure,\n        retryable,\n        connect_phase,\n        connect_failure_kind,\n        session_failure_reason,\n        provider_response_code,\n        target,\n    )"
        ));
    }

    fn account() -> AccountIdentity {
        AccountIdentity {
            fcm_id: "FCM".to_string(),
            ib_id: "IB".to_string(),
            account_id: "ACCOUNT".to_string(),
        }
    }

    #[test]
    fn mapping_preserves_decimal_strings_and_external_orders() {
        let account = account();
        let snapshot = PyLedgerSnapshot::from(RemoteLedgerSnapshot {
            account: Account {
                identity: account.clone(),
                name: None,
                currency: Some("USD".to_string()),
            },
            orders: vec![OrderSnapshot {
                account: account.clone(),
                client_order_id: None,
                window_name: Some("window".to_string()),
                originator_window_name: Some("originator".to_string()),
                basket_id: "BASKET".to_string(),
                original_basket_id: None,
                linked_basket_ids: None,
                exchange_order_id: Some("EXCHANGE".to_string()),
                exchange: "CME".to_string(),
                symbol: "NQU6".to_string(),
                status: "OPEN".to_string(),
                notification_type: Some("STATUS".to_string()),
                completion_reason: None,
                report_text: None,
                transaction_type: TransactionType::ShortSell,
                quantity: dec!(2),
                price: Some(dec!(20001.25)),
                trigger_price: Some(dec!(19999.25)),
                price_type: Some("limit".to_string()),
                bracket_type: Some("target_and_stop_static".to_string()),
                filled_quantity: Some(dec!(1)),
                unfilled_quantity: Some(dec!(1)),
                average_fill_price: Some(dec!(20000.25)),
                timestamp_ms: Some(1_700_000_000_123),
            }],
            order_history: Vec::new(),
            fills: vec![FillSnapshot {
                account: account.clone(),
                basket_id: "BASKET".to_string(),
                exchange_order_id: Some("EXCHANGE".to_string()),
                fill_id: "FILL".to_string(),
                exchange: "CME".to_string(),
                symbol: "NQU6".to_string(),
                transaction_type: "BUY".to_string(),
                fill_quantity: dec!(1),
                fill_price: dec!(20000.25),
                cumulative_filled_quantity: Some(dec!(1)),
                cumulative_average_price: Some(dec!(20000.25)),
                timestamp_ms: Some(1_700_000_000_123),
            }],
            positions: vec![InstrumentPositionSnapshot {
                account: account.clone(),
                exchange: "CME".to_string(),
                symbol: "NQU6".to_string(),
                net_quantity: -1,
                average_open_fill_price: Some(dec!(20000.25)),
                open_pnl: Some(dec!(-12.50)),
                day_pnl: Some(dec!(25.75)),
                timestamp_ms: None,
            }],
            account_summary: Some(AccountSummarySnapshot {
                account,
                account_balance: Some(dec!(25000.10)),
                cash_on_hand: None,
                available_buying_power: Some(dec!(1000.25)),
                day_pnl: Some(dec!(-12.50)),
                net_quantity: Some(-1),
                timestamp_ms: None,
            }),
        });

        assert_eq!(snapshot.account_id, "ACCOUNT");
        assert_eq!(snapshot.account_currency.as_deref(), Some("USD"));
        assert_eq!(snapshot.orders[0].client_order_id, None);
        assert_eq!(snapshot.orders[0].window_name.as_deref(), Some("window"));
        assert_eq!(
            snapshot.orders[0].originator_window_name.as_deref(),
            Some("originator")
        );
        assert_eq!(snapshot.orders[0].basket_id, "BASKET");
        assert_eq!(
            snapshot.orders[0].notification_type.as_deref(),
            Some("STATUS")
        );
        assert_eq!(snapshot.orders[0].transaction_type, "SHORT_SELL");
        assert_eq!(snapshot.orders[0].price.as_deref(), Some("20001.25"));
        assert_eq!(
            snapshot.orders[0].trigger_price.as_deref(),
            Some("19999.25")
        );
        assert_eq!(snapshot.orders[0].price_type.as_deref(), Some("limit"));
        assert_eq!(
            snapshot.orders[0].bracket_type.as_deref(),
            Some("target_and_stop_static")
        );
        assert_eq!(snapshot.fills[0].fill_quantity, "1");
        assert_eq!(snapshot.fills[0].fill_price, "20000.25");
        assert_eq!(snapshot.fills[0].transaction_type, "BUY");
        assert_eq!(
            snapshot.orders[0].average_fill_price.as_deref(),
            Some("20000.25")
        );
        let positions = snapshot.positions.as_deref().unwrap();
        assert_eq!(positions[0].net_quantity, "-1");
        assert_eq!(positions[0].open_pnl.as_deref(), Some("-12.50"));
        assert_eq!(
            snapshot
                .account_summary
                .as_ref()
                .and_then(|summary| summary.account_balance.as_deref()),
            Some("25000.10")
        );
    }

    #[test]
    fn snapshot_calls_are_process_serialized_by_profile() {
        let first = ProfileLease::acquire("snapshot-serialization-test").unwrap();
        assert!(ProfileLease::acquire("snapshot-serialization-test").is_err());
        assert!(ProfileLease::acquire("another-profile").is_ok());
        drop(first);
        assert!(ProfileLease::acquire("snapshot-serialization-test").is_ok());
    }

    #[test]
    #[ignore = "requires live Rithmic credentials"]
    fn live_python_boundary_returns_remote_snapshot() {
        let _guard = crate::process_guard::flock();
        let profile = std::env::var("RITHMIC_PYO3_LIVE_PROFILE")
            .expect("RITHMIC_PYO3_LIVE_PROFILE is required");
        Python::with_gil(|py| {
            let module = PyModule::new(py, "fluxtrade_core").unwrap();
            crate::fluxtrade_core(&module).unwrap();
            let snapshot = module
                .getattr("rithmic_ledger_snapshot")
                .unwrap()
                .call1((profile,))
                .unwrap();

            let account_id: String = snapshot.getattr("account_id").unwrap().extract().unwrap();
            assert!(!account_id.trim().is_empty());
            assert!(snapshot.getattr("orders").unwrap().len().is_ok());
            assert!(snapshot.getattr("positions").unwrap().len().is_ok());
        });
    }
}

use super::{
    rithmic_ledger::{self, PyLedgerOrder, PyLedgerSnapshot},
    rithmic_pnl::PyPnlClient,
};
use crate::rithmic_ledger::{
    ledger::{AccountIdentity, TransactionType},
    ledger_runtime::FillWindow,
    order_command::{
        BracketOrder, ExitPosition, NewOrder, OrderAck, OrderSide, OrderType, ProtectionLeg,
        ProtectionModification,
    },
    order_event::OrderEvent,
    order_runtime::{OrderRuntimeHandle, UNDECODABLE_MESSAGE},
    order_session::failed_start_state,
    pnl_runtime::PnlRuntimeHandle,
    session::LineState,
};
use pyo3::{exceptions::PyRuntimeError, exceptions::PyValueError, prelude::*};
use rust_decimal::Decimal;
use std::{str::FromStr, time::Duration};

const RITHMIC_ORDER_CAPABILITIES: [&str; 3] = [
    "exit_position.window_name",
    "ledger_order.window_name",
    "ledger_order.originator_window_name",
];

#[pyfunction]
pub fn rithmic_order_capabilities() -> Vec<String> {
    RITHMIC_ORDER_CAPABILITIES
        .iter()
        .map(|capability| (*capability).to_string())
        .collect()
}

#[pyclass(frozen, name = "RithmicOrderAck")]
pub struct PyOrderAck {
    #[pyo3(get)]
    pub client_order_id: String,
    #[pyo3(get)]
    pub basket_id: String,
}

impl From<OrderAck> for PyOrderAck {
    fn from(value: OrderAck) -> Self {
        Self {
            client_order_id: value.client_order_id,
            basket_id: value.basket_id,
        }
    }
}

#[pyclass(frozen, name = "RithmicOrderEvent")]
pub struct PyOrderEvent {
    #[pyo3(get)]
    pub account_id: String,
    #[pyo3(get)]
    pub client_order_id: Option<String>,
    #[pyo3(get)]
    pub window_name: Option<String>,
    #[pyo3(get)]
    pub originator_window_name: Option<String>,
    #[pyo3(get)]
    pub basket_id: String,
    #[pyo3(get)]
    pub original_basket_id: Option<String>,
    #[pyo3(get)]
    pub linked_basket_ids: Option<String>,
    #[pyo3(get)]
    pub exchange_order_id: Option<String>,
    #[pyo3(get)]
    pub exchange: String,
    #[pyo3(get)]
    pub symbol: String,
    #[pyo3(get)]
    pub status: String,
    #[pyo3(get)]
    pub raw_status: Option<String>,
    #[pyo3(get)]
    pub notification_type: String,
    #[pyo3(get)]
    pub transaction_type: String,
    #[pyo3(get)]
    pub quantity: Option<String>,
    #[pyo3(get)]
    pub unfilled_quantity: Option<String>,
    #[pyo3(get)]
    pub price: Option<String>,
    #[pyo3(get)]
    pub trigger_price: Option<String>,
    #[pyo3(get)]
    pub price_type: Option<String>,
    #[pyo3(get)]
    pub bracket_type: Option<String>,
    #[pyo3(get)]
    pub last_fill_quantity: Option<String>,
    #[pyo3(get)]
    pub last_fill_price: Option<String>,
    #[pyo3(get)]
    pub cumulative_filled_quantity: Option<String>,
    #[pyo3(get)]
    pub cumulative_average_price: Option<String>,
    #[pyo3(get)]
    pub timestamp_ms: Option<i64>,
    #[pyo3(get)]
    pub sequence: u64,
}

impl From<OrderEvent> for PyOrderEvent {
    fn from(value: OrderEvent) -> Self {
        Self {
            account_id: value.account.account_id,
            client_order_id: value.client_order_id,
            window_name: value.window_name,
            originator_window_name: value.originator_window_name,
            basket_id: value.basket_id,
            original_basket_id: value.original_basket_id,
            linked_basket_ids: value.linked_basket_ids,
            exchange_order_id: value.exchange_order_id,
            exchange: value.exchange,
            symbol: value.symbol,
            status: value.status,
            raw_status: value.raw_status,
            notification_type: value.notification_type,
            transaction_type: transaction_type_name(value.transaction_type).to_string(),
            quantity: value.quantity.map(|quantity| quantity.to_string()),
            unfilled_quantity: decimal_text(value.unfilled_quantity),
            price: decimal_text(value.price),
            trigger_price: decimal_text(value.trigger_price),
            price_type: value.price_type,
            bracket_type: value.bracket_type,
            last_fill_quantity: decimal_text(value.last_fill_quantity),
            last_fill_price: decimal_text(value.last_fill_price),
            cumulative_filled_quantity: decimal_text(value.cumulative_filled_quantity),
            cumulative_average_price: decimal_text(value.cumulative_average_price),
            timestamp_ms: value.timestamp_ms,
            sequence: value.sequence,
        }
    }
}

#[pyclass(frozen, name = "RithmicLineState")]
pub struct PyLineState {
    #[pyo3(get)]
    pub kind: &'static str,
    #[pyo3(get)]
    pub summary: &'static str,
    #[pyo3(get)]
    pub cause: String,
    #[pyo3(get)]
    pub latch_path: Option<String>,
    #[pyo3(get)]
    pub since_ms: i64,
}

impl From<LineState> for PyLineState {
    fn from(value: LineState) -> Self {
        Self {
            kind: value.kind,
            summary: value.summary,
            cause: value.cause,
            latch_path: value.latch_path.map(|path| path.display().to_string()),
            since_ms: value.since_ms,
        }
    }
}

#[pyclass(name = "RithmicOrderClient")]
pub struct PyOrderClient {
    runtime: OrderRuntimeHandle,
    profile: String,
}

#[pymethods]
impl PyOrderClient {
    #[new]
    #[pyo3(signature = (profile, account_id=None))]
    fn new(py: Python<'_>, profile: String, account_id: Option<String>) -> PyResult<Self> {
        let _ = rustls::crypto::ring::default_provider().install_default();
        let runtime = py
            .allow_threads(|| OrderRuntimeHandle::start(profile.clone(), account_id))
            .map_err(|error| start_error(py, error))?;
        Ok(Self { runtime, profile })
    }

    #[getter]
    fn is_connected(&self) -> PyResult<bool> {
        Ok(self.runtime.is_connected())
    }

    /// Successful (re)connect count. A strictly higher value than a previously
    /// observed one means the order session reconnected in between, which the
    /// engine uses to trigger owned-order reconciliation.
    fn connection_generation(&self) -> PyResult<u64> {
        Ok(self.runtime.connection_generation())
    }

    #[getter]
    fn line_state(&self) -> Option<PyLineState> {
        self.runtime.line_state().map(PyLineState::from)
    }

    fn stop(&self, py: Python<'_>) {
        let runtime = &self.runtime;
        py.allow_threads(|| runtime.stop());
    }

    fn resume_submissions(&self, py: Python<'_>, generation: u64, sequence: u64) -> PyResult<bool> {
        let runtime = &self.runtime;
        py.allow_threads(|| runtime.resume_submissions(generation, sequence))
            .map_err(|error| runtime_error(py, error))
    }

    #[allow(clippy::too_many_arguments)]
    #[pyo3(signature = (client_order_id, exchange, symbol, quantity, side, order_type, price=None))]
    fn submit(
        &self,
        py: Python<'_>,
        client_order_id: String,
        exchange: String,
        symbol: String,
        quantity: &str,
        side: &str,
        order_type: &str,
        price: Option<&str>,
    ) -> PyResult<PyOrderAck> {
        let order = NewOrder {
            client_order_id,
            exchange,
            symbol,
            quantity: decimal(quantity, "quantity")?,
            price: price.map(|value| decimal(value, "price")).transpose()?,
            side: parse_side(side)?,
            order_type: parse_order_type(order_type)?,
        };
        let runtime = &self.runtime;
        py.allow_threads(|| runtime.submit(order))
            .map(PyOrderAck::from)
            .map_err(|error| runtime_error(py, error))
    }

    #[allow(clippy::too_many_arguments)]
    #[pyo3(signature = (
        client_order_id,
        exchange,
        symbol,
        quantity,
        side,
        order_type,
        price=None,
        stop_ticks=None,
        target_ticks=None
    ))]
    fn submit_bracket(
        &self,
        py: Python<'_>,
        client_order_id: String,
        exchange: String,
        symbol: String,
        quantity: &str,
        side: &str,
        order_type: &str,
        price: Option<&str>,
        stop_ticks: Option<i32>,
        target_ticks: Option<i32>,
    ) -> PyResult<PyOrderAck> {
        let order = BracketOrder {
            entry: NewOrder {
                client_order_id,
                exchange,
                symbol,
                quantity: decimal(quantity, "quantity")?,
                price: price.map(|value| decimal(value, "price")).transpose()?,
                side: parse_side(side)?,
                order_type: parse_order_type(order_type)?,
            },
            stop_ticks,
            target_ticks,
        };
        let runtime = &self.runtime;
        py.allow_threads(|| runtime.submit_bracket(order))
            .map(PyOrderAck::from)
            .map_err(|error| runtime_error(py, error))
    }

    #[allow(clippy::too_many_arguments)]
    #[pyo3(signature = (basket_id, exchange, symbol, quantity, leg_type, price))]
    fn modify_protection(
        &self,
        py: Python<'_>,
        basket_id: String,
        exchange: String,
        symbol: String,
        quantity: &str,
        leg_type: &str,
        price: &str,
    ) -> PyResult<bool> {
        let leg = match leg_type.trim().to_ascii_lowercase().as_str() {
            "stop_loss" => ProtectionLeg::StopLoss,
            "take_profit" => ProtectionLeg::TakeProfit,
            _ => return Err(PyValueError::new_err("unsupported Rithmic protection leg")),
        };
        let modification = ProtectionModification {
            basket_id,
            exchange,
            symbol,
            quantity: decimal(quantity, "quantity")?,
            leg,
            price: decimal(price, "price")?,
        };
        let runtime = &self.runtime;
        py.allow_threads(|| runtime.modify(modification))
            .map(|()| true)
            .map_err(|error| runtime_error(py, error))
    }

    fn cancel(&self, py: Python<'_>, basket_id: String) -> PyResult<bool> {
        let runtime = &self.runtime;
        py.allow_threads(|| runtime.cancel(basket_id))
            .map(|()| true)
            .map_err(|error| runtime_error(py, error))
    }

    #[pyo3(signature = (exchange, symbol, window_name=None))]
    fn exit_position(
        &self,
        py: Python<'_>,
        exchange: String,
        symbol: String,
        window_name: Option<String>,
    ) -> PyResult<bool> {
        let position = ExitPosition {
            exchange,
            symbol,
            window_name,
        };
        let runtime = &self.runtime;
        py.allow_threads(|| runtime.exit_position(position))
            .map(|()| true)
            .map_err(|error| runtime_error(py, error))
    }

    fn lookup(
        &self,
        py: Python<'_>,
        client_order_id: String,
        exchange: String,
        symbol: String,
    ) -> PyResult<Option<PyLedgerOrder>> {
        let runtime = &self.runtime;
        py.allow_threads(|| runtime.lookup(client_order_id, exchange, symbol))
            .map(|attempts| highest_attempt(attempts).map(PyLedgerOrder::from))
            .map_err(|error| runtime_error(py, error))
    }

    fn lookup_attempts(
        &self,
        py: Python<'_>,
        client_order_id: String,
        exchange: String,
        symbol: String,
    ) -> PyResult<Vec<PyLedgerOrder>> {
        let runtime = &self.runtime;
        py.allow_threads(|| runtime.lookup(client_order_id, exchange, symbol))
            .map(|attempts| attempts.into_iter().map(PyLedgerOrder::from).collect())
            .map_err(|error| runtime_error(py, error))
    }

    #[pyo3(signature = (account_id=None, *, fill_window=None, time_limit=None))]
    fn snapshot(
        &self,
        py: Python<'_>,
        account_id: Option<String>,
        fill_window: Option<(i32, i32)>,
        time_limit: Option<f64>,
    ) -> PyResult<PyLedgerSnapshot> {
        let fills = fill_window.map(|(start_index, finish_index)| FillWindow {
            start_index,
            finish_index,
        });
        let limit = time_limit.map(seconds).transpose()?;
        let runtime = &self.runtime;
        py.allow_threads(|| runtime.ledger_snapshot(account_id, fills, limit))
            .map(|(stage, sequence)| PyLedgerSnapshot::from_order_line(stage, sequence))
            .map_err(|error| rithmic_ledger::runtime_error(py, error))
    }

    fn start_pnl(
        &self,
        py: Python<'_>,
        snapshot: PyRef<'_, PyLedgerSnapshot>,
    ) -> PyResult<PyPnlClient> {
        self.start_pnl_with(py, &snapshot, PnlRuntimeHandle::start)
    }

    fn poll_event(&self, py: Python<'_>) -> PyResult<Option<PyOrderEvent>> {
        self.runtime
            .try_next_event()
            .map(|event| event.map(PyOrderEvent::from))
            .map_err(|error| poll_error(py, error))
    }
}

fn highest_attempt<T>(ascending: Vec<T>) -> Option<T> {
    ascending.into_iter().last()
}

impl PyOrderClient {
    fn start_pnl_with(
        &self,
        py: Python<'_>,
        snapshot: &PyLedgerSnapshot,
        start: impl FnOnce(String, AccountIdentity) -> anyhow::Result<PnlRuntimeHandle> + Send,
    ) -> PyResult<PyPnlClient> {
        let profile = self.profile.clone();
        let account = snapshot.account.clone();
        py.allow_threads(|| start(profile, account))
            .map(PyPnlClient::new)
            .map_err(|error| runtime_error(py, error))
    }
}

pub(super) fn seconds(limit: f64) -> PyResult<Duration> {
    Duration::try_from_secs_f64(limit.max(0.0))
        .map_err(|_| PyValueError::new_err("invalid Rithmic time limit"))
}

fn decimal(value: &str, field: &str) -> PyResult<Decimal> {
    Decimal::from_str(value)
        .map_err(|_| PyValueError::new_err(format!("invalid Rithmic order {field}")))
}

fn parse_side(value: &str) -> PyResult<OrderSide> {
    match value.trim().to_ascii_lowercase().as_str() {
        "buy" => Ok(OrderSide::Buy),
        "sell" => Ok(OrderSide::Sell),
        _ => Err(PyValueError::new_err(
            "Rithmic order side must be buy or sell",
        )),
    }
}

fn parse_order_type(value: &str) -> PyResult<OrderType> {
    match value.trim().to_ascii_lowercase().as_str() {
        "market" => Ok(OrderType::Market),
        "limit" => Ok(OrderType::Limit),
        _ => Err(PyValueError::new_err(
            "Rithmic order type must be market or limit",
        )),
    }
}

fn transaction_type_name(value: TransactionType) -> &'static str {
    match value {
        TransactionType::Buy => "BUY",
        TransactionType::Sell => "SELL",
        TransactionType::ShortSell => "SHORT_SELL",
    }
}

fn decimal_text(value: Option<Decimal>) -> Option<String> {
    value.map(|value| value.to_string())
}

fn start_error(py: Python<'_>, error: anyhow::Error) -> PyErr {
    let state = failed_start_state(&error).map(PyLineState::from);
    let raised = runtime_error(py, error);
    let _ = raised.value(py).setattr("line_state", state);
    raised
}

fn poll_error(py: Python<'_>, error: anyhow::Error) -> PyErr {
    let line_kept = error.to_string() == UNDECODABLE_MESSAGE;
    let raised = runtime_error(py, error);
    if line_kept {
        let _ = raised.value(py).setattr("line_kept", true);
    }
    raised
}

fn runtime_error(py: Python<'_>, error: anyhow::Error) -> PyErr {
    let diagnostic = error
        .downcast_ref::<crate::rithmic_ledger::order_field_policy::NumericFieldDiagnostic>()
        .map(ToString::to_string)
        .or_else(|| {
            error
                .downcast_ref::<crate::rithmic_ledger::order_field_policy::QuantityFieldDiagnostic>(
                )
                .map(ToString::to_string)
        });
    let message = diagnostic
        .as_ref()
        .map(|value| format!("Rithmic order event failed: {value}"))
        .unwrap_or_else(|| format!("{error:#}"));
    let target = PyRuntimeError::new_err(message)
        .into_value(py)
        .into_bound(py)
        .into_any();
    let safe_cause = error
        .downcast_ref::<crate::rithmic_ledger::order_field_policy::NumericFieldDiagnostic>()
        .map(|value| value.safe_fields().5)
        .or_else(|| {
            error
                .downcast_ref::<crate::rithmic_ledger::order_field_policy::QuantityFieldDiagnostic>(
                )
                .map(|value| value.safe_fields().5)
        })
        .unwrap_or("unclassified");
    if let Ok(safe) = super::rithmic_diagnostic::safe_diagnostic(
        py,
        &error,
        "order_event",
        "rithmic_order_event_failed",
        safe_cause,
        false,
        None,
    ) {
        let _ = super::rithmic_diagnostic::attach_safe_diagnostic(&target, safe);
    }
    if let Some(diagnostic) = diagnostic {
        if target.setattr("diagnostic", diagnostic).is_err() {
            return PyRuntimeError::new_err("Rithmic order event failed");
        }
    }
    PyErr::from_value(target)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::rithmic_ledger::{ledger::Account, order_runtime::ScriptedSnapshot};

    #[test]
    fn lookup_hands_python_the_highest_attempt() {
        assert_eq!(highest_attempt(vec![1, 2, 3]), Some(3));
        assert_eq!(highest_attempt(Vec::<i32>::new()), None);
    }

    #[test]
    fn runtime_error_attaches_only_typed_safe_order_diagnostic() {
        let _project_import_guard = crate::binding::embedded_python_project_import_lock();
        Python::with_gil(|py| {
            let error =
                crate::rithmic_ledger::order_event::invalid_price_diagnostic_for_binding_test();
            let projected = runtime_error(py, error);
            let value = projected.value(py);
            let diagnostic = value
                .getattr("diagnostic")
                .unwrap()
                .extract::<String>()
                .unwrap();
            assert!(
                diagnostic.contains("template=352 context=live notify_type=1(STATUS) field=price")
            );
            assert!(!diagnostic.contains("BASKET_ID_SECRET_123"));
            assert!(!diagnostic.contains("ORDER_ID_SECRET_456"));
            assert!(!value.to_string().contains("BASKET_ID_SECRET_123"));

            let source = std::ffi::CString::new(
                r#"
import logging
import threading
from src.core.adapters.rithmic_adapter import RithmicExchangeAdapter

class CapturingHandler(logging.Handler):
    def __init__(self):
        super().__init__(logging.WARNING)
        self.messages = []
    def emit(self, record):
        self.messages.append(record.getMessage())

class Client:
    def poll_event(self):
        raise native_error

class AdapterProxy:
    _client_lock = threading.Lock()
    logger = logging.getLogger("RithmicAdapter")
    def _require_client(self):
        return Client()

def run(expected_field):
    logger = logging.getLogger("RithmicAdapter")
    logger.setLevel(logging.WARNING)
    handler = CapturingHandler()
    logger.addHandler(handler)
    try:
        caught = []
        try:
            RithmicExchangeAdapter.poll_order_event(AdapterProxy())
        except Exception as error:
            caught.append(error)
    finally:
        logger.removeHandler(handler)
    assert caught, "native exception was not raised"
    assert any("template=352 context=live" in message and f"field={expected_field}" in message for message in handler.messages), repr(handler.messages)
    assert all("BASKET_ID_SECRET_123" not in message for message in handler.messages), repr(handler.messages)
    assert all("ORDER_ID_SECRET_456" not in message for message in handler.messages), repr(handler.messages)
"#
                .trim()
                .to_string(),
            )
            .unwrap();
            let filename = std::ffi::CString::new("rithmic_live_warning_test.py").unwrap();
            let module_name = std::ffi::CString::new("rithmic_live_warning_test").unwrap();
            let module = pyo3::types::PyModule::from_code(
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
                .call1(("price",))
                .unwrap_or_else(|error| {
                    panic!("live warning integration failed: {}", error.value(py))
                });
            let quantity =
                crate::rithmic_ledger::order_event::invalid_quantity_diagnostic_for_binding_test(
                    -2,
                );
            let projected_quantity = runtime_error(py, quantity);
            module
                .setattr("native_error", projected_quantity.value(py))
                .unwrap();
            module
                .getattr("run")
                .unwrap()
                .call1(("quantity",))
                .unwrap_or_else(|error| {
                    panic!(
                        "live quantity warning integration failed: {}",
                        error.value(py)
                    )
                });
        });
    }

    #[test]
    fn python_boundary_parses_only_supported_side_and_order_type() {
        assert_eq!(parse_side("BUY").unwrap(), OrderSide::Buy);
        assert_eq!(parse_side("sell").unwrap(), OrderSide::Sell);
        assert!(parse_side("long").is_err());
        assert_eq!(parse_order_type("market").unwrap(), OrderType::Market);
        assert_eq!(parse_order_type("LIMIT").unwrap(), OrderType::Limit);
        assert!(parse_order_type("stop").is_err());
    }

    #[test]
    fn python_boundary_keeps_decimal_values_as_strings() {
        assert_eq!(
            decimal("20000.25", "price").unwrap().to_string(),
            "20000.25"
        );
        assert!(decimal("nan", "price").is_err());
    }

    #[test]
    fn sparse_order_event_binding_preserves_quantity_presence_and_native_context() {
        let event = OrderEvent {
            sequence: 9,
            account: AccountIdentity {
                fcm_id: "FCM".to_string(),
                ib_id: "IB".to_string(),
                account_id: "ACCOUNT".to_string(),
            },
            client_order_id: Some("client-1".to_string()),
            window_name: None,
            originator_window_name: None,
            basket_id: "basket-1".to_string(),
            original_basket_id: None,
            linked_basket_ids: None,
            exchange_order_id: None,
            exchange: "CME".to_string(),
            symbol: "NQU6".to_string(),
            status: "quantity_unresolved".to_string(),
            raw_status: Some("COMPLETE".to_string()),
            notification_type: "fill".to_string(),
            transaction_type: TransactionType::ShortSell,
            quantity: None,
            unfilled_quantity: Some(Decimal::ONE),
            price: None,
            trigger_price: None,
            price_type: None,
            bracket_type: None,
            last_fill_quantity: Some(Decimal::ONE),
            last_fill_price: Some(Decimal::new(25, 2)),
            cumulative_filled_quantity: Some(Decimal::ONE),
            cumulative_average_price: Some(Decimal::new(25, 2)),
            timestamp_ms: Some(1_700_000_000_000),
        };
        Python::with_gil(|py| {
            let projected = Py::new(py, PyOrderEvent::from(event)).unwrap();
            assert_eq!(
                projected
                    .getattr(py, "sequence")
                    .unwrap()
                    .extract::<u64>(py)
                    .unwrap(),
                9
            );
            assert_eq!(
                projected
                    .getattr(py, "status")
                    .unwrap()
                    .extract::<String>(py)
                    .unwrap(),
                "quantity_unresolved"
            );
            assert_eq!(
                projected
                    .getattr(py, "raw_status")
                    .unwrap()
                    .extract::<Option<String>>(py)
                    .unwrap()
                    .as_deref(),
                Some("COMPLETE")
            );
            assert_eq!(
                projected
                    .getattr(py, "quantity")
                    .unwrap()
                    .extract::<Option<String>>(py)
                    .unwrap(),
                None
            );
            assert_eq!(
                projected
                    .getattr(py, "unfilled_quantity")
                    .unwrap()
                    .extract::<Option<String>>(py)
                    .unwrap()
                    .as_deref(),
                Some("1")
            );
            assert_eq!(
                projected
                    .getattr(py, "transaction_type")
                    .unwrap()
                    .extract::<String>(py)
                    .unwrap(),
                "SHORT_SELL"
            );
        });
    }

    #[test]
    fn sparse_official_payload_reaches_durable_python_fill_pipeline() {
        let _project_import_guard = crate::binding::embedded_python_project_import_lock();
        use crate::rithmic_ledger::{
            order_event::decode_order_event,
            protocol::{exchange_order_notification::TransactionType, ExchangeOrderNotification},
        };
        use prost::Message;

        let encode = |total_fill: i32,
                      unfilled: i32,
                      raw_status: &str,
                      fill_price: f64,
                      average_price: f64| {
            let mut payload = Vec::new();
            ExchangeOrderNotification {
                template_id: 352,
                notify_type: Some(
                    crate::rithmic_ledger::protocol::exchange_order_notification::NotifyType::Fill
                        as i32,
                ),
                is_snapshot: Some(false),
                user_tag: Some("rithmic-client".to_string()),
                fcm_id: Some("FCM".to_string()),
                ib_id: Some("IB".to_string()),
                account_id: Some("ACCOUNT".to_string()),
                basket_id: Some("rithmic-basket".to_string()),
                exchange: Some("CME".to_string()),
                symbol: Some("NQU6".to_string()),
                status: Some(raw_status.to_string()),
                transaction_type: Some(TransactionType::Buy as i32),
                quantity: None,
                total_fill_size: Some(total_fill),
                total_unfilled_size: Some(unfilled),
                fill_size: Some(1),
                fill_price: Some(fill_price),
                avg_fill_price: Some(average_price),
                ..Default::default()
            }
            .encode(&mut payload)
            .unwrap();
            payload
        };
        let account = AccountIdentity {
            fcm_id: "FCM".to_string(),
            ib_id: "IB".to_string(),
            account_id: "ACCOUNT".to_string(),
        };
        let partial =
            decode_order_event(&encode(1, 1, "OPEN", 20_000.25, 20_000.25), &account).unwrap();
        let full =
            decode_order_event(&encode(2, 0, "COMPLETE", 20_001.25, 20_000.75), &account).unwrap();
        assert_eq!(partial.status, "quantity_unresolved");
        assert_eq!(partial.quantity, None);
        assert_eq!(full.status, "filled");
        assert_eq!(full.quantity, Some(Decimal::from(2)));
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
                repository_root.join("python-strategy/tests"),
            ] {
                paths
                    .call_method1("insert", (0, path.to_string_lossy().as_ref()))
                    .unwrap();
            }
            let native_partial = Py::new(py, PyOrderEvent::from(partial)).unwrap();
            let native_full = Py::new(py, PyOrderEvent::from(full)).unwrap();
            let probe = PyModule::import(py, "rithmic_native_pipeline_probe").unwrap();
            probe
                .getattr("verify_native_pipeline")
                .unwrap()
                .call1((native_partial, native_full))
                .unwrap();
        });
    }

    #[test]
    fn order_capabilities_describe_the_exit_identity_contract() {
        assert_eq!(
            rithmic_order_capabilities(),
            [
                "exit_position.window_name",
                "ledger_order.window_name",
                "ledger_order.originator_window_name",
            ]
        );
    }

    #[test]
    fn exit_position_keeps_the_two_argument_python_call_compatible() {
        Python::with_gil(|py| {
            let module = PyModule::new(py, "fluxtrade_core").unwrap();
            module.add_class::<PyOrderClient>().unwrap();
            let method = module
                .getattr("RithmicOrderClient")
                .unwrap()
                .getattr("exit_position")
                .unwrap();
            let signature = PyModule::import(py, "inspect")
                .unwrap()
                .call_method1("signature", (method,))
                .unwrap();

            assert_eq!(
                signature.str().unwrap().to_str().unwrap(),
                "(self, /, exchange, symbol, window_name=None)"
            );
        });
    }

    fn client(handle: OrderRuntimeHandle) -> Py<PyOrderClient> {
        Python::with_gil(|py| {
            let client = PyOrderClient {
                runtime: handle,
                profile: "test".to_string(),
            };
            Py::new(py, client).unwrap()
        })
    }

    #[test]
    fn a_refused_start_and_a_running_line_hand_python_their_state() {
        let path = "/registry/login-rejected.75.73.json";
        let error = crate::rithmic_ledger::order_session::latched_start_for_test(path.into());
        Python::with_gil(|py| {
            let raised = start_error(py, error);
            let state = raised.value(py).getattr("line_state").unwrap();
            let text = |field: &str| state.getattr(field).unwrap().extract::<String>().unwrap();
            assert_eq!(text("kind"), "stopped");
            assert_eq!(text("latch_path"), path);
            assert_eq!(
                text("summary"),
                "login refused; the latch stops ORDER and PNL"
            );
            assert!(text("cause").contains("latched"));
            assert!(state.getattr("since_ms").unwrap().extract::<i64>().unwrap() > 0);

            let raised = start_error(py, anyhow::anyhow!("already has an active session"));
            assert!(raised.value(py).getattr("line_state").unwrap().is_none());
        });
        let (handle, _next) = OrderRuntimeHandle::scripted(Duration::from_secs(1));
        let client = client(handle);
        Python::with_gil(|py| {
            assert!(client.getattr(py, "line_state").unwrap().is_none(py));
        });
    }

    #[test]
    fn a_close_is_written_while_a_snapshot_waits() {
        let (handle, mut next) = OrderRuntimeHandle::scripted(Duration::from_secs(10));
        let client = client(handle);
        let (reader, closer) = Python::with_gil(|py| (client.clone_ref(py), client.clone_ref(py)));
        let snapshot = std::thread::spawn(move || {
            Python::with_gil(|py| {
                let client = reader.borrow(py);
                client.snapshot(py, None, None, None).map(|_| ())
            })
        });
        let asked_snapshot = next(vec![]);
        let cancel = std::thread::spawn(move || {
            Python::with_gil(|py| closer.borrow(py).cancel(py, "basket".to_string()))
        });
        let (written, seen) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let _ = written.send(next(vec![]));
        });
        let asked_cancel = seen.recv_timeout(Duration::from_secs(3));
        drop(asked_snapshot);
        assert!(asked_cancel.is_ok(), "the close waited for the snapshot");
        drop(asked_cancel);
        assert!(snapshot.join().unwrap().is_err());
        assert!(cancel.join().unwrap().is_err());
    }

    fn identity() -> AccountIdentity {
        AccountIdentity {
            fcm_id: "FCM".into(),
            ib_id: "IB".into(),
            account_id: "ACCOUNT".into(),
        }
    }

    fn attempt(basket: &str) -> crate::rithmic_ledger::ledger::OrderSnapshot {
        crate::rithmic_ledger::ledger::OrderSnapshot {
            account: identity(),
            client_order_id: None,
            window_name: None,
            originator_window_name: None,
            exchange_order_id: None,
            basket_id: basket.into(),
            original_basket_id: None,
            linked_basket_ids: None,
            exchange: "CME".into(),
            symbol: "MNQZ6".into(),
            status: "open".into(),
            notification_type: None,
            completion_reason: None,
            report_text: None,
            transaction_type: TransactionType::Buy,
            quantity: Decimal::ONE,
            price: None,
            trigger_price: None,
            price_type: None,
            bracket_type: None,
            filled_quantity: None,
            unfilled_quantity: None,
            average_fill_price: None,
            timestamp_ms: None,
        }
    }

    fn gil_is_free() -> bool {
        let (held, free) = std::sync::mpsc::channel();
        std::thread::spawn(move || Python::with_gil(|_| held.send(())));
        free.recv_timeout(Duration::from_secs(2)).is_ok()
    }

    #[test]
    fn snapshot_hands_the_fill_window_to_the_line() {
        let (handle, mut next) = OrderRuntimeHandle::scripted(Duration::from_secs(10));
        let client = client(handle);
        let snapshot = std::thread::spawn(move || {
            Python::with_gil(|py| {
                let client = client.borrow(py);
                client.snapshot(py, None, Some((5, 9)), None).map(|_| ())
            })
        });
        let asked = next(vec![]);
        let window = asked
            .downcast_ref::<ScriptedSnapshot>()
            .map(|asked| asked.fill_window);
        drop(asked);
        assert!(snapshot.join().unwrap().is_err());
        assert_eq!(window, Some(Some((5, 9))));
    }

    #[test]
    fn snapshot_ends_at_the_callers_limit() {
        let (handle, mut next) = OrderRuntimeHandle::scripted(Duration::from_secs(10));
        let client = client(handle);
        let (done, answered) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            Python::with_gil(|py| {
                let client = client.borrow(py);
                let error = client.snapshot(py, None, None, Some(0.1)).err();
                let _ = done.send(error);
            })
        });
        let asked = next(vec![]);
        let answer = answered.recv_timeout(Duration::from_secs(3));
        drop(asked);
        assert!(answer.expect("the caller's limit was ignored").is_some());
    }

    #[test]
    fn cancel_and_lookups_leave_the_gil_free() {
        let (handle, mut next) = OrderRuntimeHandle::scripted(Duration::from_secs(10));
        let client = client(handle);
        type Call = fn(&PyOrderClient, Python<'_>) -> bool;
        let calls: [Call; 3] = [
            |client, py| client.cancel(py, "basket".into()).is_err(),
            |client, py| {
                client
                    .lookup(py, "id".into(), "CME".into(), "MNQZ6".into())
                    .is_err()
            },
            |client, py| {
                client
                    .lookup_attempts(py, "id".into(), "CME".into(), "MNQZ6".into())
                    .is_err()
            },
        ];
        for call in calls {
            let caller = Python::with_gil(|py| client.clone_ref(py));
            let waiting =
                std::thread::spawn(move || Python::with_gil(|py| call(&caller.borrow(py), py)));
            let (seen, command) = std::sync::mpsc::channel();
            let actor = std::thread::spawn(move || {
                let asked = next(vec![]);
                let _ = seen.send(());
                (next, asked)
            });
            command.recv_timeout(Duration::from_secs(2)).unwrap();
            let (returned, asked) = actor.join().unwrap();
            next = returned;
            let free = gil_is_free();
            drop(asked);
            assert!(free, "the call holds the GIL");
            waiting.join().unwrap();
        }
    }

    #[test]
    fn stop_and_resume_leave_the_gil_free() {
        let (handle, next) = OrderRuntimeHandle::scripted(Duration::from_secs(10));
        let client = client(handle);
        type Call = fn(&PyOrderClient, Python<'_>);
        let calls: [Call; 2] = [
            |client, py| assert!(client.resume_submissions(py, 1, 0).is_err()),
            |client, py| client.stop(py),
        ];
        let mut waiting = Vec::new();
        for call in calls {
            let caller = Python::with_gil(|py| client.clone_ref(py));
            let (called, started) = std::sync::mpsc::channel();
            waiting.push(std::thread::spawn(move || {
                Python::with_gil(|py| {
                    called.send(()).unwrap();
                    call(&caller.borrow(py), py);
                })
            }));
            started.recv().unwrap();
            assert!(gil_is_free(), "the call holds the GIL");
        }
        drop(next);
        for call in waiting {
            call.join().unwrap();
        }
    }

    #[test]
    fn start_pnl_uses_the_clients_profile_and_the_snapshots_account() {
        let (handle, _next) = OrderRuntimeHandle::scripted(Duration::from_secs(1));
        let client = client(handle);
        let stage = (
            Account {
                identity: identity(),
                name: None,
                currency: None,
            },
            vec![],
            vec![],
            vec![],
        );
        let snapshot = PyLedgerSnapshot::from_order_line(stage, 1);
        let (started, asked) = std::sync::mpsc::channel();
        Python::with_gil(|py| {
            let result =
                client
                    .borrow(py)
                    .start_pnl_with(py, &snapshot, move |profile, account| {
                        started.send((profile, account)).unwrap();
                        Err(anyhow::anyhow!("not started"))
                    });
            assert!(result.is_err());
        });
        assert_eq!(asked.recv().unwrap(), ("test".to_string(), identity()));
    }

    #[test]
    fn lookup_attempts_keeps_every_attempt_and_lookup_the_highest() {
        let (handle, mut next) = OrderRuntimeHandle::scripted(Duration::from_secs(5));
        let client = client(handle);
        let rows = move || vec![attempt("first"), attempt("second")];
        let actor = std::thread::spawn(move || {
            next(rows());
            next(rows());
        });
        Python::with_gil(|py| {
            let client = client.borrow(py);
            let ask = ("id".to_string(), "CME".to_string(), "MNQZ6".to_string());
            let all = client
                .lookup_attempts(py, ask.0.clone(), ask.1.clone(), ask.2.clone())
                .unwrap();
            let baskets: Vec<_> = all.iter().map(|row| row.basket_id.as_str()).collect();
            assert_eq!(baskets, ["first", "second"]);
            let highest = client.lookup(py, ask.0, ask.1, ask.2).unwrap().unwrap();
            assert_eq!(highest.basket_id, "second");
        });
        actor.join().unwrap();
    }

    #[test]
    fn an_order_line_snapshot_has_a_sequence_and_no_positions_or_history() {
        use crate::rithmic_ledger::ledger::FillSnapshot;

        let account = Account {
            identity: identity(),
            name: None,
            currency: Some("USD".into()),
        };
        Python::with_gil(|py| {
            let fill = FillSnapshot {
                account: identity(),
                basket_id: "basket-1".into(),
                exchange_order_id: None,
                fill_id: "fill-1".into(),
                exchange: "CME".into(),
                symbol: "MNQZ6".into(),
                transaction_type: "BUY".into(),
                fill_quantity: Decimal::ONE,
                fill_price: Decimal::new(2000025, 2),
                cumulative_filled_quantity: None,
                cumulative_average_price: None,
                timestamp_ms: None,
            };
            let stage = (account, vec![attempt("basket-1")], vec![], vec![fill]);
            let snapshot = Py::new(py, PyLedgerSnapshot::from_order_line(stage, 11)).unwrap();
            let snapshot = snapshot.bind(py);
            let sequence = snapshot.getattr("sequence").unwrap();
            assert_eq!(sequence.extract::<u64>().unwrap(), 11);
            assert!(snapshot.getattr("positions").is_err());
            assert!(snapshot.getattr("order_history").is_err());
            let text = |rows: &str, field: &str| {
                let rows = snapshot.getattr(rows).unwrap();
                assert_eq!(rows.len().unwrap(), 1);
                let row = rows.get_item(0).unwrap();
                row.getattr(field).unwrap().extract::<String>().unwrap()
            };
            assert_eq!(text("orders", "basket_id"), "basket-1");
            assert_eq!(text("orders", "quantity"), "1");
            assert_eq!(text("fills", "fill_id"), "fill-1");
            assert_eq!(text("fills", "fill_price"), "20000.25");
        });
    }

    mod diagnostic_tests;
    #[path = "failure_tests.rs"]
    mod failure_tests;
}

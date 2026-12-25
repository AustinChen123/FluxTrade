use super::rithmic_ledger::PyLedgerOrder;
use crate::rithmic_ledger::{
    ledger::TransactionType,
    order_command::{
        BracketOrder, ExitPosition, NewOrder, OrderAck, OrderSide, OrderType, ProtectionLeg,
        ProtectionModification,
    },
    order_event::OrderEvent,
    order_runtime::{OrderRuntimeHandle, UNDECODABLE_MESSAGE},
};
use pyo3::{exceptions::PyRuntimeError, exceptions::PyValueError, prelude::*};
use rust_decimal::Decimal;
use std::{str::FromStr, sync::Mutex};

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
        }
    }
}

#[pyclass(name = "RithmicOrderClient")]
pub struct PyOrderClient {
    runtime: Mutex<OrderRuntimeHandle>,
}

#[pymethods]
impl PyOrderClient {
    #[new]
    #[pyo3(signature = (profile, account_id=None))]
    fn new(py: Python<'_>, profile: String, account_id: Option<String>) -> PyResult<Self> {
        let _ = rustls::crypto::ring::default_provider().install_default();
        let runtime = py
            .allow_threads(|| OrderRuntimeHandle::start(profile, account_id))
            .map_err(|error| runtime_error(py, error))?;
        Ok(Self {
            runtime: Mutex::new(runtime),
        })
    }

    #[getter]
    fn is_connected(&self) -> PyResult<bool> {
        Ok(self.lock_runtime()?.is_connected())
    }

    /// Successful (re)connect count. A strictly higher value than a previously
    /// observed one means the order session reconnected in between, which the
    /// engine uses to trigger owned-order reconciliation.
    fn connection_generation(&self) -> PyResult<u64> {
        Ok(self.lock_runtime()?.connection_generation())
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
        py.allow_threads(|| {
            runtime
                .lock()
                .map_err(|_| anyhow::anyhow!("Rithmic order runtime lock is unavailable"))?
                .submit(order)
        })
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
        py.allow_threads(|| {
            runtime
                .lock()
                .map_err(|_| anyhow::anyhow!("Rithmic order runtime lock is unavailable"))?
                .submit_bracket(order)
        })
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
        py.allow_threads(|| {
            runtime
                .lock()
                .map_err(|_| anyhow::anyhow!("Rithmic order runtime lock is unavailable"))?
                .modify(modification)
        })
        .map(|()| true)
        .map_err(|error| runtime_error(py, error))
    }

    fn cancel(&self, py: Python<'_>, basket_id: String) -> PyResult<bool> {
        let runtime = &self.runtime;
        py.allow_threads(|| {
            runtime
                .lock()
                .map_err(|_| anyhow::anyhow!("Rithmic order runtime lock is unavailable"))?
                .cancel(basket_id)
        })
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
        py.allow_threads(|| {
            runtime
                .lock()
                .map_err(|_| anyhow::anyhow!("Rithmic order runtime lock is unavailable"))?
                .exit_position(position)
        })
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
        py.allow_threads(|| {
            runtime
                .lock()
                .map_err(|_| anyhow::anyhow!("Rithmic order runtime lock is unavailable"))?
                .lookup(client_order_id, exchange, symbol)
        })
        .map(|attempts| highest_attempt(attempts).map(PyLedgerOrder::from))
        .map_err(|error| runtime_error(py, error))
    }

    fn poll_event(&self, py: Python<'_>) -> PyResult<Option<PyOrderEvent>> {
        self.lock_runtime()?
            .try_next_event()
            .map(|event| event.map(PyOrderEvent::from))
            .map_err(|error| poll_error(py, error))
    }
}

impl PyOrderClient {
    fn lock_runtime(&self) -> PyResult<std::sync::MutexGuard<'_, OrderRuntimeHandle>> {
        self.runtime
            .lock()
            .map_err(|_| PyRuntimeError::new_err("Rithmic order runtime lock is unavailable"))
    }
}

fn highest_attempt<T>(ascending: Vec<T>) -> Option<T> {
    ascending.into_iter().last()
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
        use crate::rithmic_ledger::ledger::AccountIdentity;

        let event = OrderEvent {
            sequence: 0,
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
            ledger::AccountIdentity,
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

    mod diagnostic_tests;
    #[path = "failure_tests.rs"]
    mod failure_tests;
}

#[path = "connector/rithmic/codec.rs"]
mod codec;

#[path = "connector/rithmic/config.rs"]
mod config;

#[path = "connector/rithmic/capture.rs"]
#[allow(dead_code)]
mod capture;

#[path = "connector/rithmic/ledger.rs"]
pub(crate) mod ledger;

#[path = "connector/rithmic/login_ledger.rs"]
pub(crate) mod login_ledger;

#[path = "connector/rithmic/session_registry.rs"]
#[allow(dead_code)] // R1b-2 wires reservations into the shared connect path.
pub(crate) mod session_registry;

#[path = "connector/rithmic/ledger_runtime.rs"]
pub(crate) mod ledger_runtime;

#[cfg(test)]
#[path = "connector/rithmic/history.rs"]
mod history;

#[cfg(test)]
#[path = "connector/rithmic/history_runtime.rs"]
pub(crate) mod history_runtime;

#[cfg(test)]
#[path = "connector/rithmic/front_month.rs"]
mod front_month;

#[cfg(test)]
#[path = "connector/rithmic/front_month_runtime.rs"]
pub(crate) mod front_month_runtime;

#[allow(dead_code)]
pub(crate) fn initialize_capture_owner() {
    capture::initialize_process_capture();
}

pub(crate) fn shutdown_capture_owner() {
    capture::shutdown_process_capture();
}

#[path = "connector/rithmic/last_trade_snapshot.rs"]
pub(crate) mod last_trade_snapshot;

#[path = "connector/rithmic/order.rs"]
pub(crate) mod order;

#[path = "connector/rithmic/order_command.rs"]
pub(crate) mod order_command;

#[path = "connector/rithmic/order_dispatch.rs"]
mod order_dispatch;

#[path = "connector/rithmic/order_event.rs"]
pub(crate) mod order_event;

#[path = "connector/rithmic/order_field_policy.rs"]
pub(crate) mod order_field_policy;

#[path = "connector/rithmic/order_pending.rs"]
mod order_pending;

#[path = "connector/rithmic/order_runtime.rs"]
pub(crate) mod order_runtime;

#[path = "connector/rithmic/order_session.rs"]
pub(crate) mod order_session;

#[path = "connector/rithmic/pnl_runtime.rs"]
pub(crate) mod pnl_runtime;

#[path = "connector/rithmic/market.rs"]
#[allow(dead_code)]
pub(crate) mod market;

#[path = "connector/rithmic/profile_lock.rs"]
pub(crate) mod profile_lock;

#[path = "connector/rithmic/logout_finisher.rs"]
#[allow(dead_code)]
pub(crate) mod logout_finisher;

#[allow(dead_code, clippy::enum_variant_names, clippy::tabs_in_doc_comments)]
pub(crate) mod protocol {
    include!(concat!(env!("OUT_DIR"), "/rti.rs"));
}

#[path = "connector/rithmic/session.rs"]
#[allow(dead_code)]
pub(crate) mod session;

#[path = "connector/rithmic/transport.rs"]
#[allow(dead_code)]
mod transport;

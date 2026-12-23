#[allow(dead_code)]
mod bar;

#[allow(dead_code)]
mod codec;

#[allow(dead_code)]
pub(crate) mod collect;

#[allow(dead_code)]
pub(super) mod capture;

#[allow(dead_code)]
mod config;

pub(crate) mod emergency;

mod front_month;

pub(crate) mod front_month_runtime;

#[allow(dead_code)]
mod history;

pub(crate) mod history_runtime;

#[allow(dead_code)]
mod lake;

#[cfg(test)]
#[path = "last_trade_snapshot.rs"]
pub(crate) mod last_trade_snapshot;

#[allow(dead_code)]
mod ledger;

mod login_ledger;

#[allow(dead_code)] // R1b-2 wires reservations into the shared connect path.
mod session_registry;

pub(crate) mod ledger_runtime;

#[allow(dead_code)]
mod order;

#[allow(dead_code)]
mod order_command;

mod order_dispatch;

mod order_event;

mod order_field_policy;

mod order_pending;

mod order_session;

#[allow(dead_code)]
pub(crate) mod order_runtime;

#[cfg(test)]
mod recorded_replay_tests;

mod profile_lock;

#[allow(dead_code)] // first production caller: R2g2
pub(crate) mod logout_finisher;

pub(crate) mod live;

#[allow(dead_code)]
mod market;

#[allow(dead_code, clippy::enum_variant_names, clippy::tabs_in_doc_comments)]
pub(crate) mod protocol {
    include!(concat!(env!("OUT_DIR"), "/rti.rs"));
}

#[allow(dead_code)]
mod session;
#[cfg(test)]
pub(crate) use session::handshake_rejection_with_contexts;
pub(crate) use session::is_fatal_session_error;
pub(crate) use session::is_handshake_rejection;

#[allow(dead_code)]
mod transport;
pub(crate) use transport::PayloadFailure;
pub(crate) use transport::{error_after_stable_connection, is_controlled_halt};
#[cfg(test)]
pub(crate) use transport::{mark_test_stable_connection, PayloadFailureKind};

#[cfg(test)]
mod tests {
    use super::protocol::{RequestHeartbeat, RequestLogin};

    #[test]
    fn generated_v2_protocol_contains_login_and_heartbeat_messages() {
        let login = RequestLogin {
            template_id: 10,
            ..Default::default()
        };
        let heartbeat = RequestHeartbeat {
            template_id: 18,
            ..Default::default()
        };

        assert_eq!(login.template_id, 10);
        assert_eq!(heartbeat.template_id, 18);
    }
}

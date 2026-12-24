use std::time::Duration;

#[cfg(feature = "rithmic")]
const RITHMIC_TERMINAL_RESTART_COOLDOWN: Duration = Duration::from_secs(3_600);
#[cfg(feature = "rithmic")]
const RITHMIC_CONTROLLED_HALT_COOLDOWN: Duration = Duration::from_secs(14_400);

#[derive(Clone, Copy)]
pub(crate) struct ConnectorTerminalPolicy {
    #[cfg(feature = "rithmic")]
    rithmic_enabled: bool,
}

impl ConnectorTerminalPolicy {
    pub(crate) fn new(enabled_exchanges: &[String]) -> Self {
        #[cfg(not(feature = "rithmic"))]
        let _ = enabled_exchanges;
        Self {
            #[cfg(feature = "rithmic")]
            rithmic_enabled: enabled_exchanges.iter().any(|value| value == "rithmic"),
        }
    }

    pub(crate) fn restart_cooldown(&self, error: &anyhow::Error) -> Option<Duration> {
        #[cfg(feature = "rithmic")]
        if self.rithmic_enabled && super::rithmic::is_fatal_session_error(error) {
            return Some(RITHMIC_TERMINAL_RESTART_COOLDOWN);
        }
        #[cfg(feature = "rithmic")]
        if self.rithmic_enabled && super::rithmic::is_controlled_halt(error) {
            return Some(RITHMIC_CONTROLLED_HALT_COOLDOWN);
        }
        let _ = error;
        None
    }

    pub(crate) fn restart_episode_was_stable(&self, error: &anyhow::Error) -> bool {
        #[cfg(feature = "rithmic")]
        if self.rithmic_enabled {
            return super::rithmic::error_after_stable_connection(error);
        }
        #[cfg(not(feature = "rithmic"))]
        let _ = error;
        false
    }
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) struct ConnectorTerminalDiagnostic {
    pub(crate) component: &'static str,
    pub(crate) operation: &'static str,
    pub(crate) stage: &'static str,
    pub(crate) template_id: String,
    pub(crate) payload_len: String,
    pub(crate) stable_error_code: &'static str,
    pub(crate) disposition: &'static str,
    pub(crate) state_effect: &'static str,
    pub(crate) safe_cause: &'static str,
}

pub(crate) fn classify(error: &anyhow::Error) -> Option<ConnectorTerminalDiagnostic> {
    if let Some(failure) = error
        .chain()
        .find_map(|cause| cause.downcast_ref::<super::binance::BinanceTaskFailure>())
    {
        return Some(stream_task_diagnostic(
            "binance",
            failure.task(),
            failure.stable_error_code(),
            failure.safe_cause(),
        ));
    }
    if let Some(failure) = error
        .chain()
        .find_map(|cause| cause.downcast_ref::<super::backpack::BackpackTaskFailure>())
    {
        return Some(stream_task_diagnostic(
            "backpack",
            failure.task(),
            failure.stable_error_code(),
            failure.safe_cause(),
        ));
    }
    if let Some(failure) = error
        .chain()
        .find_map(|cause| cause.downcast_ref::<super::bybit::BybitTaskFailure>())
    {
        return Some(stream_task_diagnostic(
            "bybit",
            failure.task(),
            failure.stable_error_code(),
            failure.safe_cause(),
        ));
    }
    #[cfg(feature = "rithmic")]
    if let Some(failure) = error
        .chain()
        .find_map(|cause| cause.downcast_ref::<super::rithmic::PayloadFailure>())
    {
        return Some(ConnectorTerminalDiagnostic {
            component: "rithmic",
            operation: failure.operation(),
            stage: failure.stage(),
            template_id: failure
                .template_id()
                .map_or_else(|| "unknown".to_string(), |value| value.to_string()),
            payload_len: failure
                .payload_len()
                .map_or_else(|| "unknown".to_string(), |value| value.to_string()),
            stable_error_code: failure.stable_error_code(),
            disposition: failure.disposition(),
            state_effect: failure.state_effect(),
            safe_cause: failure.safe_cause(),
        });
    }
    #[cfg(feature = "rithmic")]
    if error.chain().any(super::rithmic::is_handshake_rejection) {
        return Some(ConnectorTerminalDiagnostic {
            component: "rithmic",
            operation: "handshake",
            stage: "handshake",
            template_id: "unknown".to_string(),
            payload_len: "unknown".to_string(),
            stable_error_code: "rithmic_handshake_rejected",
            disposition: "fatal_service_exit",
            state_effect: "session_failed",
            safe_cause: "Rithmic handshake rejected",
        });
    }
    None
}

fn stream_task_diagnostic(
    component: &'static str,
    stage: &'static str,
    stable_error_code: &'static str,
    safe_cause: &'static str,
) -> ConnectorTerminalDiagnostic {
    ConnectorTerminalDiagnostic {
        component,
        operation: "stream_task",
        stage,
        template_id: "unknown".to_string(),
        payload_len: "unknown".to_string(),
        stable_error_code,
        disposition: "fatal_service_exit",
        state_effect: "process_exit",
        safe_cause,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn non_connector_error_is_not_claimed() {
        assert_eq!(classify(&anyhow::anyhow!("generic failure")), None);
    }

    #[cfg(feature = "rithmic")]
    #[test]
    fn only_enabled_fatal_rithmic_sessions_receive_restart_cooldown() {
        let fatal = super::super::rithmic::handshake_rejection_with_contexts();
        let controlled_halt = anyhow::Error::new(super::super::rithmic::PayloadFailure::new(
            super::super::rithmic::PayloadFailureKind::RolloverRequired,
        ));
        let generic = anyhow::anyhow!("generic connector failure");
        let enabled = ConnectorTerminalPolicy::new(&["rithmic".to_string()]);
        let disabled = ConnectorTerminalPolicy::new(&["binance".to_string()]);

        assert_eq!(
            enabled.restart_cooldown(&fatal),
            Some(Duration::from_secs(3_600))
        );
        assert_eq!(disabled.restart_cooldown(&fatal), None);
        assert_eq!(
            enabled.restart_cooldown(&controlled_halt),
            Some(Duration::from_secs(14_400))
        );
        assert_eq!(disabled.restart_cooldown(&controlled_halt), None);
        assert_eq!(enabled.restart_cooldown(&generic), None);

        let stable_fatal = super::super::rithmic::mark_test_stable_connection(
            super::super::rithmic::handshake_rejection_with_contexts(),
        );
        assert!(enabled.restart_episode_was_stable(&stable_fatal));
        assert!(!disabled.restart_episode_was_stable(&stable_fatal));
        assert!(!enabled.restart_episode_was_stable(&fatal));
    }

    #[cfg(feature = "rithmic")]
    #[test]
    fn latched_login_refusal_cools_down_like_a_fatal_session() {
        use crate::runtime_supervisor::{
            mark_terminal_restart_cooldown, terminal_restart_decision, TerminalRestartDecision,
        };
        let error = super::super::rithmic::PayloadFailureKind::latched_login_refusal()
            .context("Rithmic live session failed");
        let cooldown = ConnectorTerminalPolicy::new(&["rithmic".to_string()])
            .restart_cooldown(&error)
            .expect("a latch refusal must not end the process");

        assert_eq!(cooldown, Duration::from_secs(3_600));
        assert_eq!(
            terminal_restart_decision(&mark_terminal_restart_cooldown(error, cooldown, false), 0),
            TerminalRestartDecision::Cooldown {
                attempt: 1,
                delay: cooldown
            }
        );
    }

    #[cfg(feature = "rithmic")]
    #[test]
    fn quota_login_refusal_cools_down_like_a_fatal_session() {
        use crate::runtime_supervisor::{
            mark_terminal_restart_cooldown, terminal_restart_decision, TerminalRestartDecision,
        };
        let error = super::super::rithmic::PayloadFailureKind::quota_login_refusal()
            .context("Rithmic live session failed");
        let cooldown = ConnectorTerminalPolicy::new(&["rithmic".to_string()])
            .restart_cooldown(&error)
            .expect("a quota refusal must not end the process");

        assert_eq!(cooldown, Duration::from_secs(3_600));
        assert_eq!(
            terminal_restart_decision(&mark_terminal_restart_cooldown(error, cooldown, false), 0),
            TerminalRestartDecision::Cooldown {
                attempt: 1,
                delay: cooldown
            }
        );
    }

    #[test]
    fn provider_precedence_prefers_outer_binance_failure() {
        let source = anyhow::Error::new(super::super::backpack::BackpackTaskFailure::task_error(
            "candles",
            anyhow::anyhow!("inner failure"),
        ));
        let error = anyhow::Error::new(super::super::binance::BinanceTaskFailure::task_error(
            "trades", source,
        ));

        assert_eq!(classify(&error).unwrap().component, "binance");
    }
}

from decimal import Decimal
from types import SimpleNamespace
from typing import Any
from unittest.mock import MagicMock, patch

import pytest

from src.core.adapters.rithmic_order_event_stream import (
    RithmicOrderEventStreamService,
    alert_line_change,
)
from src.core.adapters.rithmic_adapter import RithmicUnmappedOrderEvent
from src.core.interfaces.exchange import ExchangeOrderEvent
from src.core.position_book import SnapshotMark


def _service(adapter, **overrides):
    dependencies = {
        "adapter": adapter,
        "stop_event": MagicMock(),
        "is_running": MagicMock(side_effect=[True, False]),
        "publish_worker": MagicMock(),
        "reconcile_if_needed": MagicMock(return_value=True),
        "process_event": MagicMock(return_value={"action": "updated"}),
        "lockdown": MagicMock(),
        "assert_runtime_leadership": MagicMock(),
        "halt_submissions": MagicMock(),
        "on_runtime_started": MagicMock(return_value=True),
        "logger": MagicMock(),
    }
    dependencies["stop_event"].is_set.return_value = False
    dependencies.update(overrides)
    return RithmicOrderEventStreamService(**dependencies), dependencies


def test_start_failure_halts_and_preserves_original_exception() -> None:
    error = RuntimeError("start failed")
    adapter = MagicMock()
    adapter.start_order_event_stream.side_effect = error
    owner, dependencies = _service(adapter)

    with pytest.raises(RuntimeError) as raised:
        owner.start()

    assert raised.value is error
    dependencies["halt_submissions"].assert_called_once_with()
    dependencies["on_runtime_started"].assert_not_called()
    dependencies["publish_worker"].assert_not_called()


def test_recovery_start_failure_preserves_existing_reconcile_gate_only() -> None:
    error = RuntimeError("provider unavailable")
    adapter = MagicMock()
    adapter.start_order_event_stream.side_effect = error
    owner, dependencies = _service(adapter)

    with pytest.raises(RuntimeError) as raised:
        owner.start(halt_on_failure=False)

    assert raised.value is error
    dependencies["halt_submissions"].assert_not_called()
    dependencies["on_runtime_started"].assert_not_called()
    dependencies["publish_worker"].assert_not_called()


def test_start_publishes_current_worker_before_starting_it() -> None:
    calls: list[str] = []
    adapter = MagicMock()
    adapter.start_order_event_stream.side_effect = lambda: calls.append("adapter_start")
    stop_event = MagicMock()
    stop_event.clear.side_effect = lambda: calls.append("clear_stop")

    class Worker:
        def __init__(self, *, target, name, daemon):
            calls.append("construct_worker")

        def start(self):
            calls.append("start_worker")

    owner, _ = _service(
        adapter,
        stop_event=stop_event,
        on_runtime_started=MagicMock(
            side_effect=lambda: calls.append("runtime_started") or True
        ),
        publish_worker=MagicMock(
            side_effect=lambda worker: calls.append("publish_worker")
        ),
    )

    with patch(
        "src.core.adapters.rithmic_order_event_stream.threading.Thread",
        Worker,
    ):
        assert owner.start() is True

    assert calls == [
        "adapter_start",
        "runtime_started",
        "clear_stop",
        "construct_worker",
        "publish_worker",
        "start_worker",
    ]


def test_unresolved_reconnect_waits_without_polling() -> None:
    adapter = MagicMock()
    owner, dependencies = _service(
        adapter,
        reconcile_if_needed=MagicMock(return_value=False),
    )

    owner._run()

    adapter.poll_order_event.assert_not_called()
    dependencies["process_event"].assert_not_called()
    dependencies["stop_event"].wait.assert_called_once_with(1.0)


def test_empty_poll_waits_without_processing() -> None:
    adapter = MagicMock()
    adapter.poll_order_event.return_value = None
    owner, dependencies = _service(adapter)

    owner._run()

    dependencies["process_event"].assert_not_called()
    dependencies["stop_event"].wait.assert_called_once_with(0.05)


def test_safe_zero_fill_terminal_application_completes_without_lockdown() -> None:
    event = ExchangeOrderEvent(
        status="canceled",
        product_id="RITHMIC:NQ-202609",
        client_order_id="protective-sl",
        exchange_order_id="exchange-sl",
        cumulative_filled_quantity=Decimal("0"),
    )
    adapter = MagicMock()
    adapter.poll_order_event.return_value = event
    owner, dependencies = _service(
        adapter,
        process_event=MagicMock(return_value={"action": "applied"}),
    )

    owner._run()

    dependencies["process_event"].assert_called_once_with(event)
    dependencies["lockdown"].assert_not_called()
    dependencies["halt_submissions"].assert_not_called()


@pytest.mark.parametrize(
    ("leadership", "expected_poll_calls", "expected_process_calls"),
    [
        ([RuntimeError("before reconnect")], 0, 0),
        ([None, RuntimeError("after poll")], 1, 0),
        ([None, None, RuntimeError("after process")], 1, 1),
    ],
    ids=["before-reconnect", "after-poll", "after-process"],
)
def test_leadership_fences_stop_before_the_next_side_effect(
    leadership,
    expected_poll_calls,
    expected_process_calls,
) -> None:
    event = SimpleNamespace(product_id="RITHMIC:NQ-202609")
    adapter = MagicMock()
    adapter.poll_order_event.return_value = event
    owner, dependencies = _service(
        adapter,
        assert_runtime_leadership=MagicMock(side_effect=leadership),
        process_event=MagicMock(return_value={"action": "unresolved"}),
    )

    owner._run()

    assert adapter.poll_order_event.call_count == expected_poll_calls
    assert dependencies["process_event"].call_count == expected_process_calls
    dependencies["lockdown"].assert_not_called()
    dependencies["halt_submissions"].assert_called_once_with()


def test_unknown_order_enters_drift_owner_and_worker_continues() -> None:
    event = SimpleNamespace(
        product_id="RITHMIC:NQ-202609",
        client_order_id="manual-order",
        exchange_order_id="basket-manual",
        raw={"account_id": "ACCOUNT", "exchange": "CME", "symbol": "NQU6"},
    )
    adapter = MagicMock()
    adapter.poll_order_event.return_value = event
    owner, dependencies = _service(
        adapter,
        process_event=MagicMock(return_value={"action": "unknown_order"}),
    )

    owner._run()

    dependencies["lockdown"].assert_called_once_with(
        "rithmic_external_order_detected: account_id=ACCOUNT exchange=CME "
        "symbol=NQU6 client_order_id=manual-order "
        "exchange_order_id=basket-manual"
    )
    dependencies["halt_submissions"].assert_not_called()


def test_unsafe_action_enters_drift_owner_with_exact_identity() -> None:
    event = SimpleNamespace(
        product_id="RITHMIC:NQ-202609",
        client_order_id="owned-order",
        exchange_order_id="basket-1",
        raw=None,
    )
    adapter = MagicMock()
    adapter.poll_order_event.return_value = event
    owner, dependencies = _service(
        adapter,
        process_event=MagicMock(
            return_value={"action": "unresolved_missing_fill_price"}
        ),
    )

    owner._run()

    dependencies["lockdown"].assert_called_once_with(
        "rithmic_order_event_requires_reconciliation: "
        "action=unresolved_missing_fill_price product_id=RITHMIC:NQ-202609 "
        "client_order_id=owned-order exchange_order_id=basket-1"
    )


def test_unmapped_event_enters_external_order_drift_and_continues() -> None:
    adapter = MagicMock()
    adapter.poll_order_event.side_effect = RithmicUnmappedOrderEvent(
        account_id="ACCOUNT",
        exchange="CME",
        symbol="ESZ6",
    )
    owner, dependencies = _service(adapter)

    owner._run()

    dependencies["lockdown"].assert_called_once_with(
        "rithmic_external_order_detected: account_id=ACCOUNT exchange=CME "
        "symbol=ESZ6 client_order_id=unknown exchange_order_id=unknown"
    )
    dependencies["halt_submissions"].assert_not_called()


def test_leadership_loss_during_unmapped_handling_stops_without_lockdown() -> None:
    adapter = MagicMock()
    adapter.poll_order_event.side_effect = RithmicUnmappedOrderEvent(
        account_id="ACCOUNT",
        exchange="CME",
        symbol="ESZ6",
    )
    leadership = MagicMock(side_effect=[None, RuntimeError("leadership lost")])
    owner, dependencies = _service(
        adapter,
        assert_runtime_leadership=leadership,
    )

    owner._run()

    dependencies["lockdown"].assert_not_called()
    dependencies["halt_submissions"].assert_not_called()


def test_terminal_loop_failure_logs_once_halts_and_stops_worker() -> None:
    adapter = MagicMock()
    error = RuntimeError("account_id=ACCOUNT_SECRET exception-text")
    setattr(
        error,
        "safe_diagnostic",
        {
            "schema_version": 1,
            "source_stage": "order_event",
            "stable_error_code": "rithmic_order_event_failed",
            "safe_cause": "unclassified",
            "retryable": False,
        },
    )
    adapter.poll_order_event.side_effect = error
    calls: list[str] = []
    dispatcher = MagicMock()
    dispatcher.submit.side_effect = lambda diagnostic: calls.append("diagnostic")
    owner, dependencies = _service(
        adapter,
        halt_submissions=MagicMock(side_effect=lambda: calls.append("halt")),
        diagnostic_dispatcher=dispatcher,
    )

    owner._run()

    dependencies["logger"].error.assert_called_once_with(
        "Exchange order event stream failed; submissions remain halted"
    )
    dependencies["halt_submissions"].assert_called_once_with()
    dispatcher.submit.assert_called_once()
    submitted = dispatcher.submit.call_args.args[0]
    assert submitted is not None
    assert submitted.as_dict() == {
        "schema_version": 1,
        "source_stage": "order_event",
        "stable_error_code": "rithmic_order_event_failed",
        "safe_cause": "unclassified",
        "retryable": False,
    }
    assert calls == ["halt", "diagnostic"]
    assert "ACCOUNT_SECRET" not in str(dependencies["logger"].mock_calls)
    assert "exception-text" not in str(dependencies["logger"].mock_calls)


def _fill(runtime: int, sequence: int) -> ExchangeOrderEvent:
    return ExchangeOrderEvent(
        status="partially_filled",
        product_id="RITHMIC:NQ-202609",
        exchange_order_id="basket-1",
        cumulative_filled_quantity=Decimal(1),
        raw={"native_runtime": runtime, "native_sequence": sequence},
    )


@pytest.mark.parametrize(
    ("applied", "event", "processed"),
    [
        (True, _fill(2, 6), False),
        (True, _fill(2, 8), True),
        (True, _fill(1, 6), True),
        (False, _fill(2, 6), True),
        (False, ExchangeOrderEvent("open", "RITHMIC:NQ-202609"), True),
    ],
    ids=["older", "newer", "other-client", "no-snapshot", "no-snapshot-no-numbers"],
)
def test_only_an_event_older_than_the_applied_snapshot_is_skipped(
    applied, event, processed
) -> None:
    adapter = MagicMock()
    adapter.poll_order_event.return_value = event
    owner, dependencies = _service(
        adapter, process_event=MagicMock(return_value={"action": "applied"})
    )
    if applied:
        owner.live_snapshot_applied(SnapshotMark.of([_fill(2, 7)], 2, 7))

    owner._run()

    assert dependencies["process_event"].called is processed
    dependencies["lockdown"].assert_not_called()
    dependencies["halt_submissions"].assert_not_called()


def test_the_event_after_a_skipped_one_is_processed() -> None:
    adapter = MagicMock()
    old, new = _fill(2, 6), _fill(2, 8)
    adapter.poll_order_event.side_effect = [old, new]
    owner, dependencies = _service(
        adapter,
        is_running=MagicMock(side_effect=[True, True, False]),
        process_event=MagicMock(return_value={"action": "applied"}),
    )
    owner.live_snapshot_applied(SnapshotMark.of([_fill(2, 7)], 2, 7))

    owner._run()

    dependencies["process_event"].assert_called_once_with(new)


def _state(kind: str, since_ms: int = 1, cause: str = "why", latch: str | None = None) -> Any:
    return SimpleNamespace(
        kind=kind,
        summary=f"summary of {kind}",
        since_ms=since_ms,
        cause=cause,
        latch_path=latch,
    )


def test_one_alert_per_change_of_a_line_state() -> None:
    sink = MagicMock()
    last = None

    def poll(state, times=10) -> int:
        nonlocal last
        before = sink.emit.call_count
        for _ in range(times):
            last = alert_line_change(sink, "ORDER", state, last)
        return sink.emit.call_count - before

    quota = "waiting_for_login_quota"
    forced = "reconnected_after_forced_logout"
    assert poll(None) == 0
    assert poll(_state(quota)) == 1
    assert poll(_state(quota, cause="again")) == 0
    assert poll(_state("waiting_for_session", 2)) == 1
    assert poll(_state(forced, 3)) == 1
    assert poll(_state(forced, 4)) == 1
    assert poll(None) == 0
    assert poll(_state(quota, 5)) == 1
    assert poll(_state("stopped", 6, "no open trade routes")) == 1
    assert poll(_state("stopped", 7, "no open trade routes")) == 0
    assert poll(_state("stopped", 8, "other")) == 1
    assert poll(None) == 0
    assert poll(_state("stopped", 9, "other")) == 1
    texts = [call.args[0].reason for call in sink.emit.call_args_list]
    assert texts[0] == "ORDER summary of waiting_for_login_quota"
    assert all(text.startswith("ORDER ") for text in texts)
    assert len(set(texts)) == 4


@pytest.mark.parametrize(
    "user", ["lt-example", "trader.with.a.very.long.name@example-mail.com"]
)
def test_a_refused_login_names_the_folder_and_no_login_once(user, caplog) -> None:
    sink = MagicMock()
    system = "Rithmic Paper Trading"
    folder = "/Volumes/Dev/FluxTrade/credentials/production/rithmic-sessions"
    path = f"{folder}/login-rejected.{user.encode().hex()}.{system.encode().hex()}.json"
    last = None
    for cause in (f"latched in {path}: 13", f"latched in {path}"):
        state = _state("stopped", 1, cause, path)
        state.summary = "login refused; the latch stops ORDER and PNL"
        last = alert_line_change(sink, "ORDER", state, last)

    [call] = sink.emit.call_args_list
    alert = call.args[0]
    assert alert.event_type == "rithmic_line_state"
    assert alert.severity == "critical"
    assert alert.reason == (
        "ORDER login refused; the latch stops ORDER and PNL: "
        f"{folder}/login-rejected.*.json"
    )
    assert f"latched in {path}: 13" in caplog.text


def test_the_full_cause_goes_to_the_log_only(caplog) -> None:
    sink = MagicMock()
    alert_line_change(sink, "PNL", _state("stopped", 1, "no permission for USER"), None)

    assert sink.emit.call_args.args[0].reason == "PNL summary of stopped"
    assert "PNL line state: no permission for USER" in caplog.text

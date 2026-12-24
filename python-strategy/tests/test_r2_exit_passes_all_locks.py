import logging
import sys
from time import monotonic, sleep
from concurrent.futures import ThreadPoolExecutor
from decimal import Decimal
from threading import Event, Thread, enumerate as threads
from typing import Any
from unittest.mock import Mock

import pytest
import test_r2_boot_provenance as startup
from test_r2_boot_provenance import DRIFT, LOCK, STOP

from src.core.execution_submission_gate import ExecutionSubmissionGate
from src.core.interfaces.exchange import ExchangeError
from src.core.adapters.rithmic_emergency_flatten import RithmicEmergencyFlattenService
from src.core.adapters.rithmic_external_order_drift import (
    RithmicExternalOrderDriftService,
)
from src.core.adapters.rithmic_order_event_lifecycle import (
    RithmicOrderEventLifecycleGate,
)
from src.core.adapters.rithmic_portfolio_exit import RithmicPortfolioExitService
from src.core.adapters.rithmic_runtime_composition import build_rithmic_runtime_owners
from src.core.adapters.rithmic_strategy_exit import RithmicStrategyExitService
from src.core.models import OrderSide, OrderStatus, PositionSide, SignalType

boot = startup.boot
_EXIT = {"signal": Mock(), "resend": Mock()}


def _eventually(predicate, timeout=3.0):
    deadline = monotonic() + timeout
    while monotonic() < deadline:
        if predicate():
            return True
        sleep(0.01)
    return predicate()


@pytest.mark.parametrize("native", [False, True])
@pytest.mark.parametrize(
    "lock", ["operator", "drift", "reconcile", "stream", "unsourced", "verification"]
)
@pytest.mark.parametrize("action", ["exit", "entry", "increase", "oversize"])
def test_exit_passes_all_locks(
    boot, mock_exchange_adapter, signal_factory, position_factory, lock, action, native
):
    event = {"operator": STOP, "drift": DRIFT, "unsourced": None}.get(
        lock, {"state": "OK"}
    )
    engine = boot(
        event,
        LOCK if lock in {"operator", "drift", "unsourced"} else "OK",
        "INVALID" if lock == "verification" else "CLEAN",
    )
    engine.startup()
    calls = []

    def execute(request, decision):
        calls.append((request.type, decision.quantity, decision.position_quantity))
        return {}

    mock_exchange_adapter.execute = execute
    engine._venue_runtime.strategy_exit = mock_exchange_adapter
    engine._venue_runtime.is_rithmic_runtime = native
    gate = engine.execution_engine._submission_gate_owner
    reason = "kill_switch_halted"
    if lock == "reconcile":
        assert gate.halt_for_reconcile()
        reason = "reconcile_halted"
    elif lock == "stream":
        gate.latch_order_event_stream_failure()
        reason = "order_event_stream_failed"
    assert gate.try_begin_submission() == reason
    if action != "entry":
        engine.account_service.set_position(position_factory(quantity=Decimal(1)))
    closing = action in {"exit", "oversize"}
    signal = signal_factory(
        signal_type=SignalType.EXIT_LONG if closing else SignalType.LONG,
        quantity=Decimal(2 if action == "oversize" else 1),
    )
    assert engine.process_signal(signal, None) is closing
    assert gate.try_begin_submission() == reason
    assert calls == (
        [(SignalType.EXIT_LONG, Decimal(1), Decimal(1))] if native and closing else []
    )
    if closing and not native:
        (order,) = mock_exchange_adapter.open_orders
        assert order.side == OrderSide.SELL
        assert order.quantity == Decimal(1)
        assert order.intent_payload["reduce_only"] is True
    else:
        assert not mock_exchange_adapter.open_orders


@pytest.mark.parametrize("authoritative", [False, True])
def test_exit_while_entry_owns_condition(
    engine_factory,
    position_factory,
    signal_factory,
    mock_exchange_adapter,
    authoritative,
):
    engine = engine_factory()
    execution = engine.execution_engine
    gate = execution._submission_gate_owner
    engine.account_service.set_position(position_factory(side=PositionSide.SHORT))
    signal = signal_factory(signal_type=SignalType.EXIT_SHORT, quantity=Decimal(1))

    def close():
        if authoritative:
            return execution.execute_authoritative_exit_signal(
                signal, None, mock_exchange_adapter.close
            )
        return engine.process_signal(signal, None)

    calls = []

    def record(request, decision):
        calls.append((request.type, decision.quantity, gate.authoritative_exit_active))
        return {}

    mock_exchange_adapter.close = record
    assert gate.try_begin_submission() is None
    with ThreadPoolExecutor(1) as pool:
        try:
            with gate._condition, engine._ops_command_lock, engine._startup_gate_lock:
                assert pool.submit(close).result(2)
                assert gate.in_flight == 1
        finally:
            gate.finish_submission()
    if authoritative:
        assert calls == [(SignalType.EXIT_SHORT, Decimal("0.5"), True)]
    else:
        (order,) = mock_exchange_adapter.open_orders
        assert order.side == OrderSide.BUY
        assert order.quantity == Decimal("0.5")


@pytest.mark.parametrize("native", [False, True])
@pytest.mark.parametrize(
    "fault,reason",
    [
        ("strategy", "position_identity_mismatch"),
        ("product", "position_identity_mismatch"),
        ("lookup", "position_unknown"),
        ("side", "position_side_mismatch"),
        ("flat", "already_flat"),
    ],
)
def test_unestablished_exit_alerts(
    engine_factory,
    position_factory,
    signal_factory,
    mock_exchange_adapter,
    caplog,
    fault,
    reason,
    native,
):
    engine = engine_factory()
    execution = engine.execution_engine
    signal = signal_factory(signal_type=SignalType.EXIT_LONG)
    position = position_factory(
        strategy_id="other" if fault == "strategy" else signal.strategy_id,
        product_id="BINANCE:ETHUSDT-PERP" if fault == "product" else signal.product_id,
        side=PositionSide.SHORT if fault == "side" else PositionSide.LONG,
        quantity=Decimal(0 if fault == "flat" else 1),
    )
    mock_exchange_adapter.positions[signal.product_id] = position

    def lookup(strategy_id, product_id):
        if fault == "lookup":
            raise RuntimeError("snapshot unavailable")
        return mock_exchange_adapter.get_position(product_id, strategy_id)

    execution._position_loader = lookup
    alerts = []
    mock_exchange_adapter.emit = alerts.append
    execution.notification_sink = mock_exchange_adapter
    engine._venue_runtime.is_rithmic_runtime = native
    engine._venue_runtime.strategy_exit = mock_exchange_adapter
    assert not engine.process_signal(signal, None)
    assert not mock_exchange_adapter.open_orders
    assert reason in caplog.text
    (alert,) = alerts
    assert (alert.strategy_id, alert.product_id, alert.reason, alert.severity) == (
        signal.strategy_id,
        signal.product_id,
        reason,
        "critical",
    )


@pytest.mark.parametrize("exit_first", [False, True])
def test_mixed_drain_and_failed_exit_during_reconcile(engine_factory, exit_first):
    gate = engine_factory().execution_engine._submission_gate_owner
    assert gate.try_begin_submission() is None
    token = gate.begin_authoritative_exit(**_EXIT)
    assert not gate.halt_for_reconcile()
    calls = []
    gate.run_when_submissions_drained(lambda: calls.append("drained"))

    def fail():
        gate.finish_authoritative_exit(
            resume_after_reconcile=False, reconcile_generation=token
        )

    first, last = (
        (fail, gate.finish_submission) if exit_first else (gate.finish_submission, fail)
    )
    first()
    assert not calls
    last()
    assert _eventually(lambda: calls == ["drained"])
    gate.resume_after_reconcile()
    assert gate.try_begin_submission() == "reconcile_halted"
    assert gate.halt_for_reconcile()
    gate.resume_after_reconcile()
    assert gate.try_begin_submission() is None
    gate.finish_submission()


@pytest.mark.parametrize("native", [False, True])
@pytest.mark.parametrize(
    "kind", ["operator", "drift", "unsourced", "verification", "stream", "reconcile"]
)
def test_locked_exit(
    boot, signal_factory, position_factory, mock_exchange_adapter, kind, native
):
    state = {"operator": STOP, "drift": DRIFT, "unsourced": None}.get(
        kind, {"state": "OK"}
    )
    e = boot(
        state,
        LOCK if kind in ("operator", "drift", "unsourced") else "OK",
        "INVALID" if kind == "verification" else "CLEAN",
    )
    g = e.execution_engine._submission_gate_owner
    assert g.try_begin_submission() is None
    e.startup()
    if kind == "stream":
        g.latch_order_event_stream_failure()
    if kind == "reconcile":
        assert g.halt_for_reconcile(0) is False
    expected = {
        "stream": "order_event_stream_failed",
        "reconcile": "reconcile_halted",
    }.get(kind, "kill_switch_halted")
    assert g.try_begin_submission() == expected
    e.account_service.set_position(
        position_factory(quantity=Decimal(2), side=PositionSide.SHORT)
    )
    s = signal_factory(signal_type=SignalType.EXIT_SHORT, quantity=Decimal(3))
    calls = []

    def execute(signal, decision):
        calls.append(
            (decision.quantity, decision.position_quantity, g.authoritative_exit_active)
        )
        return {}

    mock_exchange_adapter.execute = execute
    e._venue_runtime.strategy_exit = mock_exchange_adapter
    e._venue_runtime.is_rithmic_runtime = native
    with ThreadPoolExecutor(1) as pool:
        with (
            g._condition,
            e._startup_gate_lock,
            e._ops_command_lock,
            e.ops_safety._kill_switch_lock,
        ):
            assert pool.submit(e.process_signal, s, None).result(2)
            assert g._in_flight == g.in_flight == 1
            if native:
                assert calls == [(Decimal(2), Decimal(2), True)]
            else:
                (order,) = mock_exchange_adapter.open_orders
                assert (
                    order.quantity,
                    order.side,
                    order.intent_payload["reduce_only"],
                ) == (Decimal(2), OrderSide.BUY, True)
    g.finish_submission()
    assert g.in_flight == 0 and g.try_begin_submission() == expected


def test_flatten_cycle(
    engine_factory, signal_factory, position_factory, mock_exchange_adapter
):
    e = engine_factory()
    g = e.execution_engine._submission_gate_owner
    e._halt_for_kill_switch()
    e.account_service.set_position(position_factory(quantity=Decimal(1)))
    s = signal_factory(signal_type=SignalType.EXIT_LONG, quantity=Decimal(1))
    op = RithmicOrderEventLifecycleGate()
    mock_exchange_adapter.account_id = "fixture"
    shared: dict[str, Any] = dict(
        adapter=mock_exchange_adapter,
        execution_engine=e.execution_engine,
        account_service=e.account_service,
        profile="fixture",
        account_id="fixture",
        operation_gate=op,
        logger=logging.getLogger(),
    )
    queued = Event()
    closed = Event()
    acquired = Event()

    def stopped(**kw):
        acquired.set()
        assert queued.wait(2)
        assert not closed.is_set() and g.in_flight == 1 and g._in_flight == 0
        return True

    e.ops_safety.record_kill_switch_result = lambda **kw: None
    emergency = RithmicEmergencyFlattenService(
        **shared,
        ops_safety=e.ops_safety,
        stop_current_worker=stopped,
        clear_polling_stop=lambda: None,
        restart_generic_worker=lambda: None,
        run_when_submissions_drained=e.execution_engine.run_when_submissions_drained,
    )
    strategy = RithmicStrategyExitService(
        **shared,
        stop_order_event_stream=lambda **kw: True,
        assert_leadership=lambda: None,
        restart_order_stream=lambda: None,
        lockdown=lambda r: None,
    )

    position = position_factory(quantity=Decimal(1))
    remote = [position]
    mock_exchange_adapter.configured_product_ids = [s.product_id]
    mock_exchange_adapter.start_order_event_stream = Mock()
    mock_exchange_adapter.positions_from_ledger_snapshot = (
        lambda snapshot: snapshot.positions
    )

    def send(product_id, *, account_id):
        remote.clear()
        return True

    mock_exchange_adapter.exit_authoritative_position = Mock(side_effect=send)
    emergency._load_snapshot = lambda: Mock(orders=[], positions=remote.copy())
    emergency._reconcile = lambda snapshot: {"auto_resume_safe": True}

    def reread():
        closed.set()
        return Mock(orders=[], positions=remote.copy())

    strategy._load_snapshot = reread
    strategy._reconcile = emergency._reconcile

    def execute(signal, decision):
        queued.set()
        return strategy.execute(signal, decision)

    with ThreadPoolExecutor(1) as pool:

        def send_exit():
            assert acquired.wait(2)
            return e.execution_engine.execute_authoritative_exit_signal(
                s, None, execute
            )

        f = pool.submit(send_exit)
        result = emergency.execute(actor="operator", reason="test")
        assert f.result(2) and closed.is_set()
        assert not result["drain_timeout"]
        assert result["authoritative_flatten_verified"]
        assert result["flattened_positions"] == 1
        mock_exchange_adapter.exit_authoritative_position.assert_called_once_with(
            s.product_id, account_id="fixture"
        )


def test_close_with_protection(
    engine_factory,
    signal_factory,
    position_factory,
    mock_exchange_adapter,
    order_factory,
):
    _close_with_protection(
        engine_factory,
        signal_factory,
        position_factory,
        mock_exchange_adapter,
        order_factory,
    )


def test_close_with_protection_recovery_after_return(
    engine_factory,
    signal_factory,
    position_factory,
    mock_exchange_adapter,
    order_factory,
):
    hold = Event()

    def factory():
        e = engine_factory()
        recovery = e.ops_safety._recover_after_submission_drain

        def delayed():
            assert hold.wait(5)
            recovery()

        e.ops_safety._recover_after_submission_drain = delayed
        return e

    _close_with_protection(
        factory,
        signal_factory,
        position_factory,
        mock_exchange_adapter,
        order_factory,
        hold,
    )


def _close_with_protection(
    engine_factory,
    signal_factory,
    position_factory,
    mock_exchange_adapter,
    order_factory,
    hold=None,
):
    e = engine_factory()
    x = e.execution_engine
    recovered = Event()
    recover = e.ops_safety._recover_after_submission_drain

    def observed():
        try:
            recover()
        finally:
            recovered.set()

    e.ops_safety._recover_after_submission_drain = observed
    pos = position_factory(quantity=Decimal(1))
    e.account_service.set_position(pos)
    filled = Event()
    mock_exchange_adapter.get_all_positions = lambda: [] if filled.is_set() else [pos]
    s = signal_factory(signal_type=SignalType.EXIT_LONG, quantity=Decimal(1))
    stop = order_factory(
        order_id="resting",
        order_type="stop_loss",
        side="sell",
        quantity=Decimal(1),
        status=OrderStatus.SUBMITTED.value,
        exchange_order_id="remote-stop",
    )
    stop.intent_payload = {"reduce_only": True, "linked_order_id": "entry"}
    x.order_manager.repo.add_order(stop)
    mock_exchange_adapter.open_orders.append(stop)
    entered, release = Event(), Event()
    placements = []
    original = mock_exchange_adapter.place_order

    def send(order):
        source = order.intent_payload["source"]
        placements.append(
            (
                source,
                order.side,
                str(order.quantity),
                order.intent_payload["reduce_only"],
            )
        )
        if source == "strategy_exit":
            entered.set()
            assert release.wait(5)
            filled.set()
            return "confirmed"
        return original(order)

    mock_exchange_adapter.place_order = send
    e.ops_safety._drain_timeout = 0.1
    e.ops_safety._write_event_best_effort = lambda **kw: None
    with ThreadPoolExecutor(1) as pool:
        f = pool.submit(e.process_signal, s, None)
        try:
            assert entered.wait(2)
            e._halt_for_kill_switch()
            result = e.ops_safety.kill_switch(actor="operator")
            assert result["drain_timeout"]
            assert stop in mock_exchange_adapter.open_orders
        finally:
            release.set()
        assert f.result(2)
    if hold is not None:
        assert stop in mock_exchange_adapter.open_orders
        hold.set()
    assert recovered.wait(2)
    assert stop not in mock_exchange_adapter.open_orders
    assert placements == [("strategy_exit", OrderSide.SELL, "1", True)]
    assert x._submission_gate_owner.in_flight == 0


@pytest.mark.parametrize("held", [True, False])
def test_failure_compensation(
    engine_factory,
    signal_factory,
    position_factory,
    mock_exchange_adapter,
    held,
    monkeypatch,
):
    e = engine_factory()
    x = e.execution_engine
    g = x._submission_gate_owner
    e.account_service.set_position(position_factory(quantity=Decimal(1)))
    s = signal_factory(signal_type=SignalType.EXIT_LONG, quantity=Decimal(1))
    shared: dict[str, Any] = dict(
        adapter=mock_exchange_adapter,
        execution_engine=x,
        account_service=e.account_service,
        profile="fixture",
        account_id="fixture",
        operation_gate=RithmicOrderEventLifecycleGate(),
    )
    emergency = RithmicEmergencyFlattenService(
        **shared,
        ops_safety=e.ops_safety,
        stop_current_worker=lambda **kw: True,
        clear_polling_stop=lambda: None,
        restart_generic_worker=lambda: None,
        run_when_submissions_drained=x.run_when_submissions_drained,
        logger=logging.getLogger(),
    )
    called, scheduled = Event(), Event()
    dispatched = []

    def compensate(**kwargs):
        dispatched.append(g.authoritative_exit_active)
        called.set()

    monkeypatch.setattr(emergency, "execute", compensate)

    def schedule(reason):
        scheduled.set()
        emergency.schedule_portfolio_exit_compensation(reason)

    service = RithmicPortfolioExitService(
        **shared,
        stop_order_event_stream=lambda **kw: True,
        assert_leadership=lambda: None,
        restart_order_stream=lambda: None,
        lockdown=lambda r: None,
        schedule_emergency_flatten=schedule,
        portfolio_id_for_sleeve=lambda strategy: "fake",
    )
    service._verified_preflight_position = lambda *a, **kw: ({}, None, Decimal(1))
    mock_exchange_adapter.start_order_event_stream = lambda: None

    def cancelled(*args, mark_compensation_required):
        mark_compensation_required()
        raise RuntimeError("cancel_confirmation_lost")

    monkeypatch.setattr(service, "_cancel_strategy_orders", cancelled)

    def close():
        with pytest.raises(RuntimeError, match="cancel_confirmation_lost"):
            x.execute_authoritative_exit_signal(
                s,
                None,
                lambda signal, decision: service.execute(signal, decision, None),
            )

    assert g.try_begin_submission() is None
    with ThreadPoolExecutor(1) as pool:
        if held:
            g._condition.acquire()
        future = pool.submit(close)
        try:
            assert scheduled.wait(2)
            reached = called.wait(0.25)
        finally:
            if held:
                g._condition.release()
            future.result(2)
            g.finish_submission()
    assert called.is_set()
    assert reached
    assert dispatched == [False]


def test_missing_position_replay_failure(
    engine_factory, signal_factory, mock_exchange_adapter, caplog
):
    e = engine_factory()
    x = e.execution_engine
    x.notification_sink = Mock()
    e._halt_for_kill_switch()
    x.order_manager.repo.get_verified_net_reduction_order_by_client_id = Mock(
        side_effect=RuntimeError("ledger read failed")
    )
    s = signal_factory(signal_type=SignalType.EXIT_LONG, quantity=Decimal(1))
    executor = Mock()
    e._venue_runtime.strategy_exit = executor
    e._venue_runtime.is_rithmic_runtime = True
    with pytest.raises(RuntimeError, match="ledger read failed"):
        e.process_signal(s, None)
    executor.execute.assert_not_called()
    x.notification_sink.emit.assert_called_once()
    assert x.notification_sink.emit.call_args.args[0].reason == "already_flat"
    assert "already_flat" in caplog.text


def test_worker_cycle(
    engine_factory, signal_factory, position_factory, mock_exchange_adapter
):
    from src.core.adapters.rithmic_order_event_stream import (
        RithmicOrderEventStreamService,
    )
    from src.core.adapters.rithmic_order_reconnect import RithmicOrderReconnectService

    e = engine_factory()
    e._halt_for_kill_switch()
    e.account_service.set_position(position_factory(quantity=Decimal(1)))
    s = signal_factory(signal_type=SignalType.EXIT_LONG, quantity=Decimal(1))
    mock_exchange_adapter.account_id = "fixture"
    shared: dict[str, Any] = dict(
        adapter=mock_exchange_adapter,
        execution_engine=e.execution_engine,
        account_service=e.account_service,
        profile="fixture",
        account_id="fixture",
        operation_gate=RithmicOrderEventLifecycleGate(),
        logger=logging.getLogger(),
    )
    queued, acquired, checked = Event(), Event(), Event()

    def generation():
        if not checked.is_set():
            checked.set()
            assert e._order_event_stop.wait(3)
            assert queued.wait(3)
        return 2

    mock_exchange_adapter.connection_generation = generation
    mock_exchange_adapter.poll_order_event = lambda: None
    mock_exchange_adapter.start_order_event_stream = Mock()
    reconnect = RithmicOrderReconnectService(
        adapter=mock_exchange_adapter,
        profile="fixture",
        account_id="fixture",
        audit_external_orders=lambda: True,
        reconcile_owned_orders=lambda *a: {
            "auto_resume_safe": True,
            "recoverable_count": 0,
        },
        publish_authoritative_summary=lambda summary: None,
        halt_for_reconcile=e.execution_engine.halt_for_reconcile,
        resume_after_reconcile=e.execution_engine.resume_after_reconcile,
        assert_runtime_leadership=lambda: None,
        logger=logging.getLogger(),
    )
    worker = RithmicOrderEventStreamService(
        adapter=mock_exchange_adapter,
        stop_event=e._order_event_stop,
        is_running=lambda: True,
        publish_worker=lambda w: setattr(e, "order_event_thread", w),
        reconcile_if_needed=reconnect.reconcile_if_needed,
        process_event=lambda evt: {},
        lockdown=lambda r: None,
        assert_runtime_leadership=lambda: None,
        halt_submissions=e._halt_for_kill_switch,
        on_runtime_started=lambda: True,
        logger=logging.getLogger(),
    )
    worker.start()
    assert checked.wait(3)

    def stopped(**kw):
        acquired.set()
        return e._stop_exchange_order_event_stream(**kw)

    e.ops_safety.record_kill_switch_result = lambda **kw: None
    emergency = RithmicEmergencyFlattenService(
        **shared,
        ops_safety=e.ops_safety,
        stop_current_worker=stopped,
        clear_polling_stop=lambda: None,
        restart_generic_worker=lambda: None,
        run_when_submissions_drained=e.execution_engine.run_when_submissions_drained,
    )
    strategy = RithmicStrategyExitService(
        **shared,
        stop_order_event_stream=lambda **kw: True,
        assert_leadership=lambda: None,
        restart_order_stream=lambda: None,
        lockdown=lambda r: None,
    )
    remote = [position_factory(quantity=Decimal(1))]
    mock_exchange_adapter.configured_product_ids = [s.product_id]
    mock_exchange_adapter.positions_from_ledger_snapshot = (
        lambda snapshot: snapshot.positions
    )

    def send(product_id, *, account_id):
        remote.clear()
        return True

    mock_exchange_adapter.exit_authoritative_position = Mock(side_effect=send)
    emergency._load_snapshot = lambda: Mock(orders=[], positions=remote.copy())
    emergency._reconcile = lambda snapshot: {"auto_resume_safe": True}
    strategy._load_snapshot = lambda: Mock(orders=[], positions=remote.copy())
    strategy._reconcile = emergency._reconcile

    def execute(signal, decision):
        queued.set()
        return strategy.execute(signal, decision)

    def send_exit():
        assert acquired.wait(3)
        try:
            return e.execution_engine.execute_authoritative_exit_signal(
                s, None, execute
            )
        finally:
            queued.set()

    with ThreadPoolExecutor(1) as pool:
        future = pool.submit(send_exit)
        try:
            result = emergency.execute(actor="operator", reason="test")
        finally:
            future.result(3)
            e.order_event_thread.join(timeout=3)
    assert result["authoritative_flatten_verified"]
    assert mock_exchange_adapter.exit_authoritative_position.call_count == 1


def _resting_stop(order_factory, x, mock_exchange_adapter):
    stop = order_factory(
        order_id="resting",
        order_type="stop_loss",
        side="sell",
        quantity=Decimal(1),
        status=OrderStatus.SUBMITTED.value,
        exchange_order_id="remote-stop",
    )
    stop.intent_payload = {"reduce_only": True, "linked_order_id": "entry"}
    x.order_manager.repo.add_order(stop)
    mock_exchange_adapter.open_orders.append(stop)
    return stop


@pytest.mark.parametrize("kill_first", [True, False])
def test_kill_and_exit_send_once(
    engine_factory,
    signal_factory,
    position_factory,
    mock_exchange_adapter,
    order_factory,
    kill_first,
):
    e = engine_factory()
    x = e.execution_engine
    pos = position_factory(quantity=Decimal(1))
    e.account_service.set_position(pos)
    filled = Event()
    mock_exchange_adapter.get_all_positions = lambda: [] if filled.is_set() else [pos]
    s = signal_factory(signal_type=SignalType.EXIT_LONG, quantity=Decimal(1))
    _resting_stop(order_factory, x, mock_exchange_adapter)
    first, release = Event(), Event()
    first_source = "kill_switch" if kill_first else "strategy_exit"
    placements = []

    def send(order):
        source = order.intent_payload["source"]
        placements.append((source, order.side, str(order.quantity)))
        if source == first_source:
            first.set()
            assert release.wait(5)
        filled.set()
        return "confirmed-" + source

    mock_exchange_adapter.place_order = send
    e.ops_safety._write_event_best_effort = lambda **kw: None
    e._halt_for_kill_switch()
    with ThreadPoolExecutor(2) as pool:
        if kill_first:
            lead = pool.submit(e.ops_safety.kill_switch, actor="operator")
            assert first.wait(2)
            assert x._submission_gate_owner.try_begin_submission() is not None
            assert e.process_signal(s, None) in (None, False)
            release.set()
            lead.result(3)
        else:
            lead = pool.submit(e.process_signal, s, None)
            assert first.wait(2)
            follow = pool.submit(e.ops_safety.kill_switch, actor="operator")
            assert not follow.done()
            release.set()
            lead.result(3)
            follow.result(3)
    assert [p[0] for p in placements] == [first_source]


@pytest.mark.parametrize("held", [True, False])
def test_actual_compensation(
    engine_factory,
    signal_factory,
    position_factory,
    mock_exchange_adapter,
    held,
    monkeypatch,
):
    e = engine_factory()
    x = e.execution_engine
    g = x._submission_gate_owner
    e.account_service.set_position(position_factory(quantity=Decimal(1)))
    s = signal_factory(signal_type=SignalType.EXIT_LONG, quantity=Decimal(1))
    shared: dict[str, Any] = dict(
        adapter=mock_exchange_adapter,
        execution_engine=x,
        account_service=e.account_service,
        profile="fixture",
        account_id="fixture",
        operation_gate=RithmicOrderEventLifecycleGate(),
    )
    emergency = RithmicEmergencyFlattenService(
        **shared,
        ops_safety=e.ops_safety,
        stop_current_worker=lambda **kw: True,
        clear_polling_stop=lambda: None,
        restart_generic_worker=lambda: None,
        run_when_submissions_drained=x.run_when_submissions_drained,
        logger=logging.getLogger(),
    )
    called, scheduled = Event(), Event()
    results = []
    mock_exchange_adapter.account_id = "fixture"
    mock_exchange_adapter.configured_product_ids = [s.product_id]
    remote = [position_factory(quantity=Decimal(1))]
    mock_exchange_adapter.positions_from_ledger_snapshot = (
        lambda snapshot: snapshot.positions
    )

    def send(product_id, *, account_id):
        called.set()
        remote.clear()
        return True

    mock_exchange_adapter.exit_authoritative_position = send
    emergency._load_snapshot = lambda: Mock(orders=[], positions=remote.copy())
    emergency._reconcile = lambda snapshot: {"auto_resume_safe": True}
    e.ops_safety.record_kill_switch_result = lambda **kw: results.append(kw["result"])

    def schedule(reason):
        scheduled.set()
        emergency.schedule_portfolio_exit_compensation(reason)

    drift = RithmicExternalOrderDriftService(
        halt_submissions=e._halt_for_kill_switch,
        clear_local_halt=e._clear_local_kill_switch_halt,
        persist_lockdown_state=lambda _: None,
        persist_redis_lockdown=lambda: None,
        assert_runtime_leadership=lambda: None,
        resume_after_reconcile=x.resume_after_reconcile,
        logger=logging.getLogger(),
    )
    service = RithmicPortfolioExitService(
        **shared,
        stop_order_event_stream=lambda **kw: True,
        assert_leadership=lambda: None,
        restart_order_stream=lambda: None,
        lockdown=drift.detect,
        schedule_emergency_flatten=schedule,
        portfolio_id_for_sleeve=lambda strategy: "fake",
    )
    service._verified_preflight_position = lambda *a, **kw: ({}, None, Decimal(1))
    mock_exchange_adapter.start_order_event_stream = lambda: None

    def cancelled(*args, mark_compensation_required):
        mark_compensation_required()
        raise RuntimeError("cancel_confirmation_lost")

    monkeypatch.setattr(service, "_cancel_strategy_orders", cancelled)

    def close():
        with pytest.raises(RuntimeError, match="cancel_confirmation_lost"):
            x.execute_authoritative_exit_signal(
                s,
                None,
                lambda signal, decision: service.execute(signal, decision, None),
            )

    assert g.try_begin_submission() is None
    with ThreadPoolExecutor(1) as pool:
        if held:
            g._condition.acquire()
        future = pool.submit(close)
        try:
            assert scheduled.wait(2)
            reached = called.wait(1)
        finally:
            if held:
                g._condition.release()
                g.finish_submission()
            try:
                future.result(36)
            finally:
                if not held:
                    g.finish_submission()
    assert reached and results[0]["authoritative_flatten_verified"]


def _second_drain(
    engine_factory,
    signal_factory,
    position_factory,
    mock_exchange_adapter,
    drain_timeout,
):
    e = engine_factory()
    g = e.execution_engine._submission_gate_owner
    ops = e.ops_safety
    pos = position_factory(quantity=Decimal(1))
    e.account_service.set_position(pos)
    closed = Event()
    mock_exchange_adapter.get_all_positions = lambda: [] if closed.is_set() else [pos]
    s = signal_factory(signal_type=SignalType.EXIT_LONG, quantity=Decimal(1))
    ready, proceed, attempted, release = (Event() for _ in range(4))
    recover = ops._recover_after_submission_drain

    def pause_on_callback():
        ready.set()
        assert proceed.wait(4)
        recover()

    ops._recover_after_submission_drain = pause_on_callback
    ops._write_event_best_effort = lambda **kw: None
    if drain_timeout is not None:
        ops._drain_timeout = drain_timeout
    sends = []

    def place(order):
        source = order.intent_payload["source"]
        sends.append(source)
        if source == "strategy_exit":
            attempted.set()
            assert release.wait(5)
            raise ExchangeError("venue rejection")
        closed.set()
        return "confirmed"

    mock_exchange_adapter.place_order = place

    def close():
        try:
            return e.process_signal(s, None)
        finally:
            attempted.set()

    assert g.try_begin_submission() is None
    e._halt_for_kill_switch()
    assert ops.kill_switch(actor="operator")["drain_timeout"]
    with ThreadPoolExecutor(2) as pool:
        finish = pool.submit(g.finish_submission)
        try:
            assert ready.wait(2)
            future = pool.submit(close)
            assert attempted.wait(2)
            proceed.set()
            if drain_timeout is None:
                sleep(0.2)
                release.set()
            finish.result(35)
        finally:
            proceed.set()
            release.set()
        future.result(2)
    assert _eventually(lambda: not ops.recovery_pending and closed.is_set())
    return ops, closed, sends


def test_second_drain(
    engine_factory, signal_factory, position_factory, mock_exchange_adapter
):
    ops, closed, sends = _second_drain(
        engine_factory, signal_factory, position_factory, mock_exchange_adapter, 0.1
    )
    assert not ops.recovery_pending and closed.is_set()
    assert sends == ["strategy_exit", "kill_switch"]


def test_second_drain_default_timeout(
    engine_factory, signal_factory, position_factory, mock_exchange_adapter
):
    ops, closed, sends = _second_drain(
        engine_factory, signal_factory, position_factory, mock_exchange_adapter, None
    )
    assert not ops.recovery_pending and closed.is_set()
    assert sends == ["strategy_exit", "kill_switch"]


@pytest.mark.parametrize("native", [False, True])
def test_count_access(native):
    reads = []

    class ObservedGate(ExecutionSubmissionGate):
        def __getattribute__(self, attr):
            if attr == "_in_flight":
                caller = sys._getframe(1)
                reads.append((caller.f_code.co_name, caller.f_lineno))
            return super().__getattribute__(attr)

    g = ObservedGate(lambda: None)
    assert g.try_begin_submission() is None
    reads.clear()
    if native:
        token = g.begin_authoritative_exit(**_EXIT)
        assert token is not None
        g.queue_authoritative_exit(token)
        g.finish_authoritative_exit(
            resume_after_reconcile=True, reconcile_generation=token
        )
    else:
        g.begin_normal_exit(**_EXIT)
        g.finish_normal_exit()
    assert not reads


def test_finish_lock(
    engine_factory, position_factory, signal_factory, mock_exchange_adapter
):
    e = engine_factory()
    g = e.execution_engine._submission_gate_owner
    e.account_service.set_position(position_factory(quantity=Decimal(1)))
    mock_exchange_adapter.get_all_positions = lambda: []
    entered, release, recovering = Event(), Event(), Event()

    def send(order):
        entered.set()
        assert release.wait(5)
        return "confirmed"

    mock_exchange_adapter.place_order = send
    e.ops_safety._drain_timeout = 0.1
    e.ops_safety._write_event_best_effort = lambda **kw: None
    recover = e.ops_safety._recover_after_submission_drain

    def mark():
        recovering.set()
        recover()

    e.ops_safety._recover_after_submission_drain = mark
    s = signal_factory(signal_type=SignalType.EXIT_LONG, quantity=Decimal(1))
    with ThreadPoolExecutor(1) as pool:
        future = pool.submit(e.process_signal, s, None)
        assert entered.wait(2)
        e._halt_for_kill_switch()
        assert e.ops_safety.kill_switch(actor="operator")["drain_timeout"]
        with g._condition:
            release.set()
            future.result(0.5)
        assert recovering.wait(2)


@pytest.mark.parametrize("authoritative", [False, True])
def test_exit_during_kill_is_covered(
    engine_factory,
    position_factory,
    signal_factory,
    mock_exchange_adapter,
    authoritative,
):
    engine = engine_factory()
    execution = engine.execution_engine
    gate = execution._submission_gate_owner
    engine.account_service.set_position(position_factory(quantity=Decimal(1)))
    signal = signal_factory(signal_type=SignalType.EXIT_LONG, quantity=Decimal(1))
    calls = []
    mock_exchange_adapter.close = lambda request, decision: calls.append(request)
    assert execution.halt_and_drain(timeout=0)
    if authoritative:
        assert not execution.execute_authoritative_exit_signal(
            signal, None, mock_exchange_adapter.close
        )
    else:
        assert not engine.process_signal(signal, None)
    assert not calls and not mock_exchange_adapter.open_orders
    assert gate.in_flight == 0
    execution.resume_submissions()
    if not authoritative:
        assert engine.process_signal(signal, None)


def test_exit_after_failed_kill_sends(
    engine_factory, signal_factory, position_factory, mock_exchange_adapter
):
    e = engine_factory()
    pos = position_factory(quantity=Decimal(1))
    e.account_service.set_position(pos)
    mock_exchange_adapter.get_all_positions = lambda: [pos]
    s = signal_factory(signal_type=SignalType.EXIT_LONG, quantity=Decimal(1))
    sends = []

    def place(order):
        source = order.intent_payload["source"]
        sends.append((source, str(order.quantity)))
        if source == "kill_switch":
            raise ExchangeError("venue rejection")
        return "confirmed"

    mock_exchange_adapter.place_order = place
    e.ops_safety._write_event_best_effort = lambda **kw: None
    e._halt_for_kill_switch()
    e.ops_safety.kill_switch(actor="operator")
    assert not e.ops_safety.recovery_pending
    sends.clear()
    e.process_signal(s, None)
    assert sends == [("strategy_exit", "1")]


def test_exit_during_recovery_pending_is_sent(
    engine_factory, signal_factory, position_factory, mock_exchange_adapter
):
    e = engine_factory()
    g = e.execution_engine._submission_gate_owner
    pos = position_factory(quantity=Decimal(1))
    e.account_service.set_position(pos)
    s = signal_factory(signal_type=SignalType.EXIT_LONG, quantity=Decimal(1))
    sends = []
    mock_exchange_adapter.place_order = lambda order: sends.append(order) or "ok"
    e.ops_safety._write_event_best_effort = lambda **kw: None
    e.ops_safety._drain_timeout = 0.1
    e.ops_safety._recover_after_submission_drain = lambda: None
    assert g.try_begin_submission() is None
    e._halt_for_kill_switch()
    assert e.ops_safety.kill_switch(actor="operator")["drain_timeout"]
    assert e.ops_safety.recovery_pending
    e.process_signal(s, None)
    assert len(sends) == 1


@pytest.mark.parametrize("failed", [True, False])
def test_exit_during_final_audit(
    failed, engine_factory, signal_factory, position_factory, mock_exchange_adapter
):
    e = engine_factory()
    ops = e.ops_safety
    pos = position_factory(quantity=Decimal(1))
    e.account_service.set_position(pos)
    remote = [pos]
    mock_exchange_adapter.get_all_positions = lambda: remote.copy()
    sends = []

    def place(order):
        source = order.intent_payload["source"]
        sends.append((source, str(order.quantity)))
        if source == "kill_switch" and failed:
            raise ExchangeError("venue rejection")
        remote.clear()
        return "ack"

    mock_exchange_adapter.place_order = place
    s = signal_factory(signal_type=SignalType.EXIT_LONG, quantity=Decimal(2))
    auditing, release = Event(), Event()

    def audit(**kwargs):
        auditing.set()
        assert release.wait(5)

    ops._write_event_best_effort = audit
    e._halt_for_kill_switch()
    with ThreadPoolExecutor(1) as pool:
        future = pool.submit(ops.kill_switch, actor="operator")
        try:
            assert auditing.wait(2)
            e.process_signal(s, None)
        finally:
            release.set()
        result = future.result(2)
    assert bool(result["flatten_failures"]) == failed
    assert not ops.recovery_pending
    assert not remote
    assert sends == [("kill_switch", "1")] + ([("strategy_exit", "1")] if failed else [])


@pytest.mark.parametrize("during_recovery", [False, True])
def test_order_read_raises_leaves_exit_path_open(
    during_recovery,
    engine_factory,
    signal_factory,
    position_factory,
    mock_exchange_adapter,
    monkeypatch,
):
    e = engine_factory()
    x = e.execution_engine
    g = x._submission_gate_owner
    ops = e.ops_safety
    pos = position_factory(quantity=Decimal(1))
    e.account_service.set_position(pos)
    mock_exchange_adapter.get_all_positions = lambda: [pos]
    s = signal_factory(signal_type=SignalType.EXIT_LONG, quantity=Decimal(2))
    sends = []
    mock_exchange_adapter.place_order = lambda order: (
        sends.append((order.intent_payload["source"], str(order.quantity))) or "ok"
    )
    ops._drain_timeout = 0.01
    ops._write_event_best_effort = lambda **kw: None

    def unavailable(*a, **kw):
        raise RuntimeError("open orders unavailable")

    if during_recovery:
        assert g.try_begin_submission() is None
    e._halt_for_kill_switch()
    with monkeypatch.context() as m:
        m.setattr(x.order_manager.repo, "list_orders_by_statuses", unavailable)
        if during_recovery:
            assert ops.kill_switch(actor="operator")["drain_timeout"]
            g.finish_submission()
        else:
            with pytest.raises(RuntimeError, match="open orders unavailable"):
                ops.kill_switch(actor="operator")
    assert not ops.recovery_pending
    e.process_signal(s, None)
    assert sends == [("strategy_exit", "1")]


def test_recovery_read_error_on_coordinator(
    engine_factory,
    signal_factory,
    position_factory,
    mock_exchange_adapter,
    monkeypatch,
):
    e = engine_factory()
    x = e.execution_engine
    g = x._submission_gate_owner
    ops = e.ops_safety
    pos = position_factory(quantity=Decimal(1))
    e.account_service.set_position(pos)
    mock_exchange_adapter.get_all_positions = lambda: [pos]
    s = signal_factory(signal_type=SignalType.EXIT_LONG, quantity=Decimal(1))
    sends = []
    ops._drain_timeout = 0.1
    ops._write_event_best_effort = lambda **kw: None
    started, release, done = Event(), Event(), Event()

    def place(order):
        sends.append(order.intent_payload["source"])
        if len(sends) == 1:
            started.set()
            assert release.wait(5)
            raise ExchangeError("venue rejection")
        return "ok"

    mock_exchange_adapter.place_order = place

    def unavailable(*a, **kw):
        raise RuntimeError("open orders unavailable")

    coordinate = g._coordinate

    def observe():
        try:
            coordinate()
        finally:
            done.set()

    g._coordinate = observe
    with ThreadPoolExecutor(1) as pool, monkeypatch.context() as m:
        f = pool.submit(e.process_signal, s, None)
        assert started.wait(2)
        e._halt_for_kill_switch()
        assert ops.kill_switch(actor="operator")["drain_timeout"]
        m.setattr(x.order_manager.repo, "list_orders_by_statuses", unavailable)
        release.set()
        f.result(2)
        assert done.wait(3)
    assert not ops.recovery_pending
    e.process_signal(s.model_copy(update={"timestamp": s.timestamp + 1000}), None)
    assert len(sends) > 1
    assert not ops.kill_switch(actor="operator")["drain_timeout"]


@pytest.mark.parametrize("held", [False, True])
def test_authoritative_drain_timeout_log_does_not_wait_for_entry_lock(
    held, engine_factory
):
    e = engine_factory()
    g = e.execution_engine._submission_gate_owner
    ops = e.ops_safety
    ops._drain_timeout = 0.05
    token = g.begin_authoritative_exit(**_EXIT)
    started = Event()
    log = ops._log_drain_timeout

    def mark():
        started.set()
        log()

    ops._log_drain_timeout = mark
    with ThreadPoolExecutor(1) as pool:
        if held:
            g._condition.acquire()
        try:
            f = pool.submit(
                ops.kill_switch_with_authoritative_positions,
                actor="engine",
                reason="compensation",
                account_id="fixture",
                position_loader=lambda: [],
            )
            assert started.wait(2)
            result = f.result(2)
            assert result["drain_timeout"]
            assert not g._closes_covered
        finally:
            if held:
                g._condition.release()
            g.finish_authoritative_exit(
                resume_after_reconcile=True, reconcile_generation=token
            )


def _join_handbacks():
    for thread in threads():
        if thread.name == "covered-exit-handback":
            thread.join(5)
            assert not thread.is_alive()


@pytest.mark.parametrize("failure", [None, ExchangeError, RuntimeError])
def test_coalesced_exit_after_one_product_fails(
    engine_factory,
    signal_factory,
    position_factory,
    mock_exchange_adapter,
    failure,
):
    reject_first = failure is not None
    e = engine_factory()
    ops = e.ops_safety
    s = signal_factory(signal_type=SignalType.EXIT_LONG, quantity=Decimal(2))
    a = position_factory(quantity=Decimal(1))
    b = position_factory(product_id="BINANCE:ETHUSDT-PERP", quantity=Decimal(1))
    for pos in (a, b):
        e.account_service.set_position(pos)
    remote = {pos.product_id: pos for pos in (a, b)}
    mock_exchange_adapter.get_all_positions = lambda: list(remote.values())
    second, release = Event(), Event()
    sends = []

    def place(order):
        source = order.intent_payload["source"]
        product = order.product_id
        sends.append(
            (source, product, str(order.quantity), order.intent_payload["reduce_only"])
        )
        if source == "kill_switch":
            if product == a.product_id and reject_first:
                raise failure("first product rejected")
            if product == b.product_id:
                second.set()
                assert release.wait(5)
        remote.pop(product, None)
        return "ack-" + str(len(sends))

    mock_exchange_adapter.place_order = place
    ops._write_event_best_effort = lambda **kw: None
    e._halt_for_kill_switch()
    with ThreadPoolExecutor(1) as pool:
        future = pool.submit(ops.kill_switch, actor="operator")
        try:
            assert second.wait(2)
            e.process_signal(s, None)
            e.process_signal(s.model_copy(update={"product_id": b.product_id}), None)
            _join_handbacks()
            assert [p[:2] for p in sends[2:]] == (
                [("strategy_exit", a.product_id)] if reject_first else []
            )
        finally:
            release.set()
        result = future.result(2)
    _join_handbacks()
    assert bool(result["flatten_failures"]) == reject_first
    assert not ops.recovery_pending
    assert not e.execution_engine._submission_gate_owner._closes_covered
    assert not remote
    assert sends[2:] == (
        [("strategy_exit", a.product_id, "1", True)] if reject_first else []
    )


@pytest.mark.parametrize("outcome", ["filled", "reject", "reject_after_fill"])
def test_coalesced_exit_while_kill_in_flight(
    engine_factory,
    signal_factory,
    position_factory,
    mock_exchange_adapter,
    outcome,
):
    e = engine_factory()
    ops = e.ops_safety
    s = signal_factory(signal_type=SignalType.EXIT_LONG, quantity=Decimal(1))
    a = position_factory(quantity=Decimal(1))
    e.account_service.set_position(a)
    remote = {a.product_id: a}
    mock_exchange_adapter.get_all_positions = lambda: list(remote.values())
    entered, release = Event(), Event()
    sends = []

    def place(order):
        source = order.intent_payload["source"]
        sends.append(source)
        if source == "kill_switch":
            entered.set()
            assert release.wait(5)
            if outcome == "reject":
                raise ExchangeError("kill rejected")
        remote.pop(order.product_id, None)
        if outcome == "reject_after_fill":
            e.account_service.clear_positions()
            raise ExchangeError("kill rejected after fill")
        return "ack"

    mock_exchange_adapter.place_order = place
    ops._write_event_best_effort = lambda **kw: None
    e._halt_for_kill_switch()
    with ThreadPoolExecutor(1) as pool:
        f = pool.submit(ops.kill_switch, actor="operator")
        try:
            assert entered.wait(2)
            e.process_signal(s, None)
        finally:
            release.set()
        f.result(2)
    _join_handbacks()
    assert not ops.recovery_pending
    assert not e.execution_engine._submission_gate_owner._closes_covered
    assert sends == ["kill_switch"] + (
        ["strategy_exit"] if outcome == "reject" else []
    )
    assert not remote


@pytest.mark.parametrize("refuse_spawn", [False, True])
def test_lost_coordinator(
    engine_factory,
    signal_factory,
    position_factory,
    mock_exchange_adapter,
    monkeypatch,
    refuse_spawn,
):
    e = engine_factory()
    g = e.execution_engine._submission_gate_owner
    ops = e.ops_safety
    s = signal_factory(signal_type=SignalType.EXIT_LONG, quantity=Decimal(2))
    pos = position_factory(quantity=Decimal(1))
    e.account_service.set_position(pos)
    remote = [pos]
    mock_exchange_adapter.get_all_positions = lambda: remote.copy()
    entered, release, done = Event(), Event(), Event()
    sends = []

    def place(order):
        sends.append((order.intent_payload["source"], str(order.quantity)))
        if len(sends) == 1:
            entered.set()
            assert release.wait(5)
            raise ExchangeError("first refused")
        remote.clear()
        return "ack"

    mock_exchange_adapter.place_order = place
    ops._drain_timeout = 0.05
    ops._write_event_best_effort = lambda **kw: None
    original = Thread.start
    coordinate = g._coordinate

    def track():
        try:
            coordinate()
        finally:
            done.set()

    g._coordinate = track

    def start(thread):
        if refuse_spawn and thread.name == "submission-drain-coordinator":
            raise RuntimeError("can't start new thread")
        return original(thread)

    with ThreadPoolExecutor(1) as pool:
        f = pool.submit(e.process_signal, s, None)
        try:
            assert entered.wait(2)
            e._halt_for_kill_switch()
            with monkeypatch.context() as m:
                m.setattr(Thread, "start", start)
                result = ops.kill_switch(actor="operator")
                assert result["drain_timeout"]
        finally:
            release.set()
        f.result(2)
    if refuse_spawn:
        assert result["recovery_failures"]
        assert not g._coordinator_running
        assert not g._drain_callbacks.get("pending")
    else:
        assert done.wait(2)
    if remote:
        e.process_signal(s.model_copy(update={"timestamp": s.timestamp + 1000}), None)
    assert not ops.recovery_pending and not g._closes_covered
    assert not remote
    assert g.try_begin_submission() == "kill_switch_halted"


def test_every_coalesced_exit_of_two_strategies_is_handed_back(
    engine_factory, signal_factory, position_factory, mock_exchange_adapter
):
    e = engine_factory()
    ops = e.ops_safety
    x = e.execution_engine
    signal = signal_factory(signal_type=SignalType.EXIT_LONG)
    other = signal.model_copy(update={"strategy_id": "other"})
    positions = [
        position_factory(quantity=Decimal(1)),
        position_factory(strategy_id="other", quantity=Decimal(3)),
    ]
    for position in positions:
        e.account_service.set_position(position)
    mock_exchange_adapter.get_all_positions = lambda: positions.copy()
    entered, release = Event(), Event()
    exits = []

    def place(order):
        if order.intent_payload["source"] == "kill_switch":
            entered.set()
            assert release.wait(5)
            raise ExchangeError("kill rejected")
        exits.append((order.strategy_id, order.quantity))
        return "ack"

    mock_exchange_adapter.place_order = place
    ops._write_event_best_effort = lambda **kw: None
    e._halt_for_kill_switch()
    with ThreadPoolExecutor(1) as pool:
        future = pool.submit(ops.kill_switch, actor="operator")
        try:
            assert entered.wait(2)
            for offset, quantity in enumerate([Decimal("0.25"), None, Decimal("0.5")]):
                x.execute_signal(
                    signal.model_copy(
                        update={
                            "quantity": quantity,
                            "timestamp": signal.timestamp + offset,
                        }
                    )
                )
            x.execute_signal(other)
            assert not exits
        finally:
            release.set()
        future.result(2)
    _join_handbacks()
    assert sorted(exits) == [
        ("other", Decimal(3)),
        (signal.strategy_id, Decimal("0.25")),
        (signal.strategy_id, Decimal("0.5")),
        (signal.strategy_id, Decimal(1)),
    ]


def test_raising_handback_leaves_kill_and_other_products(
    engine_factory, signal_factory, position_factory, mock_exchange_adapter
):
    e = engine_factory()
    ops = e.ops_safety
    x = e.execution_engine
    signal = signal_factory(signal_type=SignalType.EXIT_LONG, quantity=Decimal(1))
    second = signal.model_copy(update={"product_id": "BINANCE:ETHUSDT-PERP"})
    positions = [
        position_factory(product_id=product_id, quantity=Decimal(1))
        for product_id in (signal.product_id, second.product_id)
    ]
    for position in positions:
        e.account_service.set_position(position)
    mock_exchange_adapter.get_all_positions = lambda: positions.copy()
    entered, release = Event(), Event()
    sends = []

    def place(order):
        source = order.intent_payload["source"]
        sends.append((source, order.product_id))
        if source == "kill_switch":
            entered.set()
            assert release.wait(5)
            raise ExchangeError("kill rejected")
        if order.product_id == signal.product_id:
            raise RuntimeError("hand-back failed")
        return "ack"

    mock_exchange_adapter.place_order = place
    ops._write_event_best_effort = lambda **kw: None
    e._halt_for_kill_switch()
    with ThreadPoolExecutor(1) as pool:
        future = pool.submit(ops.kill_switch, actor="operator")
        try:
            assert entered.wait(2)
            x.execute_signal(signal)
            x.execute_signal(second)
        finally:
            release.set()
        result = future.result(2)
    _join_handbacks()
    assert [f["reason"] for f in result["flatten_failures"]] == [
        "flatten_position_returned_none"
    ] * 2
    assert not result["recovery_failures"]
    assert sorted(sends) == sorted(
        (source, product_id)
        for source in ("kill_switch", "strategy_exit")
        for product_id in (signal.product_id, second.product_id)
    )


@pytest.mark.parametrize("fails", [True, False])
def test_coalesced_authoritative_exit(
    engine_factory, signal_factory, position_factory, mock_exchange_adapter, fails
):
    e = engine_factory()
    ops = e.ops_safety
    x = e.execution_engine
    pos = position_factory(quantity=Decimal(1))
    e.account_service.set_position(pos)
    remote = [pos]
    mock_exchange_adapter.get_all_positions = lambda: remote.copy()
    signal = signal_factory(signal_type=SignalType.EXIT_LONG)
    entered, release = Event(), Event()
    calls = []

    def place(order):
        entered.set()
        assert release.wait(5)
        if fails:
            raise ExchangeError("kill rejected")
        remote.clear()
        return "ack"

    def executor(request, decision):
        calls.append((request.type, decision.quantity))
        return {}

    mock_exchange_adapter.place_order = place
    ops._write_event_best_effort = lambda **kw: None
    e._halt_for_kill_switch()
    with ThreadPoolExecutor(1) as pool:
        future = pool.submit(ops.kill_switch, actor="operator")
        try:
            assert entered.wait(2)
            assert not x.execute_authoritative_exit_signal(signal, None, executor)
        finally:
            release.set()
        future.result(2)
    _join_handbacks()
    assert calls == ([(SignalType.EXIT_LONG, Decimal(1))] if fails else [])
    assert x._submission_gate_owner.in_flight == 0


@pytest.mark.parametrize("recovery", ["rejected", "raises"])
def test_exit_sent_while_recovery_that_fails_is_pending(
    engine_factory,
    signal_factory,
    position_factory,
    mock_exchange_adapter,
    monkeypatch,
    recovery,
):
    e = engine_factory()
    x = e.execution_engine
    g = x._submission_gate_owner
    ops = e.ops_safety
    position = position_factory(quantity=Decimal(1))
    e.account_service.set_position(position)
    mock_exchange_adapter.get_all_positions = lambda: [position]
    signal = signal_factory(signal_type=SignalType.EXIT_LONG, quantity=Decimal(1))
    sends = []

    def place(order):
        sends.append(order.intent_payload["source"])
        if sends[-1] == "kill_switch":
            raise ExchangeError("kill rejected")
        return "ack"

    def unavailable(*a, **kw):
        raise RuntimeError("open orders unavailable")

    mock_exchange_adapter.place_order = place
    ops._drain_timeout = 0.05
    ops._write_event_best_effort = lambda **kw: None
    assert g.try_begin_submission() is None
    e._halt_for_kill_switch()
    assert ops.kill_switch(actor="operator")["drain_timeout"]
    x.execute_signal(signal)
    assert sends == ["strategy_exit"]
    with monkeypatch.context() as m:
        if recovery == "raises":
            m.setattr(x.order_manager.repo, "list_orders_by_statuses", unavailable)
        g.finish_submission()
        _join_handbacks()
    assert not ops.recovery_pending
    assert sends == ["strategy_exit"] + (
        ["kill_switch"] if recovery == "rejected" else []
    )


def test_verified_flat_needs_a_complete_flat_read(
    engine_factory, position_factory, mock_exchange_adapter, monkeypatch
):
    e = engine_factory()
    positions = [position_factory(quantity=Decimal(0))]
    mock_exchange_adapter.get_all_positions = lambda: positions.copy()
    product_id = positions[0].product_id
    assert e.ops_safety._verified_flat(product_id)
    positions.append(position_factory(quantity=Decimal(1)))
    assert not e.ops_safety._verified_flat(product_id)
    positions.clear()
    monkeypatch.setattr(
        e.account_service, "get_all_positions", Mock(side_effect=RuntimeError)
    )
    assert not e.ops_safety._verified_flat(product_id)


def test_exit_during_audit_after_position_read_failure_is_not_held(
    engine_factory, signal_factory, position_factory, mock_exchange_adapter
):
    e = engine_factory()
    ops = e.ops_safety
    e.account_service.set_position(position_factory(quantity=Decimal(1)))
    signal = signal_factory(signal_type=SignalType.EXIT_LONG, quantity=Decimal(1))
    sends = []
    mock_exchange_adapter.place_order = lambda order: sends.append(order) or "ack"
    mock_exchange_adapter.get_all_positions = Mock(
        side_effect=RuntimeError("positions unavailable")
    )
    auditing, release = Event(), Event()

    def audit(**kwargs):
        auditing.set()
        assert release.wait(5)

    ops._write_event_best_effort = audit
    e._halt_for_kill_switch()
    with ThreadPoolExecutor(1) as pool:
        future = pool.submit(ops.kill_switch, actor="operator")
        try:
            assert auditing.wait(2)
            e.process_signal(signal, None)
            assert len(sends) == 1
        finally:
            release.set()
        result = future.result(2)
    assert [f["product_id"] for f in result["flatten_failures"]] == ["unknown"]


def test_exit_during_kill_entry_drain_and_pending_recovery_is_sent(
    engine_factory, signal_factory, position_factory, mock_exchange_adapter
):
    e = engine_factory()
    g = e.execution_engine._submission_gate_owner
    ops = e.ops_safety
    pos = position_factory(quantity=Decimal(1))
    e.account_service.set_position(pos)
    remote = [pos]
    mock_exchange_adapter.get_all_positions = lambda: remote.copy()
    sends = []

    def place(order):
        sends.append(order.intent_payload["source"])
        remote.clear()
        return "ack"

    mock_exchange_adapter.place_order = place
    ops._drain_timeout = 0.5
    ops._write_event_best_effort = lambda **kw: None
    s = signal_factory(signal_type=SignalType.EXIT_LONG, quantity=Decimal(1))
    assert g.try_begin_submission() is None
    e._halt_for_kill_switch()
    with ThreadPoolExecutor(2) as pool:
        kill = pool.submit(ops.kill_switch, actor="operator")
        try:
            sleep(0.1)
            pool.submit(e.process_signal, s, None).result(0.3)
            assert sends == ["strategy_exit"] and not kill.done()
            assert kill.result(3)["drain_timeout"]
            assert ops.recovery_pending
            e.process_signal(s.model_copy(update={"timestamp": s.timestamp + 1}), None)
            assert sends == ["strategy_exit"] * 2
        finally:
            g.finish_submission()
    assert _eventually(lambda: not ops.recovery_pending)
    _join_handbacks()
    assert sends == ["strategy_exit"] * 2


@pytest.mark.parametrize("entry_first", [False, True])
@pytest.mark.parametrize("rejected", [False, True])
def test_exit_during_entry_drain_sells_once(
    engine_factory,
    signal_factory,
    position_factory,
    mock_exchange_adapter,
    rejected,
    entry_first,
):
    e = engine_factory()
    g = e.execution_engine._submission_gate_owner
    ops = e.ops_safety
    pos = position_factory(quantity=Decimal(1))
    e.account_service.set_position(pos)
    remote = [pos]
    mock_exchange_adapter.get_all_positions = lambda: remote.copy()
    entered, release = Event(), Event()
    attempts, sells = [], []

    def place(order):
        source = order.intent_payload["source"]
        attempts.append(source)
        if source == "strategy_exit":
            entered.set()
            assert release.wait(5)
            if rejected:
                raise ExchangeError("exit rejected")
        sells.append(source)
        remote.clear()
        return "ack"

    mock_exchange_adapter.place_order = place
    ops._write_event_best_effort = lambda **kw: None
    s = signal_factory(signal_type=SignalType.EXIT_LONG, quantity=Decimal(1))
    assert g.try_begin_submission() is None
    e._halt_for_kill_switch()
    with ThreadPoolExecutor(2) as pool:
        kill = pool.submit(ops.kill_switch, actor="operator")
        entry_done = False
        try:
            assert _eventually(lambda: g.submissions_halted)
            close = pool.submit(e.process_signal, s, None)
            assert entered.wait(2)
            if entry_first:
                g.finish_submission()
                entry_done = True
                sleep(0.1)
                assert attempts == ["strategy_exit"] and not kill.done()
            release.set()
            close.result(3)
        finally:
            release.set()
            if not entry_done:
                g.finish_submission()
        assert not kill.result(5)["drain_timeout"]
    _join_handbacks()
    assert sells == (["kill_switch"] if rejected else ["strategy_exit"])
    assert attempts == ["strategy_exit"] + (["kill_switch"] if rejected else [])


def _rithmic_flatten(
    e, signal_factory, position_factory, adapter, restart=lambda: None
):
    x = e.execution_engine
    e._halt_for_kill_switch()
    pos = position_factory(quantity=Decimal(1))
    e.account_service.set_position(pos)
    signal = signal_factory(signal_type=SignalType.EXIT_LONG, quantity=Decimal(1))
    adapter.account_id = "fixture"
    adapter.configured_product_ids = [signal.product_id]
    adapter.start_order_event_stream = Mock()
    adapter.positions_from_ledger_snapshot = lambda snapshot: snapshot.positions
    adapter.get_all_positions = None
    account = e.account_service
    account.get_all_positions = lambda: list(account._positions.values())
    account.replace_positions_for_products = lambda positions, products, **kw: (
        None if positions else account.clear_positions()
    )
    e.ops_safety._write_event_best_effort = lambda **kw: None
    operation_gate = RithmicOrderEventLifecycleGate()
    emergency = RithmicEmergencyFlattenService(
        adapter=adapter,
        execution_engine=x,
        account_service=account,
        ops_safety=e.ops_safety,
        profile="fixture",
        account_id="fixture",
        operation_gate=operation_gate,
        stop_current_worker=lambda **kw: True,
        clear_polling_stop=lambda: None,
        restart_generic_worker=restart,
        run_when_submissions_drained=x.run_when_submissions_drained,
        logger=logging.getLogger(),
    )
    remote = [pos]
    def load():
        sleep(0.1)
        return Mock(orders=[], positions=remote.copy())

    emergency._load_snapshot = load
    emergency._reconcile = lambda snapshot: {"auto_resume_safe": True}
    return emergency, signal, remote, operation_gate


@pytest.mark.parametrize("route", ["strategy", "portfolio"])
def test_exit_during_verified_rithmic_flatten_is_not_handed_back(
    engine_factory, signal_factory, position_factory, mock_exchange_adapter, route
):
    e = engine_factory()
    x = e.execution_engine
    a = mock_exchange_adapter
    emergency, s, remote, operation_gate = _rithmic_flatten(
        e, signal_factory, position_factory, a
    )
    log: list[Any] = []
    shared: dict[str, Any] = dict(
        adapter=a,
        execution_engine=x,
        account_service=e.account_service,
        profile="fixture",
        account_id="fixture",
        operation_gate=operation_gate,
        stop_order_event_stream=lambda **kw: log.append("stop_stream") or True,
        assert_leadership=lambda: None,
        restart_order_stream=lambda: log.append("restart_stream"),
        lockdown=lambda reason: log.append(("lockdown", reason)),
    )
    if route == "strategy":
        service = RithmicStrategyExitService(**shared, logger=logging.getLogger())
        execute = service.execute
    else:
        portfolio = RithmicPortfolioExitService(
            **shared,
            schedule_emergency_flatten=lambda reason: log.append(("comp", reason)),
            portfolio_id_for_sleeve=lambda sleeve: "pf",
        )

        def execute(signal, decision):
            return portfolio.execute(signal, decision, None)

        service = portfolio
    service._load_snapshot = lambda: Mock(orders=[], positions=remote.copy())
    service._reconcile = lambda snapshot: {"auto_resume_safe": True}

    def send(product_id, *, account_id):
        log.append("flatten_exit")
        close = Thread(
            target=x.execute_authoritative_exit_signal, args=(s, None, execute)
        )
        close.start()
        close.join(2)
        assert not close.is_alive()
        remote.clear()
        return True

    a.exit_authoritative_position = send
    result = emergency.execute(actor="operator", reason="t")
    assert result["authoritative_flatten_verified"]
    _join_handbacks()
    assert log == ["flatten_exit"]
    assert x._submission_gate_owner._exit_failures == 0


class _Panic(BaseException):
    pass


@pytest.mark.parametrize(
    "way_out", ["flat", "flat_after_error", "not_flat", "raises", "panics"]
)
def test_rithmic_flatten_releases_cover_on_every_way_out(
    engine_factory, signal_factory, position_factory, mock_exchange_adapter, way_out
):
    captured: dict[str, Any] = {}

    def build(**kwargs):
        captured.update(kwargs)
        return build_rithmic_runtime_owners(**kwargs)

    e = engine_factory(runtime_capabilities_factory=build)
    e._start_exchange_order_event_stream = Mock()
    x = e.execution_engine
    a = mock_exchange_adapter
    emergency, s, remote, _ = _rithmic_flatten(
        e,
        signal_factory,
        position_factory,
        a,
        restart=(
            captured["callbacks"].start_order_event_stream
            if way_out == "panics"
            else lambda: None
        ),
    )
    calls, coalesced = [], []

    def executor(signal, decision):
        calls.append(signal.timestamp)
        return {}

    def load():
        sleep(0.1)
        if coalesced and way_out in ("raises", "panics"):
            raise (_Panic if way_out == "panics" else RuntimeError)("snapshot lost")
        return Mock(orders=[], positions=remote.copy())

    def send(product_id, *, account_id):
        if not coalesced:
            close = Thread(
                target=x.execute_authoritative_exit_signal, args=(s, None, executor)
            )
            close.start()
            close.join(2)
            assert not close.is_alive()
            coalesced.append(True)
            assert not calls
        if way_out in ("flat", "flat_after_error"):
            remote.clear()
        if way_out == "flat_after_error":
            raise ExchangeError("ack lost")
        return True

    emergency._load_snapshot = load
    a.exit_authoritative_position = send
    if way_out in ("raises", "panics"):
        with pytest.raises(_Panic if way_out == "panics" else RuntimeError):
            emergency.execute(actor="operator", reason="t")
    else:
        result = emergency.execute(actor="operator", reason="t")
        assert result["authoritative_flatten_verified"] == way_out.startswith("flat")
    _join_handbacks()
    handed_back = [] if way_out.startswith("flat") else [s.timestamp]
    assert calls == handed_back
    assert not x._submission_gate_owner._closes_covered
    e.account_service.set_position(position_factory(quantity=Decimal(1)))
    x.execute_authoritative_exit_signal(
        s.model_copy(update={"timestamp": s.timestamp + 1}), None, executor
    )
    assert calls == handed_back + [s.timestamp + 1]


@pytest.mark.parametrize("compensate", [False, True])
def test_handback_without_a_thread_runs_outside_the_kill_lock(
    engine_factory,
    signal_factory,
    position_factory,
    mock_exchange_adapter,
    monkeypatch,
    compensate,
):
    e = engine_factory()
    x = e.execution_engine
    ops = e.ops_safety
    pos = position_factory(quantity=Decimal(1))
    e.account_service.set_position(pos)
    mock_exchange_adapter.get_all_positions = lambda: [pos]
    entered, release = Event(), Event()

    def place(order):
        entered.set()
        assert release.wait(5)
        raise ExchangeError("kill rejected")

    mock_exchange_adapter.place_order = place
    ops._write_event_best_effort = lambda **kw: None
    s = signal_factory(signal_type=SignalType.EXIT_LONG)
    locked = []

    def executor(signal, decision):
        locked.append(ops._kill_switch_lock.locked())
        if compensate:
            x.run_when_submissions_drained(
                lambda: ops.kill_switch(actor="compensation")
            )
            raise RuntimeError("cancel lost")
        return {}

    original = Thread.start

    def start(thread):
        if thread.name == "covered-exit-handback":
            raise RuntimeError("can't start new thread")
        return original(thread)

    monkeypatch.setattr(Thread, "start", start)
    e._halt_for_kill_switch()
    kill = Thread(target=lambda: ops.kill_switch(actor="operator"), daemon=True)
    kill.start()
    assert entered.wait(2)
    assert not x.execute_authoritative_exit_signal(s, None, executor)
    release.set()
    kill.join(3)
    assert not kill.is_alive()
    assert locked == [False]


@pytest.mark.parametrize("path", ["kill", "recovery"])
def test_handback_thread_starts_at_once_under_the_kill_lock(
    engine_factory,
    signal_factory,
    position_factory,
    mock_exchange_adapter,
    monkeypatch,
    path,
):
    e = engine_factory()
    g = e.execution_engine._submission_gate_owner
    ops = e.ops_safety
    pos = position_factory(quantity=Decimal(1))
    e.account_service.set_position(pos)
    mock_exchange_adapter.get_all_positions = lambda: [pos]
    entered, release = Event(), Event()

    def place(order):
        if order.intent_payload["source"] == "kill_switch":
            entered.set()
            assert release.wait(5)
            raise ExchangeError("kill rejected")
        return "ack"

    mock_exchange_adapter.place_order = place
    ops._write_event_best_effort = lambda **kw: None
    s = signal_factory(signal_type=SignalType.EXIT_LONG, quantity=Decimal(1))
    locked = []
    original = Thread.start

    def start(thread):
        if thread.name == "covered-exit-handback":
            locked.append(ops._kill_switch_lock.locked())
        return original(thread)

    monkeypatch.setattr(Thread, "start", start)
    if path == "recovery":
        assert g.try_begin_submission() is None
    e._halt_for_kill_switch()
    if path == "recovery":
        ops._drain_timeout = 0.05
        assert ops.kill_switch(actor="operator")["drain_timeout"]
        ops._drain_timeout = 30.0
    with ThreadPoolExecutor(1) as pool:
        future = (
            pool.submit(g.finish_submission)
            if path == "recovery"
            else pool.submit(ops.kill_switch, actor="operator")
        )
        try:
            assert entered.wait(2)
            assert not e.execution_engine.execute_signal(s)
        finally:
            release.set()
        future.result(3)
    assert _eventually(lambda: bool(locked))
    _join_handbacks()
    assert locked == [True]


@pytest.mark.parametrize("blocked", ["second_flatten", "audit"])
def test_failed_product_exit_is_sent_while_the_kill_is_still_busy(
    engine_factory,
    signal_factory,
    position_factory,
    mock_exchange_adapter,
    blocked,
):
    e = engine_factory()
    x = e.execution_engine
    ops = e.ops_safety
    s = signal_factory(signal_type=SignalType.EXIT_LONG, quantity=Decimal(1))
    first = position_factory(quantity=Decimal(1))
    second = position_factory(product_id="BINANCE:ETHUSDT-PERP", quantity=Decimal(1))
    e.account_service.set_position(first)
    mock_exchange_adapter.get_all_positions = lambda: [first, second]
    entered, fail = Event(), Event()
    busy, release, sent = Event(), Event(), Event()

    def flatten(strategy_id, product_id, side, quantity):
        if product_id == first.product_id:
            entered.set()
            assert fail.wait(5)
            raise ExchangeError("kill rejected")
        if blocked == "second_flatten":
            busy.set()
            assert release.wait(5)
        return "flattened"

    def audit(**kw):
        if blocked == "audit":
            busy.set()
            assert release.wait(5)

    placed = []

    def place(order):
        placed.append(order.product_id)
        sent.set()
        return "ack"

    x.flatten_position = flatten
    ops._write_event_best_effort = audit
    mock_exchange_adapter.place_order = place
    e._halt_for_kill_switch()
    with ThreadPoolExecutor(1) as pool:
        future = pool.submit(ops.kill_switch, actor="operator")
        try:
            assert entered.wait(2)
            assert not x.execute_signal(s)
            assert not x.execute_signal(
                s.model_copy(update={"product_id": second.product_id})
            )
            fail.set()
            assert busy.wait(2)
            assert sent.wait(2)
            assert not future.done()
            if blocked == "second_flatten":
                assert placed == [first.product_id]
        finally:
            fail.set()
            release.set()
        future.result(3)
    _join_handbacks()


def test_handback_without_a_thread_on_clear_runs_outside_the_kill_lock(
    engine_factory, signal_factory, monkeypatch
):
    e = engine_factory()
    g = e.execution_engine._submission_gate_owner
    ops = e.ops_safety
    s = signal_factory(signal_type=SignalType.EXIT_LONG)
    locked = []
    assert g.halt_and_drain(timeout=0)
    assert not g.begin_normal_exit(
        s, lambda: locked.append(ops._kill_switch_lock.locked())
    )
    original = Thread.start

    def start(thread):
        if thread.name == "covered-exit-handback":
            raise RuntimeError("can't start new thread")
        return original(thread)

    monkeypatch.setattr(Thread, "start", start)
    assert ops.clear_kill_switch(persist_clear=lambda: None)["cleared"]
    assert locked == [False]


def test_exit_is_handed_back_when_the_kill_leaves_the_position_open(
    engine_factory, signal_factory, position_factory, mock_exchange_adapter
):
    e = engine_factory()
    x = e.execution_engine
    ops = e.ops_safety
    s = signal_factory(signal_type=SignalType.EXIT_LONG, quantity=Decimal(1))
    pos = position_factory(quantity=Decimal(1))
    e.account_service.set_position(pos)
    mock_exchange_adapter.get_all_positions = lambda: [pos]
    ops._write_event_best_effort = lambda **kw: None
    placed = []

    def flatten(strategy_id, product_id, side, quantity):
        assert not x.execute_signal(s)
        return "flattened"

    def place(order):
        placed.append(order.product_id)
        return "ack"

    x.flatten_position = flatten
    mock_exchange_adapter.place_order = place
    e._halt_for_kill_switch()
    ops.kill_switch(actor="operator")
    _join_handbacks()
    assert placed == [s.product_id]

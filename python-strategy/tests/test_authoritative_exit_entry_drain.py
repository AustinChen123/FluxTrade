from concurrent.futures import ThreadPoolExecutor
from decimal import Decimal
from threading import Event

import pytest

from src.core.execution import ExecutionEngine, ExitDecision
from src.core.models import Position, PositionSide, Signal, SignalType


@pytest.mark.xfail(
    strict=True,
    raises=AssertionError,
    reason="AUDIT-T-03: authoritative EXIT_LONG waits for entry drain and is refused",
)
@pytest.mark.parametrize("kill_during_wait", [False, True], ids=["timeout", "kill"])
def test_exit_long_does_not_wait_for_unrelated_entry(
    kill_during_wait,
    mock_db_session,
    mock_clock,
    mock_exchange_adapter,
    mock_order_repo,
    signal_factory,
    monkeypatch,
):
    engine = ExecutionEngine(
        db_session=mock_db_session,
        clock=mock_clock,
        adapter=mock_exchange_adapter,
        order_repository=mock_order_repo,
    )
    gate = engine._submission_gate_owner
    size = Decimal("0.25")
    close = signal_factory(
        product_id="BINANCE:BTCUSDT-PERP", signal_type=SignalType.EXIT_LONG, quantity=size
    )
    mock_exchange_adapter.positions[close.product_id] = Position(
        strategy_id=close.strategy_id,
        product_id=close.product_id,
        side=PositionSide.LONG,
        quantity=size,
        entry_price=Decimal("42000"),
        unrealized_pnl=Decimal("0"),
    )
    entry = signal_factory(
        strategy_id="other", product_id="BINANCE:ETHUSDT-PERP", quantity=Decimal("1")
    )
    started = Event()
    release = Event()
    waited = Event()
    place_order = mock_exchange_adapter.place_order
    wait_for = gate._condition.wait_for
    drained = []
    submitted = []

    def hold_entry(order):
        started.set()
        release.wait()
        if kill_during_wait and waited.is_set():
            engine.halt_and_drain(timeout=0)
        return place_order(order)

    def short_wait(predicate, timeout=None):
        if timeout == 0 or predicate():
            return wait_for(predicate, timeout)
        waited.set()
        if kill_during_wait:
            release.set()
        result = wait_for(predicate, timeout=1 if kill_during_wait else 0.01)
        drained.append(result)
        return result

    def submit(signal: Signal, decision: ExitDecision) -> dict[str, object]:
        submitted.append((signal, decision.quantity, release.is_set()))
        return {"status": "verified_flat"}

    monkeypatch.setattr(mock_exchange_adapter, "place_order", hold_entry)
    monkeypatch.setattr(gate._condition, "wait_for", short_wait)
    with ThreadPoolExecutor(max_workers=1) as pool:
        pending = pool.submit(engine.execute_signal, entry)
        try:
            assert started.wait(timeout=1)
            assert gate.in_flight == 1
            accepted = engine.execute_authoritative_exit_signal(close, None, submit)
        finally:
            release.set()
        assert pending.result() is not None

    if waited.is_set():
        assert drained == [kill_during_wait]
        assert gate.submissions_halted is kill_during_wait
    assert (accepted, waited.is_set(), submitted) == (True, False, [(close, size, False)])

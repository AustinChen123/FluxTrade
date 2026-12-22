import logging
from concurrent.futures import Future
from decimal import Decimal
from threading import Event, Thread
from unittest.mock import Mock, patch

import pytest
from conftest import MockClock, MockExchangeAdapter
from test_signal_processor import DummyStrategy, make_candle

from src.core.execution import ExecutionEngine
from src.core.live_candle_application import LiveCandleApplicationService
from src.core.models import Position, PositionSide, Signal, SignalType
from src.core.orm_models import Strategy
from src.core.signal_execution_service import SignalExecutionService
from src.core.signal_processor import SignalProcessor
from src.core.strategy_registry import StrategyRegistry
from tests import test_s3_exit_persistence_pg

pytestmark = pytest.mark.integration
migrated_pg = test_s3_exit_persistence_pg.migrated_pg
QTY = Decimal(2)
PRODUCT = "S3TEST:MNQ-202612"


class Venue(MockExchangeAdapter):
    exchange_id = "S3TEST"


class AdmissionFailure(RuntimeError):
    pass


def _exercise(migrated_pg):
    _, normal = migrated_pg
    candle = make_candle(PRODUCT)
    application = LiveCandleApplicationService(
        environment_identity=lambda: "live", db_session_factory=normal
    )
    registry = StrategyRegistry()
    strategies = []
    with normal.begin() as db:
        for name, kind in (("exit22", SignalType.EXIT_LONG), ("entry22", SignalType.LONG)):
            db.add(Strategy(id=name, name=name))
            signal = Signal(
                strategy_id=name,
                product_id=PRODUCT,
                timeframe=candle.timeframe,
                timestamp=candle.timestamp,
                type=kind,
                quantity=QTY,
            )
            strategy = DummyStrategy(name, PRODUCT, result=signal)
            strategies.append(strategy)
            registry.register(strategy)

    entered, release = Event(), Event()
    admissions = []

    def admit(signal, bar):
        assert bar == candle
        assert signal.strategy_id == "entry22" and signal.type is SignalType.LONG
        admissions.append(signal.strategy_id)
        if not release.is_set():
            entered.set()
            assert release.wait(timeout=10)
            raise AdmissionFailure
        return True

    venue = Venue()
    venue.positions[PRODUCT] = Position(
        strategy_id="exit22",
        product_id=PRODUCT,
        side=PositionSide.LONG,
        quantity=QTY,
        entry_price=Decimal(60),
        unrealized_pnl=Decimal(0),
    )
    clock = MockClock()
    sent = []
    with patch("src.core.order_manager.create_redis_client"):
        execution = ExecutionEngine(
            db_session=None,
            db_session_factory=normal,
            adapter=venue,
            clock=clock,
            audit_external_orders=True,
            is_backtest=False,
        )

    service = SignalExecutionService(
        clock=clock,
        default_entry_quantity=lambda: QTY,
        check_risk=lambda signal, current_price: (True, "accepted"),
        route_authoritative_exit=lambda *args: (False, False),
        execute_signal=execution.execute_signal,
        execute_authoritative_exit_signal=Mock(),
        portfolio_id_for_sleeve=Mock(),
        audit_external_orders=lambda: True,
        db_session_factory=normal,
        event_logger=logging.getLogger(__name__),
    )
    def handle(signal, bar):
        sent.append((signal.strategy_id, signal.metadata["client_order_id"]))
        return service.process(signal, bar)

    processor = SignalProcessor(
        registry,
        execution,
        signal_handler=handle,
        entry_admission_handler=admit,
    )
    apply_new = processor.on_candle

    def unexpected(bar):
        pytest.fail("unexpected prior receipt")

    def ledger():
        rows = []
        for order in venue.open_orders:
            assert type(order.quantity) is Decimal and type(order.side) is str
            assert type(order.client_order_id) is str and order.client_order_id
            rows.append(
                (
                    order.strategy_id,
                    order.product_id,
                    order.side,
                    order.quantity,
                    order.client_order_id,
                )
            )
        return rows

    pending = Future()

    def run_application():
        try:
            application.apply(
                candle, apply_new=apply_new, rebuild_applied=unexpected
            )
        except BaseException as error:
            pending.set_exception(error)
        else:
            pending.set_result(None)

    worker = Thread(target=run_application, daemon=True)
    worker.start()
    try:
        assert entered.wait(timeout=5)
        before = ledger()
        for strategy in strategies:
            assert strategy.candles_received == [candle]
        exit_signal = strategies[0].result
        assert isinstance(exit_signal, Signal) and exit_signal.type is SignalType.EXIT_LONG
    finally:
        release.set()
        worker.join(timeout=10)
        assert not worker.is_alive()
    with pytest.raises(AdmissionFailure):
        pending.result(timeout=0)
    assert admissions == ["entry22"]
    assert not application.was_applied(candle)
    failed = ledger()
    assert all(row[2] == "sell" for row in failed)
    application.replay(
        candle,
        rewind_pending=lambda _: None,
        apply_new=apply_new,
        rebuild_applied=unexpected,
    )
    assert application.was_applied(candle)
    assert admissions == ["entry22"] * 2
    replayed = ledger()
    apply_new(candle)
    assert sorted(name for name, _ in set(sent)) == ["entry22", "exit22"], sent
    a, b = dict(sent)["exit22"], dict(sent)["entry22"]
    assert a != b
    expected = ("exit22", PRODUCT, "sell", Decimal(2), a)
    assert failed in ([], [expected])
    recovered = [expected, ("entry22", PRODUCT, "buy", Decimal(2), b)]
    assert replayed == recovered
    assert ledger() == recovered
    assert before in ([], [expected])
    return len(before)


def test_failed_entry_and_replay(migrated_pg):
    _exercise(migrated_pg)


@pytest.mark.xfail(
    strict=True,
    raises=pytest.RaisesExc(
        AssertionError, match=r"\Abefore release exits=0 expected=1(?:\n|\Z)"
    ),
    reason="AUDIT-G-02: pending EXIT waits for another strategy’s LONG admission",
)
def test_exit_before_admission_release(migrated_pg):
    count = _exercise(migrated_pg)
    expected = 1
    assert count == expected, f"before release exits={count} expected={expected}"

import logging
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import Mock, patch

import pytest
from sqlalchemy import event, select

from conftest import MockClock, MockExchangeAdapter
from src.core.execution import ExecutionEngine
from src.core.live_candle_application import LiveCandleApplicationService
from src.core.models import Candlestick, Position, PositionSide, Signal, SignalType
from src.core.orm_models import MarketDataApplication, Order, SignalAudit, Strategy
from src.core.signal_execution_service import SignalExecutionService
from src.core.signal_processor import SignalProcessor
from tests import test_s3_exit_persistence_pg

pytestmark = pytest.mark.integration
migrated_pg = test_s3_exit_persistence_pg.migrated_pg
OWNER = "exit16"
PRODUCT = "S3TEST:MNQ-202612"
QTY = Decimal("2")
PRICE = Decimal("21000.25")


class Venue(MockExchangeAdapter):
    exchange_id = "S3TEST"


class IntentFailure(RuntimeError):
    pass


def _exercise(migrated_pg, *, startup=False, sent=False):
    _, sessions = migrated_pg
    candle = Candlestick(
        product_id=PRODUCT,
        timeframe="1m",
        timestamp=1_800_000_000_000,
        open=PRICE,
        high=PRICE,
        low=PRICE,
        close=PRICE,
        volume=Decimal("10"),
    )
    venue = Venue()
    venue.positions[PRODUCT] = Position(
        strategy_id=OWNER,
        product_id=PRODUCT,
        side=PositionSide.LONG,
        quantity=QTY,
        entry_price=PRICE,
        unrealized_pnl=Decimal("0"),
    )
    with sessions.begin() as db:
        db.add(Strategy(id=OWNER, name=OWNER))

    def decide(bar):
        assert bar == candle
        return Signal(
            strategy_id=OWNER,
            product_id=bar.product_id,
            timeframe=bar.timeframe,
            timestamp=bar.timestamp,
            type=SignalType.EXIT_LONG,
            quantity=QTY,
        )

    strategy = SimpleNamespace(
        strategy_id=OWNER,
        product_id=PRODUCT,
        requirements=SimpleNamespace(timeframe="1m"),
        on_candle=decide,
    )
    registry = Mock()
    registry.list_active.return_value = [strategy]
    clock = MockClock()
    keys = []
    sends = []
    place = venue.place_order

    def submit(order):
        assert type(order.quantity) is Decimal
        assert type(order.side) is str
        sends.append((order.client_order_id, order.side, order.quantity))
        with sessions() as db:
            assert db.scalars(select(SignalAudit.client_order_id)).all() == [
                order.client_order_id
            ]
        return place(order)

    def build():
        with patch("src.core.order_manager.create_redis_client"):
            engine = ExecutionEngine(
                db_session=None,
                db_session_factory=sessions,
                adapter=venue,
                clock=clock,
                audit_external_orders=True,
                is_backtest=False,
            )

        def execute(signal, bar):
            keys.append(signal.metadata["client_order_id"])
            return engine.execute_signal(signal, bar)

        service = SignalExecutionService(
            clock=clock,
            default_entry_quantity=lambda: QTY,
            check_risk=lambda signal, current_price: (True, "accepted"),
            route_authoritative_exit=lambda *args: (False, False),
            execute_signal=execute,
            execute_authoritative_exit_signal=Mock(),
            portfolio_id_for_sleeve=Mock(),
            audit_external_orders=lambda: True,
            db_session_factory=sessions,
            event_logger=logging.getLogger(__name__),
        )
        processor = SignalProcessor(registry, engine, signal_handler=service.process)
        return engine, processor.on_candle

    application = LiveCandleApplicationService(
        environment_identity=lambda: "live",
        db_session_factory=sessions,
    )

    def fail_intent(mapper, connection, target):
        with sessions() as db:
            assert db.scalars(select(Order.status)).all() == ["NEW"]
        raise IntentFailure

    def unexpected(bar):
        pytest.fail("unexpected prior receipt")

    with patch.object(venue, "place_order", side_effect=submit):
        _, first = build()
        if sent:
            first(candle)
        else:
            event.listen(SignalAudit, "before_insert", fail_intent)
            try:
                with pytest.raises(IntentFailure):
                    application.apply(
                        candle, apply_new=first, rebuild_applied=unexpected
                    )
            finally:
                event.remove(SignalAudit, "before_insert", fail_intent)

        (key,) = keys
        assert type(key) is str and key
        expected = [(key, "sell", QTY)]
        assert sends == (expected if sent else [])
        with sessions() as db:
            order = db.scalars(select(Order)).one()
            assert order.client_order_id == key
            assert type(order.quantity) is Decimal and order.quantity == QTY
            assert db.scalars(select(MarketDataApplication)).all() == []
            if sent:
                assert order.exchange_order_id == venue.open_orders[0].exchange_order_id
            else:
                assert order.status == "NEW" and order.exchange_order_id is None
                assert db.scalars(select(SignalAudit)).all() == []

        engine, replay = build()
        if startup:
            engine.reconcile_recoverable_client_orders()
            with sessions() as db:
                assert db.scalars(select(Order.status)).all() == ["failed"]

        application.replay(
            candle,
            rewind_pending=lambda bar: None,
            apply_new=replay,
            rebuild_applied=unexpected,
        )
        assert keys == [key, key]
        with sessions() as db:
            receipts = db.scalars(select(MarketDataApplication)).all()
            assert db.scalars(select(Order.client_order_id)).all() == [key]
            if sent or sends:
                assert sends == expected
                (receipt,) = receipts
                assert (
                    receipt.environment,
                    receipt.product_id,
                    receipt.timeframe,
                    receipt.timestamp,
                ) == (
                    "live",
                    PRODUCT,
                    "1m",
                    candle.timestamp,
                )
            else:
                assert db.scalars(select(Order.exchange_order_id)).all() == [None]
                assert not receipts, (
                    f"unsent replay sends={len(sends)}, receipts={len(receipts)}"
                )


@pytest.mark.xfail(
    strict=True,
    raises=pytest.RaisesExc(
        AssertionError, match=r"\Aunsent replay sends=0, receipts=1(?:\n|\Z)"
    ),
    reason="AUDIT-A-10: new replay records completion without sending the exit",
)
def test_unsent_new(migrated_pg):
    _exercise(migrated_pg)


@pytest.mark.xfail(
    strict=True,
    raises=pytest.RaisesExc(
        AssertionError, match=r"\Aunsent replay sends=0, receipts=1(?:\n|\Z)"
    ),
    reason="AUDIT-A-10: startup_failed replay records completion without sending the exit",
)
def test_unsent_startup_failed(migrated_pg):
    _exercise(migrated_pg, startup=True)


def test_sent_replay(migrated_pg):
    _exercise(migrated_pg, sent=True)

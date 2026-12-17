from decimal import Decimal
from unittest.mock import patch

import pytest
from sqlalchemy import select

from conftest import MockClock, MockExchangeAdapter
from src.core.execution import ExecutionEngine
from src.core.interfaces.exchange import ExchangeOrderSnapshot, NetworkError
from src.core.models import Signal, SignalType
from src.core.orm_models import Order, Strategy, Trade
from tests import test_s3_exit_persistence_pg

pytestmark = pytest.mark.integration
migrated_pg = test_s3_exit_persistence_pg.migrated_pg
PRODUCT = "S3TEST:MNQ-202612"
OWNER = "adopt17"
BUY = Decimal("2")
PRICE = Decimal("21000.25")
STOP = Decimal("20900")
FEE = Decimal("1.25")


class Venue(MockExchangeAdapter):
    exchange_id = "S3TEST"


def _exercise(migrated_pg, filled: Decimal):
    _, sessions = migrated_pg
    with sessions.begin() as db:
        db.add(Strategy(id=OWNER, name=OWNER))
    venue = Venue()
    with patch("src.core.order_manager.create_redis_client") as cache:
        cache.return_value.hgetall.return_value = {}
        engine = ExecutionEngine(
            db_session=None,
            db_session_factory=sessions,
            adapter=venue,
            clock=MockClock(),
            audit_external_orders=True,
            is_backtest=False,
        )
    signal = Signal(
        strategy_id=OWNER,
        product_id=PRODUCT,
        timeframe="1m",
        timestamp=1_700_000_000_000,
        type=SignalType.LONG,
        quantity=BUY,
        stop_loss=STOP,
    )
    lost = NetworkError("submit reply lost")
    events = []

    def send(order):
        events.append(
            (
                "send",
                order.client_order_id,
                order.product_id,
                order.type,
                order.side,
                order.quantity,
                order.trigger_price,
            )
        )
        if len(events) == 1:
            raise lost
        return "SL-17"

    def lookup(client_order_id, product_id, *, order_type):
        events.append(("lookup", client_order_id, product_id, order_type))
        if len(events) != 2:
            return None
        return ExchangeOrderSnapshot(
            client_order_id=client_order_id,
            exchange_order_id="ENTRY-17",
            status="canceled",
            filled_quantity=filled,
            average_price=PRICE if filled else None,
            fee=FEE if filled else None,
            fee_asset="USD" if filled else None,
        )

    with (
        patch.object(venue, "place_order", side_effect=send),
        patch.object(venue, "get_order_by_client_id", side_effect=lookup),
        patch.object(venue, "cancel_order") as cancel,
        pytest.raises(NetworkError) as caught,
    ):
        engine.execute_signal(signal)
    assert caught.value is lost
    cancel.assert_not_called()
    assert engine.fill_position_cache_failed is False

    with sessions() as db:
        entry, child = db.scalars(select(Order).order_by(Order.side)).all()
        trades = db.scalars(select(Trade)).all()
        assert entry.strategy_id == child.strategy_id == OWNER
        assert entry.product_id == child.product_id == PRODUCT
        assert (entry.side, entry.type, child.side, child.type) == (
            "buy",
            "market",
            "sell",
            "stop_loss",
        )
        assert entry.client_order_id and child.client_order_id
        assert entry.client_order_id != child.client_order_id
        expected = [
            ("send", entry.client_order_id, PRODUCT, "market", "buy", BUY, None),
            ("lookup", entry.client_order_id, PRODUCT, "market"),
        ]
        if filled:
            expected.extend(
                [
                    ("lookup", child.client_order_id, PRODUCT, "stop_loss"),
                    (
                        "send",
                        child.client_order_id,
                        PRODUCT,
                        "stop_loss",
                        "sell",
                        filled,
                        STOP,
                    ),
                ]
            )
        assert events == expected
        for event in events:
            assert all(type(value) is str for value in event[:4])
            if event[0] == "send":
                assert type(event[5]) is Decimal
                assert type(event[4]) is str
                if event[3] == "stop_loss":
                    assert type(event[6]) is Decimal
        assert type(entry.status) is str
        assert type(entry.quantity) is type(entry.filled_quantity) is Decimal
        assert (entry.quantity, entry.filled_quantity, entry.status) == (
            BUY,
            filled,
            "CANCELLED",
        )
        assert type(child.quantity) is type(child.trigger_price) is Decimal
        assert child.trigger_price == STOP
        assert type(child.status) is str
        active = engine.order_manager.repo.list_orders_by_statuses(
            {"NEW", "SUBMITTED_UNCONFIRMED", "SUBMITTED", "PARTIALLY_FILLED"},
            exchange_id="S3TEST",
        )
        if not filled:
            assert not trades and not active
            assert child.quantity == BUY
            assert child.status == "failed"
            assert child.exchange_order_id is None
            return
        (trade,) = trades
        assert trade.order_id == entry.id
        assert type(trade.quantity) is type(trade.price) is type(trade.fee) is Decimal
        assert (trade.quantity, trade.price, trade.fee, trade.fee_asset) == (
            filled,
            PRICE,
            FEE,
            "USD",
        )
        assert child.quantity == filled
        assert child.exchange_order_id == "SL-17"
        if active:
            assert [row.id for row in active] == [child.id]
        expected_status = "SUBMITTED"
        expected_count = 1
        assert (child.status, len(active)) == (expected_status, expected_count), (
            f"adopted stop expected={expected_status}, active={expected_count}, "
            f"actual={child.status}, active={len(active)}"
        )


@pytest.mark.xfail(
    strict=True,
    raises=pytest.RaisesExc(
        AssertionError,
        match=r"\Aadopted stop expected=SUBMITTED, active=1, actual=failed, active=0(?:\n|\Z)",
    ),
    reason="AUDIT-A-11: terminal adoption fails the acknowledged one-unit stop",
)
def test_partial_cancel_keeps_stop(migrated_pg):
    _exercise(migrated_pg, Decimal("1"))


def test_zero_cancel_cleans_stop(migrated_pg):
    _exercise(migrated_pg, Decimal("0"))

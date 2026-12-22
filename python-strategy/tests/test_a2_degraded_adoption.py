import os
from decimal import Decimal
from unittest.mock import patch
from uuid import uuid4

import pytest
import redis
from sqlalchemy import select

from conftest import MockClock, MockExchangeAdapter
from src.core.execution import ExecutionEngine
from src.core.interfaces.exchange import ExchangeOrderSnapshot, NetworkError
from src.core.models import Signal, SignalType
from src.core.orm_models import Order, Strategy, Trade
from src.core.risk_manager import AccountService
from tests import test_s3_exit_persistence_pg

migrated_pg = test_s3_exit_persistence_pg.migrated_pg
pytestmark = [
    pytest.mark.integration,
    pytest.mark.skipif(
        not os.getenv("FLUXTRADE_REDIS_INTEGRATION_URL"), reason="requires test Redis"
    ),
]

PRODUCT = "S3TEST:MNQ-202612"
BUY = Decimal("2")
PRICE = Decimal("21000.25")
FEE = Decimal("1.25")


class Exchange(MockExchangeAdapter):
    exchange_id = "S3TEST"


@pytest.fixture
def cache():
    with redis.Redis.from_url(
        os.environ["FLUXTRADE_REDIS_INTEGRATION_URL"], decode_responses=True
    ) as client:
        yield client


def _exercise(migrated_pg, cache, *, degraded: bool):
    _, sessions = migrated_pg
    owner = uuid4().hex
    key = f"state:position:{owner}:{PRODUCT}"
    exchange = Exchange()
    with sessions.begin() as db:
        db.add(Strategy(id=owner, name=owner))

    with (
        patch("src.core.order_manager.create_redis_client", return_value=cache),
        patch("src.core.risk_manager.create_redis_client", return_value=cache),
    ):
        engine = ExecutionEngine(
            db_session=None,
            db_session_factory=sessions,
            adapter=exchange,
            clock=MockClock(),
            account_service=AccountService(),
            audit_external_orders=True,
            is_backtest=False,
        )

    signal = Signal(
        strategy_id=owner,
        product_id=PRODUCT,
        timeframe="1m",
        timestamp=1_700_000_000_000,
        type=SignalType.LONG,
        quantity=BUY,
    )
    reads = []
    hgetall = cache.hgetall

    def read(name):
        reads.append(name)
        if degraded:
            raise redis.ConnectionError("position read failed")
        return hgetall(name)

    def lookup(client_order_id, product_id, *, order_type):
        return ExchangeOrderSnapshot(
            client_order_id=client_order_id,
            exchange_order_id="EX-15",
            status="filled",
            filled_quantity=BUY,
            average_price=PRICE,
            fee=FEE,
            fee_asset="USD",
        )

    caught = False
    lost = NetworkError("submit reply lost")
    with (
        patch.object(exchange, "place_order", side_effect=lost) as send,
        patch.object(exchange, "get_order_by_client_id", side_effect=lookup) as query,
        patch.object(cache, "hgetall", side_effect=read),
    ):
        try:
            result = engine.execute_signal(signal)
        except NetworkError as error:
            assert degraded and error is lost
            caught = True
            result = None

    send.assert_called_once()
    submitted = send.call_args.args[0]
    assert submitted.client_order_id
    query.assert_called_once_with(
        submitted.client_order_id, PRODUCT, order_type=submitted.type
    )
    assert reads == [key]
    assert engine.fill_position_cache_failed is degraded
    projection = cache.hgetall(key)
    if degraded:
        assert projection == {}
    else:
        assert projection["quantity"] == "2" and projection["entry_price"] == "21000.25"

    with sessions() as db:
        order = db.scalars(select(Order)).one()
        trades = db.scalars(select(Trade)).all()
        (trade,) = trades
        assert order.id == submitted.id == trade.order_id
        assert order.client_order_id == submitted.client_order_id
        assert order.product_id == trade.product_id == PRODUCT
        assert order.side == trade.side == "buy"
        assert type(order.quantity) is type(order.filled_quantity) is Decimal
        assert order.quantity == order.filled_quantity == BUY
        assert type(trade.quantity) is type(trade.price) is type(trade.fee) is Decimal
        assert (trade.quantity, trade.price, trade.fee, trade.fee_asset) == (
            BUY,
            PRICE,
            FEE,
            "USD",
        )
        assert type(order.status) is str
        if not caught:
            assert result == order.id
        assert order.status == "FILLED", (
            f"adoption status={order.status}, trades={len(trades)}"
        )
        assert result == order.id


@pytest.mark.xfail(
    strict=True,
    raises=pytest.RaisesExc(
        AssertionError, match=r"\Aadoption status=failed, trades=1(?:\n|\Z)"
    ),
    reason="AUDIT-A-09: failed position read relabels an adopted full fill as failed",
)
def test_degraded_adoption(migrated_pg, cache):
    _exercise(migrated_pg, cache, degraded=True)


def test_healthy_adoption(migrated_pg, cache):
    _exercise(migrated_pg, cache, degraded=False)

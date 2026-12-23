import os
from decimal import Decimal
from unittest.mock import patch
from uuid import uuid4

import pytest
import redis
from sqlalchemy import select

from src.core.execution import ExecutionEngine
from src.core.interfaces.exchange import ExchangeOrderEvent
from src.core.models import PositionSide, SignalType
from src.core.orm_models import Order, Strategy, Trade
from src.core.risk_manager import AccountService
from conftest import MockClock, MockExchangeAdapter
from tests.test_ops_safety import _make_signal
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


class MissingProjection(AssertionError):
    pass


class Exchange(MockExchangeAdapter):
    exchange_id = "S3TEST"


@pytest.fixture
def cache():
    with redis.Redis.from_url(
        os.environ["FLUXTRADE_REDIS_INTEGRATION_URL"], decode_responses=True
    ) as client:
        yield client


def _exercise(migrated_pg, cache, *, written):
    _, sessions = migrated_pg
    owner = uuid4().hex
    key = f"state:position:{owner}:{PRODUCT}"
    exchange = Exchange()
    with sessions.begin() as db:
        db.add(Strategy(id=owner, name=owner))

    def start():
        with (
            patch("src.core.order_manager.create_redis_client", return_value=cache),
            patch("src.core.risk_manager.create_redis_client", return_value=cache),
        ):
            account = AccountService()
            engine = ExecutionEngine(
                db_session=None,
                db_session_factory=sessions,
                adapter=exchange,
                clock=MockClock(),
                account_service=account,
                audit_external_orders=True,
                is_backtest=False,
            )
        return engine, account

    engine, _ = start()
    assert cache.hgetall(key) == {}
    entry_id = engine.execute_signal(_make_signal(owner, PRODUCT, BUY))
    assert type(entry_id) is str
    with sessions() as db:
        order = db.get_one(Order, entry_id)
        assert order.status == "SUBMITTED" and order.side == "buy"
        assert type(order.quantity) is Decimal and order.quantity == BUY
        event = ExchangeOrderEvent(
            status="filled",
            product_id=PRODUCT,
            client_order_id=order.client_order_id,
            exchange_order_id=order.exchange_order_id,
            cumulative_filled_quantity=BUY,
            cumulative_average_price=PRICE,
        )

    def committed_trade():
        with sessions() as db:
            trade = db.scalars(select(Trade)).one()
            assert (trade.order_id, trade.product_id, trade.side) == (
                entry_id,
                PRODUCT,
                "buy",
            )
            assert type(trade.quantity) is type(trade.price) is Decimal
            assert (trade.quantity, trade.price) == (BUY, PRICE)
            filled = db.get_one(Order, entry_id)
            assert filled.status == "FILLED"
            assert (
                type(filled.filled_quantity) is Decimal
                and filled.filled_quantity == BUY
            )
            return trade.id

    balance = Decimal("0") + BUY
    script = engine.order_manager.update_position_script
    assert script is not None
    ids = []

    def interrupt(*, args):
        ids.append(committed_trade())
        assert cache.hgetall(key) == {}
        if written:
            assert script(args=args) == "OK"
        raise redis.ConnectionError("reply lost" if written else "before HSET")

    with patch.object(engine.order_manager, "update_position_script", interrupt):
        result = engine.process_exchange_order_event(event)
    assert result["action"] == "applied_position_cache_failed"
    assert ids == [committed_trade()]
    initial = cache.hgetall(key)
    if written:
        assert initial["quantity"] == "2" and initial["entry_price"] == "21000.25"
    else:
        assert initial == {}

    def replay_fill(current):
        replay = current.process_exchange_order_event(event)
        assert replay["action"] == "applied"
        assert type(replay["fill_quantity"]) is Decimal and replay["fill_quantity"] == 0
        assert [committed_trade()] == ids

    replay_fill(engine)
    restarted, account = start()
    replay_fill(restarted)
    projection = cache.hgetall(key)
    position = account.get_position_for_exit(owner, PRODUCT)
    exit_signal = _make_signal(owner, PRODUCT, balance)
    exit_signal.type = SignalType.EXIT_LONG
    exit_id = restarted.execute_signal(exit_signal)
    if (
        not projection
        and position is None
        and exit_id is None
        and len(exchange.open_orders) == 1
    ):
        raise MissingProjection(
            "committed buy missing after replay and restart, EXIT_LONG skipped"
        )
    assert type(projection["quantity"]) is type(projection["entry_price"]) is str
    assert Decimal(projection["quantity"]) == balance
    assert Decimal(projection["entry_price"]) == PRICE
    assert position is not None and position.side == PositionSide.LONG
    assert type(position.quantity) is type(position.entry_price) is Decimal
    assert (position.quantity, position.entry_price) == (balance, PRICE)
    assert type(exit_id) is str and exit_id != entry_id
    entry, close = exchange.open_orders
    assert (entry.id, close.id) == (entry_id, exit_id)
    assert (close.strategy_id, close.product_id, close.side) == (owner, PRODUCT, "sell")
    assert (
        close.intent_payload is not None and close.intent_payload["reduce_only"] is True
    )
    assert type(close.quantity) is Decimal and balance - close.quantity == Decimal("0")
    assert [committed_trade()] == ids


@pytest.mark.xfail(
    strict=True,
    raises=MissingProjection,
    reason="AUDIT-A-04: zero-delta replay leaves pre-HSET buy absent and skips EXIT_LONG",
)
def test_before_hset(migrated_pg, cache):
    _exercise(migrated_pg, cache, written=False)


def test_lost_reply(migrated_pg, cache):
    _exercise(migrated_pg, cache, written=True)

import os
import re
from decimal import Decimal
from typing import cast
from unittest.mock import patch
from uuid import uuid4

import pytest
import redis
from sqlalchemy import select

from conftest import MockClock, MockExchangeAdapter
from src.core.execution import ExecutionEngine
from src.core.interfaces.exchange import ExchangeOrderEvent
from src.core.models import Position, PositionSide
from src.core.ops_safety import OpsSafetyService
from src.core.orm_models import Order, Product, Strategy, Trade
from src.core.risk_manager import AccountService
from tests import test_s3_exit_persistence_pg

pytestmark = pytest.mark.integration
migrated_pg = test_s3_exit_persistence_pg.migrated_pg
ONE = Decimal("1")
TWO = Decimal("2")
ZERO = Decimal("0")
PRICE = Decimal("21000.25")


class Venue(MockExchangeAdapter):
    exchange_id = "S3TEST"

    def get_all_positions(self):
        return list(self.positions.values())


@pytest.fixture
def cache():
    url = os.getenv("FLUXTRADE_REDIS_INTEGRATION_URL")
    if not url:
        pytest.skip("isolated Redis required")
    symbol = "MNQ" + uuid4().hex.upper()
    product = f"S3TEST:{symbol}-202612"
    positions = f"state:position:*:{product}"
    stream = "stream:trades"
    with redis.Redis.from_url(url, decode_responses=True) as client:

        def trade_ids():
            rows = cast(list[tuple[str, dict[str, str]]], client.xrange(stream))
            return [
                entry
                for entry, fields in rows
                if fields.get("product_id") == product
            ]

        existed = client.exists(stream)
        try:
            yield client, symbol, product
        finally:
            for key in list(client.scan_iter(positions)):
                client.delete(key)
            for entry in trade_ids():
                client.xdel(stream, entry)
            if not existed and client.xlen(stream) == 0:
                client.delete(stream)
                assert not client.exists(stream)
            assert not list(client.scan_iter(positions))
            assert not trade_ids()


def _start(sessions, venue, client):
    with (
        patch("src.core.order_manager.create_redis_client", return_value=client),
        patch("src.core.risk_manager.create_redis_client", return_value=client),
    ):
        account = AccountService()
        engine = ExecutionEngine(
            db_session=None,
            db_session_factory=sessions,
            adapter=venue,
            clock=MockClock(),
            audit_external_orders=True,
            is_backtest=False,
        )
    return engine, account, OpsSafetyService(engine, account, sessions)


def _balances(client, account, product):
    balances = {}
    for key in client.scan_iter(f"state:position:*:{product}"):
        owner = key.removeprefix("state:position:").removesuffix(f":{product}")
        raw = client.hget(key, "quantity")
        assert type(raw) is str
        quantity = Decimal(raw)
        position = account.get_position_for_exit(owner, product)
        if quantity == ZERO:
            assert position is None
        else:
            assert position is not None
            assert type(position.quantity) is Decimal
            assert position.quantity == abs(quantity)
            assert position.side is (
                PositionSide.LONG if quantity > ZERO else PositionSide.SHORT
            )
            balances[owner] = quantity
    return balances


def _exercise(migrated_pg, cache, owners, remote):
    _, sessions = migrated_pg
    cache, symbol, product = cache
    with sessions.begin() as db:
        db.add(
            Product(
                id=product, exchange_id="S3TEST", base_asset=symbol, quote_asset="USD"
            )
        )
        for owner in owners:
            db.add(Strategy(id=owner, name=owner))
            cache.hset(
                f"state:position:{owner}:{product}",
                mapping={
                    "quantity": str(ONE),
                    "entry_price": "21000",
                },
            )
    venue = Venue()
    venue.positions[product] = Position(
        strategy_id="LIVE",
        product_id=product,
        side=PositionSide.LONG,
        quantity=remote,
        entry_price=PRICE,
        unrealized_pnl=ZERO,
    )
    engine, account, ops = _start(sessions, venue, cache)
    assert _balances(cache, account, product) == dict.fromkeys(owners, ONE)
    ops.kill_switch(actor="operator")
    (order,) = venue.open_orders
    assert (order.product_id, order.side, order.type) == (product, "sell", "market")
    assert type(order.quantity) is Decimal and order.quantity == remote
    assert order.intent_payload and order.intent_payload["reduce_only"] is True
    remaining = remote - order.quantity
    assert remaining == ZERO
    venue.positions.clear()
    venue.open_orders.clear()
    event = ExchangeOrderEvent(
        status="filled",
        product_id=product,
        client_order_id=order.client_order_id,
        exchange_order_id=order.exchange_order_id,
        cumulative_filled_quantity=order.quantity,
        cumulative_average_price=PRICE,
    )
    result = engine.process_exchange_order_event(event, allow_remote_side_effects=False)
    assert result["action"] == "applied"
    with sessions() as db:
        saved = db.scalars(select(Order)).one()
        trade = db.scalars(select(Trade)).one()
        assert saved.id == trade.order_id == order.id
        assert saved.status == "FILLED"
        assert (
            type(saved.filled_quantity)
            is type(trade.quantity)
            is type(trade.price)
            is Decimal
        )
        assert saved.filled_quantity == trade.quantity == remote
        assert (trade.product_id, trade.side, trade.price) == (product, "sell", PRICE)
    assert (
        ops.clear_kill_switch(
            persist_clear=lambda: ops.persist_kill_switch_state(
                "OK", actor="operator", reason=None
            )
        )["cleared"]
        is True
    )
    with redis.Redis.from_url(
        os.environ["FLUXTRADE_REDIS_INTEGRATION_URL"], decode_responses=True
    ) as fresh:
        _, restarted, safety = _start(sessions, venue, fresh)
        assert safety.latest_kill_switch_state() == "OK"
        actual = _balances(fresh, restarted, product)
    if len(owners) == 2:
        assert sum(actual.values(), ZERO) == remaining
    expected = {owner: ONE - ONE for owner in owners}
    observed = {owner: actual.get(owner, ZERO) for owner in owners} | actual
    assert observed == expected, (
        f"flat expected={expected} actual={dict(sorted(observed.items()))}"
    )


@pytest.mark.xfail(
    strict=True,
    raises=pytest.RaisesExc(
        AssertionError,
        match=r"\A"
        + re.escape(
            "flat expected={'alpha': Decimal('0')} actual={'alpha': Decimal('-1')}"
        )
        + r"(?:\n|\Z)",
    ),
    reason="AUDIT-A-23: remote excess reverses the sole local owner",
)
def test_remote_excess(migrated_pg, cache):
    _exercise(migrated_pg, cache, ("alpha",), TWO)


@pytest.mark.xfail(
    strict=True,
    raises=pytest.RaisesExc(
        AssertionError,
        match=r"\A"
        + re.escape(
            "flat expected={'alpha': Decimal('0'), 'beta': Decimal('0')} "
            "actual={'__ops_kill_switch__': Decimal('-2'), 'alpha': Decimal('1'), 'beta': Decimal('1')}"
        )
        + r"(?:\n|\Z)",
    ),
    reason="AUDIT-A-23: net zero hides two longs and an ops short",
)
def test_offsetting_owners(migrated_pg, cache):
    _exercise(migrated_pg, cache, ("alpha", "beta"), TWO)


def test_matched_owner(migrated_pg, cache):
    _exercise(migrated_pg, cache, ("alpha",), ONE)

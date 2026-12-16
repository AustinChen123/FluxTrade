from collections import Counter
from decimal import Decimal
from unittest.mock import MagicMock, patch

import pytest

from src.core.execution import ExecutionEngine
from src.core.interfaces.exchange import ExchangeOrderEvent
from src.core.models import OrderSide, OrderStatus, SignalType
from tests.conftest import MockClock, MockExchangeAdapter, MockOrderRepository
from tests.test_ops_safety import (
    PRODUCT_ID,
    STRATEGY_ID,
    _make_null_db_session_factory,
    _make_position,
    _make_signal,
)

HELD = Decimal("1.25")
PRICE = Decimal("50000")
OTHER = "strat_beta"


class MissingGroupCancel(AssertionError):
    pass


class Exchange(MockExchangeAdapter):
    exchange_id = "BINANCE"

    def __init__(self):
        super().__init__()
        self.calls = []
        self.client_ids = {}

    def cancel_order(self, order_id, product_id, *, order_type=None):
        self.calls.append((order_id, product_id, order_type))
        return super().cancel_order(order_id, product_id, order_type=order_type)

    def cancel_order_by_client_id(
        self, client_order_id, product_id, *, order_type=None
    ):
        self.calls.append((self.client_ids[client_order_id], product_id, order_type))
        return super().cancel_order_by_client_id(
            client_order_id, product_id, order_type=order_type
        )


def _exercise(kind="market", quantity=HELD, protected=True, other=False):
    exchange = Exchange()
    repo = MockOrderRepository()
    with patch("src.core.order_manager.create_redis_client") as factory:
        cache = factory.return_value
        engine = ExecutionEngine(
            db_session=MagicMock(),
            db_session_factory=_make_null_db_session_factory(),
            adapter=exchange,
            clock=MockClock(),
            order_repository=repo,
            audit_external_orders=True,
            is_backtest=False,
        )
    positions = {}
    balances = {STRATEGY_ID: Decimal(0), OTHER: Decimal(0)}
    trades = []

    def project(*, args):
        assert type(args[8]) is type(args[9]) is str
        positions[f"state:position:{args[0]}:{args[1]}"] = {
            "quantity": args[8],
            "entry_price": args[9],
        }

    cache.hgetall.side_effect = lambda key: positions.get(key, {})
    script = cache.register_script.return_value
    script.side_effect = project

    def fill(order, owner, side, size):
        assert (order.strategy_id, order.product_id) == (owner, PRODUCT_ID)
        assert order.side == side.value
        assert type(order.quantity) is Decimal and order.quantity == size
        event = ExchangeOrderEvent(
            status="filled",
            product_id=PRODUCT_ID,
            client_order_id=order.client_order_id,
            exchange_order_id=order.exchange_order_id,
            cumulative_filled_quantity=size,
            cumulative_average_price=PRICE,
        )
        balances[owner] += size if side is OrderSide.BUY else -size
        trades.append((order.id, PRODUCT_ID, side, size, PRICE))
        snapshots = []
        for delta in (size, Decimal(0)):
            result = engine.process_exchange_order_event(event)
            assert result["action"] == "applied"
            assert (
                type(result["fill_quantity"]) is Decimal
                and result["fill_quantity"] == delta
            )
            assert [
                (t.order_id, t.product_id, t.side, t.quantity, t.price)
                for t in repo.trades
            ] == trades
            assert all(
                type(t.side) is OrderSide
                and type(t.quantity) is type(t.price) is Decimal
                for t in repo.trades
            )
            assert script.call_count == len(trades)
            assert (
                Decimal(positions[f"state:position:{owner}:{PRODUCT_ID}"]["quantity"])
                == balances[owner]
                >= 0
            )
            snapshots.append(tuple(exchange.calls))
        return snapshots

    def enter(owner, legs):
        signal = _make_signal(owner, quantity=HELD)
        if legs:
            signal.stop_loss = PRICE - 1000
            signal.take_profit = PRICE + 1000
        entry_id = engine.execute_signal(signal)
        assert isinstance(entry_id, str)
        fill(repo.orders[entry_id], owner, OrderSide.BUY, HELD)
        children = [
            o
            for o in repo.orders.values()
            if o.strategy_id == owner and o.id != entry_id
        ]
        assert sorted(o.type for o in children) == (
            ["stop_loss", "take_profit"] if legs else []
        )
        for leg, sibling in zip(children, reversed(children)):
            assert leg.intent_payload is not None
            assert leg.intent_payload["pending_entry_order_id"] == entry_id
            assert leg.intent_payload["linked_order_id"] == sibling.id
            assert leg.status == OrderStatus.SUBMITTED.value
            assert type(leg.exchange_order_id) is str
            assert type(leg.quantity) is Decimal and leg.quantity == HELD
            assert leg in exchange.open_orders
            if leg.client_order_id:
                exchange.client_ids[leg.client_order_id] = leg.exchange_order_id
        return children

    original = enter(STRATEGY_ID, protected)
    foreign = enter(OTHER, True) if other else []
    expected = Counter(
        (leg.exchange_order_id, PRODUCT_ID, leg.type) for leg in original
    )
    exchange.positions[PRODUCT_ID] = _make_position(quantity=balances[STRATEGY_ID])
    signal = _make_signal(quantity=quantity)
    signal.type = SignalType.EXIT_LONG
    if kind == "limit":
        signal.price = PRICE
    before = set(repo.orders)
    exit_id = engine.execute_signal(signal)
    assert isinstance(exit_id, str)
    assert set(repo.orders) - before == {exit_id}
    close = repo.orders[exit_id]
    assert type(close.type) is str and close.type == kind
    assert close.intent_payload is not None
    assert close.intent_payload["reduce_only"] is True
    assert not exchange.calls
    first, replay = fill(close, STRATEGY_ID, OrderSide.SELL, quantity)
    assert all(type(field) is str for call in replay for field in call)
    kept = foreign + (original if balances[STRATEGY_ID] else [])
    for leg in kept:
        assert leg.status == OrderStatus.SUBMITTED.value and leg in exchange.open_orders
        assert all(call[0] != leg.exchange_order_id for call in replay)
    if other:
        assert balances[OTHER] == HELD
        assert Counter(replay) <= expected
    elif balances[STRATEGY_ID] or not protected:
        assert first == replay == ()
    else:
        if not first and not replay:
            raise MissingGroupCancel(
                f"{kind} flatten issued zero original SL/TP cancels"
            )
        assert Counter(first) == Counter(replay) == expected


@pytest.mark.xfail(
    strict=True,
    raises=MissingGroupCancel,
    reason="AUDIT-A-03: market flatten issues no original SL/TP cancels",
)
def test_market_flatten():
    _exercise()


@pytest.mark.xfail(
    strict=True,
    raises=MissingGroupCancel,
    reason="AUDIT-A-03: limit flatten issues no original SL/TP cancels",
)
def test_limit_flatten():
    _exercise("limit")


def test_partial_exit_keeps_protection():
    _exercise(quantity=Decimal("0.5"))


def test_other_group_untouched():
    _exercise(other=True)


def test_no_legs_zero_cancels():
    _exercise(protected=False)

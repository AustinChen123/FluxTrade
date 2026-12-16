from concurrent.futures import ThreadPoolExecutor
from decimal import Decimal
from threading import Event
from unittest.mock import MagicMock, patch

import pytest

from src.core.execution import ExecutionEngine
from src.core.interfaces.exchange import ExchangeOrderEvent
from src.core.models import OrderSide, OrderStatus
from src.core.ops_safety import OpsSafetyService
from tests.conftest import MockClock, MockExchangeAdapter, MockOrderRepository
from tests.test_ops_safety import (
    PRODUCT_ID,
    STRATEGY_ID,
    FakeAccountService,
    _make_null_db_session_factory,
    _make_order,
    _make_position,
    _make_signal,
)

HELD = Decimal("2")
LATE = Decimal("0.5")
PRICE = Decimal("50000")
WAIT_SECONDS = 5
FOREIGN = "BYBIT:BTCUSDT-PERP"


class Exchange(MockExchangeAdapter):
    exchange_id = "BINANCE"

    def __init__(self):
        super().__init__()
        self.entered = Event()
        self.release = Event()
        self.calls = []
        self.orders = []

    def place_order(self, order):
        self.orders.append(order)
        if len(self.orders) == 1:
            self.entered.set()
            assert self.release.wait(WAIT_SECONDS)
            return "EX-entry"
        self.calls.append(
            (
                order.strategy_id,
                order.product_id,
                order.side,
                order.type,
                order.quantity,
                (order.intent_payload or {}).get("reduce_only"),
            )
        )
        return "EX-reduce"

    def cancel_terminal_state_delivered_by_order_events(self, order_type=None):
        return True

    def cancel_order(self, order_id, product_id, *, order_type=None):
        self.calls.append((order_id, product_id, order_type))
        return True

    def cancel_order_by_client_id(
        self, client_order_id, product_id, *, order_type=None
    ):
        self.calls.append((client_order_id, product_id, order_type))
        return True


def _exercise(blocked: bool):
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
    for name in ("stop", "target", "foreign"):
        order = _make_order(name, OrderStatus.SUBMITTED.value, side="sell")
        order.filled_quantity = Decimal(0)
        if name == "foreign":
            order.product_id = FOREIGN
            order.exchange_id = "BYBIT"
        repo.add_order(order)
    repo.update_position(STRATEGY_ID, PRODUCT_ID, "buy", HELD, PRICE, "LONG")
    start = repo.get_position(STRATEGY_ID, PRODUCT_ID)
    assert start is not None and start.side == "BUY"
    assert type(start.quantity) is Decimal and start.quantity == HELD
    initial = start.quantity
    position = {"quantity": str(initial), "entry_price": str(start.entry_price)}

    def project_to_cache(*, args):
        position.update(quantity=args[8], entry_price=args[9])

    cache.hgetall.return_value = position
    script = cache.register_script.return_value
    script.side_effect = project_to_cache
    service = OpsSafetyService(
        engine,
        FakeAccountService(positions=[_make_position(quantity=HELD)]),
        _make_null_db_session_factory(),
        drain_timeout=0,
    )
    if not blocked:
        exchange.release.set()
    with ThreadPoolExecutor(max_workers=2) as pool:
        entry = pool.submit(engine.execute_signal, _make_signal(quantity=LATE))
        entry.add_done_callback(lambda _: exchange.entered.set())
        try:
            assert exchange.entered.wait(WAIT_SECONDS)
            if blocked:
                assert not entry.done()
            else:
                assert entry.result(timeout=WAIT_SECONDS) is not None
            kill = pool.submit(service.kill_switch, actor="ops")
            result = kill.result(timeout=WAIT_SECONDS)
            before = tuple(exchange.calls)
        finally:
            exchange.release.set()
        assert entry.result(timeout=WAIT_SECONDS) is not None

    buy, sell = exchange.orders
    assert type(buy.client_order_id) is str and buy.client_order_id
    assert buy.side is OrderSide.BUY and type(buy.quantity) is Decimal
    assert (buy.product_id, buy.quantity) == (PRODUCT_ID, LATE)
    assert sell.side is OrderSide.SELL and type(sell.quantity) is Decimal
    assert sell.intent_payload["reduce_only"] is True
    cancels = {
        ("cli-stop", PRODUCT_ID, "market"),
        ("cli-target", PRODUCT_ID, "market"),
        (buy.client_order_id, PRODUCT_ID, "market"),
    }
    reduce = (STRATEGY_ID, PRODUCT_ID, OrderSide.SELL, "market", HELD, True)
    assert result["cancel_failures"] == result["flatten_failures"] == []
    if not blocked:
        assert result["drain_timeout"] is False
        assert (
            type(result["cancelled_orders"])
            is type(result["flattened_positions"])
            is int
        )
        assert result["cancelled_orders"] == 3 and result["flattened_positions"] == 1
    balance = HELD
    expected = []
    for order, side, quantity in (
        (sell, OrderSide.SELL, HELD),
        (buy, OrderSide.BUY, LATE),
    ):
        balance += quantity if side is OrderSide.BUY else -quantity
        expected.append((order.id, PRODUCT_ID, side, quantity, PRICE))
        event = ExchangeOrderEvent(
            status="filled",
            product_id=PRODUCT_ID,
            client_order_id=order.client_order_id,
            exchange_order_id=order.exchange_order_id,
            cumulative_filled_quantity=quantity,
            cumulative_average_price=PRICE,
        )
        for delta in (quantity, Decimal(0)):
            applied = engine.process_exchange_order_event(
                event, allow_remote_side_effects=False
            )
            assert applied["action"] == "applied"
            assert type(applied["fill_quantity"]) is Decimal
            assert applied["fill_quantity"] == delta
            net = initial + sum(
                trade.quantity if trade.side is OrderSide.BUY else -trade.quantity
                for trade in repo.trades
            )
            assert net == balance >= 0
            assert script.call_count == len(expected)
            assert Decimal(position["quantity"]) == net
            assert [
                (t.order_id, t.product_id, t.side, t.quantity, t.price)
                for t in repo.trades
            ] == expected
            assert all(
                type(t.side) is OrderSide
                and type(t.quantity) is type(t.price) is Decimal
                for t in repo.trades
            )
    assert len(exchange.orders) == 2
    assert len(exchange.calls) == 4
    assert all(
        all(type(x) is str for x in call) for call in exchange.calls if len(call) == 3
    )
    assert set(exchange.calls) == cancels | {reduce}
    assert repo.orders["foreign"].status == OrderStatus.SUBMITTED.value
    if blocked and result["drain_timeout"] is True and not before:
        raise AssertionError(
            "pending drain: no cancels or reduction before entry release"
        )
    visible = (
        cancels - {(buy.client_order_id, PRODUCT_ID, "market")} if blocked else cancels
    )
    assert visible <= set(before[: before.index(reduce)])


@pytest.mark.xfail(
    strict=True,
    raises=pytest.RaisesExc(
        AssertionError,
        match=r"\Apending drain: no cancels or reduction before entry release\Z",
    ),
    reason="AUDIT-A-01: an in-flight entry delays emergency cancels and reduction",
)
def test_kill_during_entry_submit():
    _exercise(True)


def test_kill_after_entry_submit():
    _exercise(False)

from decimal import Decimal
from unittest.mock import MagicMock, patch

import pytest

from conftest import MockClock, MockExchangeAdapter, MockOrderRepository
from src.core.execution import ExecutionEngine
from src.core.interfaces.exchange import ExchangeOrderEvent
from src.core.models import OrderSide, OrderStatus
from src.core.ops_safety import OpsSafetyService
from tests.test_ops_safety import (
    PRODUCT_ID,
    STRATEGY_ID,
    FakeAccountService,
    _make_null_db_session_factory,
    _make_order,
    _make_position,
)

HELD = Decimal("2")
PRICE = Decimal("50000")
ZERO = Decimal(0)


class Exchange(MockExchangeAdapter):
    exchange_id = "BINANCE"

    def __init__(self):
        super().__init__()
        self.cancels = []

    def cancel_terminal_state_delivered_by_order_events(self, order_type=None):
        return True

    def cancel_order_by_client_id(
        self, client_order_id, product_id, *, order_type=None
    ):
        self.cancels.append((client_order_id, product_id, order_type))
        return True


def _exercise(late: Decimal | None):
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
    repo.update_position(STRATEGY_ID, PRODUCT_ID, "buy", HELD, PRICE, "LONG")
    position = {"quantity": str(HELD), "entry_price": str(PRICE)}

    def project(*, args):
        position.update(quantity=args[8], entry_price=args[9])

    cache.hgetall.return_value = position
    script = cache.register_script.return_value
    script.side_effect = project

    class Account(FakeAccountService):
        def get_all_positions(self):
            quantity = Decimal(position["quantity"])
            return [_make_position(quantity=quantity)] if quantity else []

    service = OpsSafetyService(
        engine, Account(), _make_null_db_session_factory(), drain_timeout=0
    )
    expected = []

    def deliver(order, status, cumulative, delta):
        event = ExchangeOrderEvent(
            status=status,
            product_id=PRODUCT_ID,
            client_order_id=order.client_order_id,
            exchange_order_id=order.exchange_order_id,
            cumulative_filled_quantity=cumulative,
            cumulative_average_price=PRICE if cumulative else None,
        )
        applied = engine.process_exchange_order_event(
            event, allow_remote_side_effects=False
        )
        assert applied["action"] == "applied"
        assert type(applied["fill_quantity"]) is Decimal
        assert applied["fill_quantity"] == delta
        if delta:
            expected.append((order.id, PRODUCT_ID, OrderSide.SELL, delta, PRICE))
        assert [
            (t.order_id, t.product_id, t.side, t.quantity, t.price)
            for t in repo.trades
        ] == expected
        assert all(
            type(t.side) is OrderSide and type(t.quantity) is type(t.price) is Decimal
            for t in repo.trades
        )
        balance = HELD - sum(row[3] for row in expected)
        assert Decimal(position["quantity"]) == balance >= ZERO
        assert script.call_count == len(expected)

    def kill(operation, cancellations):
        result = service.kill_switch(actor="ops", operation_id=operation)
        assert result["drain_timeout"] is False
        assert result["cancel_failures"] == result["flatten_failures"] == []
        assert type(result["cancelled_orders"]) is int
        assert result["cancelled_orders"] == cancellations
        assert type(result["flattened_positions"]) is int
        return result["flattened_positions"]

    def check_close(order, quantity):
        assert (order.strategy_id, order.product_id) == (STRATEGY_ID, PRODUCT_ID)
        assert order.side is OrderSide.SELL and order.type == "market"
        assert type(order.quantity) is Decimal and order.quantity == quantity
        assert order.intent_payload["reduce_only"] is True
        assert order.intent_payload["source"] == "kill_switch"
        assert order.status == OrderStatus.SUBMITTED.value

    entry = None
    if late is None:
        entry = _make_order("entry", OrderStatus.SUBMITTED.value, side="buy")
        entry.filled_quantity = ZERO
        repo.add_order(entry)
    first = kill("first", int(late is None))
    (original,) = exchange.open_orders
    check_close(original, HELD)
    if late is None:
        assert entry is not None
        assert exchange.cancels == [("cli-entry", PRODUCT_ID, "market")]
        deliver(entry, "cancelled", ZERO, ZERO)
        assert entry.status == OrderStatus.CANCELLED.value
        assert first == 1
        close, residual = original, HELD
    else:
        assert not exchange.cancels
        second = kill("second", 1)
        assert exchange.cancels == [(original.client_order_id, PRODUCT_ID, "market")]
        check_close(original, HELD)
        if late:
            deliver(original, "partially_filled", late, late)
            assert original.status == OrderStatus.PARTIALLY_FILLED.value
        deliver(original, "cancelled", late, ZERO)
        assert original.status == OrderStatus.CANCELLED.value
        residual = HELD - late
        if late == ZERO:
            assert second == 0, f"zero-fill cancel counted as {second} flattened"
        assert len(exchange.open_orders) == 2, f"residual close expected, order count={len(exchange.open_orders)}"
        close = exchange.open_orders[1]
        assert close.id != original.id
        check_close(close, residual)
    deliver(close, "filled", residual, residual)
    deliver(close, "filled", residual, ZERO)
    assert close.status == OrderStatus.FILLED.value
    assert Decimal(position["quantity"]) == ZERO
    assert len(exchange.open_orders) == (1 if late is None else 2)


@pytest.mark.xfail(
    strict=True,
    raises=pytest.RaisesExc(
        AssertionError, match=r"\Azero-fill cancel counted as 1 flattened(?:\n|\Z)"
    ),
    reason="AUDIT-A-05: second kill counts a reused close cancelled without fills",
)
def test_delayed_zero_fill_cancel():
    _exercise(ZERO)


@pytest.mark.xfail(
    strict=True,
    raises=pytest.RaisesExc(
        AssertionError, match=r"\Aresidual close expected, order count=1(?:\n|\Z)"
    ),
    reason="AUDIT-A-05: reused close leaves no residual order after late partial and cancel",
)
def test_late_partial_only_closes_residual():
    _exercise(Decimal("0.5"))


def test_single_kill_counts_once():
    _exercise(None)

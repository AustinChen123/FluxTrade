from contextlib import nullcontext
from decimal import Decimal
from unittest.mock import MagicMock

import pytest
from sqlalchemy.orm import Session

from src.core.execution import ExecutionEngine
from src.core.interfaces.exchange import ExchangeOrderSnapshot
from src.core.models import OrderStatus

ORDER = Decimal("2")
ZERO = Decimal("0")
ONE = Decimal("1")
PRICE = Decimal("160")


@pytest.fixture
def reconcile(
    mock_db_session: Session,
    mock_clock,
    mock_exchange_adapter,
    mock_order_repo,
    order_factory,
):
    engine = ExecutionEngine(
        db_session=mock_db_session,
        clock=mock_clock,
        adapter=mock_exchange_adapter,
        order_repository=mock_order_repo,
        db_session_factory=lambda: nullcontext(mock_db_session),
        is_backtest=True,
    )
    order = order_factory(
        client_order_id="client-terminal",
        exchange_order_id="EX-terminal",
        status=OrderStatus.SUBMITTED.value,
        quantity=ORDER,
        filled_quantity=ZERO,
        filled_price=None,
    )
    mock_order_repo.add_order(order)

    def run(cumulative: Decimal | None, *, event=False, cancelled=False):
        snapshot = ExchangeOrderSnapshot(
            client_order_id="client-terminal",
            exchange_order_id="EX-terminal",
            status="cancelled" if cancelled else "closed",
            filled_quantity=cumulative,
            average_price=PRICE if cumulative else None,
            fee=Decimal("0.08") if cumulative else None,
            fee_asset="USDC" if cumulative else None,
        )
        lookup = MagicMock(return_value=snapshot)
        mock_exchange_adapter.get_order_by_client_id = lookup
        recover = (
            engine.resync_recoverable_order_events
            if event
            else engine.reconcile_recoverable_client_orders
        )
        payload = recover()
        lookup.assert_called_once_with(
            "client-terminal", order.product_id, order_type=order.type
        )
        results = payload["results"]
        assert isinstance(results, list)
        (result,) = results
        valid = cancelled or cumulative == ORDER
        if event and not valid:
            if cumulative is None:
                action = "unresolved_missing_terminal_fill_quantity"
            elif cumulative > ORDER:
                action = "unresolved_exchange_fill_exceeds_order_quantity"
            else:
                action = "unresolved_terminal_fill_quantity_below_order_quantity"
            assert result["action"] == action
        for attempt in range(2):
            if attempt:
                payload = recover()
            trades = mock_order_repo.trades
            assert type(order.filled_quantity) is Decimal
            for trade in trades:
                assert type(trade.quantity) is Decimal and trade.quantity > ZERO
                assert type(trade.price) is Decimal and trade.price == PRICE
            recorded = sum((trade.quantity for trade in trades), ZERO)
            assert order.filled_quantity == recorded
            if valid:
                expected = ONE if cancelled else ORDER
                assert len(trades) == 1 and recorded == expected
                assert order.status == (
                    OrderStatus.CANCELLED.value
                    if cancelled
                    else OrderStatus.FILLED.value
                )
                assert payload["unresolved_count"] == 0
            else:
                if event or not cumulative:
                    assert trades == [] and recorded == ZERO
                assert recorded <= ORDER, (
                    f"{cumulative} excess recorded={recorded}, trades={len(trades)}"
                )
                assert recorded <= (cumulative or ZERO)
                assert order.status != OrderStatus.FILLED.value, (
                    f"{cumulative} false completion recorded={recorded}, trades={len(trades)}"
                )
                assert payload["unresolved_count"] == 1

    return run


@pytest.mark.xfail(
    strict=True,
    raises=pytest.RaisesExc(
        AssertionError, match=r"\ANone false completion recorded=0, trades=0(?:\n|\Z)"
    ),
    reason="AUDIT-A-08: startup accepts missing cumulative quantity for a closed order",
)
def test_startup_missing(reconcile):
    reconcile(None)


@pytest.mark.xfail(
    strict=True,
    raises=pytest.RaisesExc(
        AssertionError, match=r"\A0 false completion recorded=0, trades=0(?:\n|\Z)"
    ),
    reason="AUDIT-A-08: startup accepts zero cumulative quantity for a closed order",
)
def test_startup_zero(reconcile):
    reconcile(ZERO)


@pytest.mark.xfail(
    strict=True,
    raises=pytest.RaisesExc(
        AssertionError, match=r"\A1 false completion recorded=1, trades=1(?:\n|\Z)"
    ),
    reason="AUDIT-A-08: startup accepts short cumulative quantity for a closed order",
)
def test_startup_short(reconcile):
    reconcile(ONE)


@pytest.mark.xfail(
    strict=True,
    raises=pytest.RaisesExc(
        AssertionError, match=r"\A3 excess recorded=3, trades=1(?:\n|\Z)"
    ),
    reason="AUDIT-A-08: startup accepts excess cumulative quantity for a closed order",
)
def test_startup_excess(reconcile):
    reconcile(Decimal("3"))


@pytest.mark.parametrize(
    "quantity",
    [None, ZERO, ONE, Decimal("3")],
    ids=["missing", "zero", "short", "excess"],
)
def test_event_rejects_invalid_quantity(reconcile, quantity):
    reconcile(quantity, event=True)


@pytest.mark.parametrize("event", [False, True], ids=["startup", "event"])
def test_complete(reconcile, event):
    reconcile(ORDER, event=event)


@pytest.mark.parametrize("event", [False, True], ids=["startup", "event"])
def test_partial_cancel(reconcile, event):
    reconcile(ONE, event=event, cancelled=True)

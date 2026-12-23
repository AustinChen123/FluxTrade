from contextlib import nullcontext
from decimal import Decimal
from unittest.mock import MagicMock

import pytest
from sqlalchemy.orm import Session

from src.core.execution import ExecutionEngine
from src.core.interfaces.exchange import ExchangeOrderEvent, ExchangeOrderSnapshot
from src.core.models import OrderStatus

SIZE = Decimal("2")
ZERO = Decimal("0")
ENTRY = Decimal("42000")
STOP = Decimal("41000")
FEE = Decimal("0.08")


@pytest.fixture
def offline(mock_db_session: Session, mock_clock, mock_exchange_adapter, mock_order_repo, signal_factory):
    adapter = mock_exchange_adapter
    repo = mock_order_repo
    engine = ExecutionEngine(
        db_session=mock_db_session,
        clock=mock_clock,
        adapter=adapter,
        order_repository=repo,
        db_session_factory=lambda: nullcontext(mock_db_session),
        audit_external_orders=True,
        is_backtest=True,
    )
    entry_id = engine.execute_signal(
        signal_factory(quantity=SIZE, price=ENTRY, stop_loss=STOP, take_profit=Decimal("43000"))
    )
    entry = repo.orders[entry_id]
    engine.process_exchange_order_event(
        ExchangeOrderEvent(
            status="filled",
            product_id=entry.product_id,
            exchange_order_id=entry.exchange_order_id,
            cumulative_filled_quantity=SIZE,
            cumulative_average_price=ENTRY,
        )
    )
    (sl,) = [o for o in repo.orders.values() if o.type == "stop_loss"]
    (tp,) = [o for o in repo.orders.values() if o.type == "take_profit"]
    assert entry.status == OrderStatus.FILLED.value
    assert sl.intent_payload["linked_order_id"] == str(tp.id)
    for leg in (sl, tp):
        assert leg.status == OrderStatus.SUBMITTED.value
        assert type(leg.quantity) is type(leg.filled_quantity) is Decimal
        assert leg.quantity == SIZE and leg.filled_quantity == ZERO

    def working():
        return sum(o.exchange_order_id == tp.exchange_order_id for o in adapter.open_orders)

    assert working() == 1

    def reconcile(filled: Decimal):
        remaining = SIZE - filled
        snapshots = {
            sl.client_order_id: ExchangeOrderSnapshot(
                client_order_id=sl.client_order_id,
                exchange_order_id=sl.exchange_order_id,
                status="cancelled" if remaining else "filled",
                filled_quantity=filled,
                average_price=STOP,
                fee=FEE,
                fee_asset="USDC",
            ),
            tp.client_order_id: ExchangeOrderSnapshot(
                client_order_id=tp.client_order_id,
                exchange_order_id=tp.exchange_order_id,
                status="open",
                filled_quantity=ZERO,
                average_price=None,
            ),
        }
        adapter.get_order_by_client_id = MagicMock(
            side_effect=lambda client_order_id, *args, **kwargs: snapshots[client_order_id]
        )
        by_client = MagicMock(wraps=adapter.cancel_order_by_client_id)
        by_id = MagicMock(wraps=adapter.cancel_order)
        adapter.cancel_order_by_client_id = by_client
        adapter.cancel_order = by_id
        payload = engine.reconcile_recoverable_client_orders()
        results = payload["results"]
        assert isinstance(results, list)
        (result,) = [r for r in results if r["order_id"] == sl.id]
        assert sl.status == (OrderStatus.CANCELLED if remaining else OrderStatus.FILLED).value
        assert type(sl.filled_quantity) is Decimal and sl.filled_quantity == filled
        opening, closing = repo.trades
        assert (opening.order_id, closing.order_id) == (entry.id, sl.id)
        assert type(opening.quantity) is type(closing.quantity) is Decimal
        assert opening.quantity == SIZE and opening.quantity - closing.quantity == remaining
        assert type(closing.price) is type(closing.fee) is Decimal
        assert (closing.price, closing.fee, closing.fee_asset) == (STOP, FEE, "USDC")
        assert type(result["unresolved"]) is bool
        assert type(payload["unresolved_count"]) is int
        return (
            repo.orders[tp.id].status,
            working(),
            by_client.call_count + by_id.call_count,
            result["repair_action"],
            result["unresolved"],
            payload["unresolved_count"],
        )

    return reconcile


@pytest.mark.xfail(
    strict=True,
    raises=pytest.RaisesExc(
        AssertionError,
        match=(
            r"\Asibling expected=\('SUBMITTED', 1, 0, "
            r"'unresolved_protective_partial_fill_requires_resize', True, 1\), "
            r"actual=\('SUBMITTED', 0, 1, 'filled_delta_and_marked_cancelled', False, 0\)(?:\n|\Z)"
        ),
    ),
    reason="AUDIT-A-12: offline partial stop cancels the working sibling without reporting resize",
)
def test_offline_partial_cancel_keeps_sibling(offline):
    actual = offline(Decimal("1"))
    expected = (
        "SUBMITTED",
        1,
        0,
        "unresolved_protective_partial_fill_requires_resize",
        True,
        1,
    )
    assert actual == expected, f"sibling expected={expected!r}, actual={actual!r}"


def test_offline_full_fill_cancels_sibling(offline):
    assert offline(SIZE) == ("CANCELLED", 0, 1, "filled_from_exchange_snapshot", False, 0)

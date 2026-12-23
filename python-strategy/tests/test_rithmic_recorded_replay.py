import json
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace

import pytest

from src.core.adapters.rithmic_native_bracket import build_native_bracket_plan
from src.core.adapters.rithmic_order_observation import (
    project_rithmic_order_event,
    resolve_rithmic_order_event_identity,
)
from src.core.client_order_id import linked_client_order_id
from src.core.models import OrderSide, OrderStatus
from src.core.order_event_sync import OrderEventApplier
from src.core.order_manager import OrderManager
from src.core.product_registry import InstrumentSpec

PRODUCT_ID = "RITHMIC:MNQ-202703"
PRODUCTS = {("CME", "MNQH7"): PRODUCT_ID}
FIXTURE = Path(__file__).parent / "fixtures" / "rithmic_trade1_order_events.json"


def _recorded_events():
    projected = []
    for row in json.loads(FIXTURE.read_text()):
        event = SimpleNamespace(**row)
        product_id, native_identity = resolve_rithmic_order_event_identity(
            event, account_id="ACCOUNT", products_by_native_identity=PRODUCTS
        )
        projected.append(
            project_rithmic_order_event(
                event,
                product_id=product_id,
                client_order_id=event.client_order_id,
                native_identity=native_identity,
            )
        )
    return projected


def _applier(order_manager):
    return OrderEventApplier(
        order_manager=order_manager,
        journal_fill=None,
        fail_pending_conditionals_for_terminal_entry=lambda _order: None,
        protective_terminal_without_fill_failure=lambda _order: None,
        write_conditional_warning=lambda **_kwargs: None,
        place_pending_conditionals_for_entry=lambda _order: [],
        protective_partial_fill_requires_resize=lambda _order, _state: None,
        cancel_linked_conditional_for_protection_fill=lambda _order: None,
    )


@pytest.mark.parametrize("deliveries", [1, 2])
def test_recorded_live_events_reach_final_order_state(
    deliveries, mock_clock, mock_order_repo, order_factory
):
    applier = _applier(OrderManager(mock_order_repo, mock_clock, is_backtest=True))
    orders = {}
    for client_order_id, side in (
        ("client-1", OrderSide.BUY),
        ("client-2", OrderSide.BUY),
        ("client-3", OrderSide.SELL),
    ):
        orders[client_order_id] = order_factory(
            client_order_id=client_order_id,
            product_id=PRODUCT_ID,
            side=side.value,
            quantity=Decimal("1"),
            status=OrderStatus.SUBMITTED.value,
            filled_quantity=Decimal("0"),
        )
        mock_order_repo.add_order(orders[client_order_id])

    for event in _recorded_events():
        for _ in range(deliveries):
            result = applier.process_exchange_order_event(event)
            assert not str(result["action"]).startswith(("unresolved", "unknown")), (
                result
            )

    assert {
        client_order_id: (
            order.exchange_order_id,
            order.status,
            order.filled_quantity,
            order.filled_price,
        )
        for client_order_id, order in orders.items()
    } == {
        "client-1": (
            "basket-1",
            OrderStatus.CANCELLED.value,
            Decimal("0"),
            Decimal("0"),
        ),
        "client-2": (
            "basket-2",
            OrderStatus.FILLED.value,
            Decimal("1"),
            Decimal("28097.5"),
        ),
        "client-3": (
            "basket-3",
            OrderStatus.FILLED.value,
            Decimal("1"),
            Decimal("28096"),
        ),
    }
    assert [(trade.price, trade.quantity) for trade in mock_order_repo.trades] == [
        (Decimal("28097.5"), Decimal("1")),
        (Decimal("28096"), Decimal("1")),
    ]


def _incident_order(order_type, **values):
    suffix = {"stop_loss": "sl", "take_profit": "tp"}.get(order_type)
    parent = "strategy-execution-short-1"
    return SimpleNamespace(
        id=order_type,
        product_id=PRODUCT_ID,
        type=order_type,
        side="buy" if suffix else "sell",
        quantity=Decimal("1"),
        price=None,
        client_order_id=linked_client_order_id(parent, suffix) if suffix else parent,
        intent_payload={},
        **values,
    )


@pytest.mark.xfail(
    strict=True,
    raises=AssertionError,
    reason="AUDIT-F1: far take-profit distance crosses zero at the actual fill price",
)
def test_incident_take_profit_stays_positive_at_the_actual_fill():
    tick = Decimal("0.25")
    actual_fill = Decimal("20000")
    plan = build_native_bracket_plan(
        [
            _incident_order("market", min_notional_reference_price=Decimal("20000.75")),
            _incident_order("stop_loss", trigger_price=Decimal("20100.75")),
            _incident_order("take_profit", trigger_price=Decimal("0.25")),
        ],
        validate_order=lambda _order: None,
        get_instrument_spec=lambda product_id: InstrumentSpec(
            product_id=product_id,
            exchange="rithmic",
            symbol="MNQH7",
            base="MNQ",
            quote="USD",
            quantity_step=Decimal("1"),
            price_tick=tick,
        ),
        order_side=lambda order: order.side,
        persist=False,
    )

    if plan["stop_ticks"] != 400:
        raise RuntimeError("the stop loss must still be sent")
    target_ticks = plan["target_ticks"]
    assert target_ticks is None or actual_fill - target_ticks * tick > 0

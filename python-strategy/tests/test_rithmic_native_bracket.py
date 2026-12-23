from dataclasses import dataclass, field
from decimal import Decimal
from pathlib import Path
from unittest.mock import MagicMock

import pytest

import src.core.adapters.rithmic_recovery as rithmic_recovery_module
from src.core.client_order_id import linked_client_order_id
from src.core.adapters.rithmic_native_bracket import (
    audit_native_bracket_fill,
    build_native_bracket_plan,
    build_native_protection_request,
    build_restored_native_bracket_groups,
    merge_native_bracket_groups,
    native_bracket_leg_type,
    resolve_native_bracket_event_client_order_id,
    supports_native_bracket_group,
)
from src.core.interfaces.exchange import ExchangeError
from src.core.interfaces.conditional_orders import ConditionalOrderRecord
from src.core.product_registry import InstrumentSpec


PRODUCT_ID = "RITHMIC:NQ-202609"
SPEC = InstrumentSpec(
    product_id=PRODUCT_ID,
    exchange="rithmic",
    symbol="NQU6",
    base="NQ",
    quote="USD",
    quantity_step=Decimal("1"),
    price_tick=Decimal("0.25"),
)


@dataclass
class _ConditionalOrder:
    id: object = "entry-1"
    product_id: str = PRODUCT_ID
    side: str = "buy"
    type: str = "limit"
    status: str = "new"
    quantity: Decimal | None = Decimal("1")
    filled_quantity: Decimal | None = None
    filled_price: Decimal | None = None
    trigger_price: Decimal | None = None
    client_order_id: str | None = "strategy-execution-long-123"
    exchange_order_id: str | None = None
    intent_payload: dict[str, object] | None = field(default_factory=dict)
    price: Decimal | None = Decimal("20000.25")


class _NarrowConditionalRepository:
    def __init__(self) -> None:
        self.persisted: list[ConditionalOrderRecord] = []

    def get_conditional_order(self, order_id: str) -> ConditionalOrderRecord | None:
        return None

    def list_conditional_orders_by_statuses(
        self,
        statuses: set[str],
        exchange_id: str | None = None,
    ) -> list[ConditionalOrderRecord]:
        return []

    def persist_conditional_order(self, order: ConditionalOrderRecord) -> None:
        self.persisted.append(order)


def _client_id(order: _ConditionalOrder) -> str:
    assert order.client_order_id is not None
    return order.client_order_id


def _payload(order: _ConditionalOrder) -> dict[str, object]:
    assert order.intent_payload is not None
    return order.intent_payload


def _order(
    *,
    id: object = "entry-1",
    type: str = "limit",
    side: str = "buy",
    price: Decimal | None = Decimal("20000.25"),
    trigger_price: Decimal | None = None,
    client_order_id: str = "strategy-execution-long-123",
    intent_payload: dict[str, object] | None = None,
) -> _ConditionalOrder:
    return _ConditionalOrder(
        id=id,
        type=type,
        side=side,
        price=price,
        trigger_price=trigger_price,
        client_order_id=client_order_id,
        intent_payload={} if intent_payload is None else intent_payload,
    )


def _bracket_orders() -> tuple[_ConditionalOrder, _ConditionalOrder, _ConditionalOrder]:
    entry = _order()
    stop = _order(
        id="stop-1",
        type="stop_loss",
        side="sell",
        price=None,
        trigger_price=Decimal("19998.25"),
        client_order_id=linked_client_order_id(_client_id(entry), "sl"),
        intent_payload={"pending_entry_order_id": "entry-1"},
    )
    target = _order(
        id="target-1",
        type="take_profit",
        side="sell",
        price=None,
        trigger_price=Decimal("20003.25"),
        client_order_id=linked_client_order_id(_client_id(entry), "tp"),
        intent_payload={"pending_entry_order_id": "entry-1"},
    )
    return entry, stop, target


def _side(order: _ConditionalOrder) -> str:
    return str(order.side).lower()


def _filled_entry(
    *,
    side: str = "buy",
    filled_price: Decimal | None = Decimal("20000.75"),
) -> _ConditionalOrder:
    return _ConditionalOrder(
        type="market",
        side=side,
        filled_price=filled_price,
    )


def _native_leg(
    *,
    id: object = "stop-1",
    type: str = "stop_loss",
    trigger_price: Decimal | None = Decimal("19998.25"),
    intent_payload: dict[str, object] | None = None,
) -> _ConditionalOrder:
    return _ConditionalOrder(
        id=id,
        type=type,
        trigger_price=trigger_price,
        intent_payload=intent_payload
        if intent_payload is not None
        else {
            "placement_mode": "attach-at-entry",
            "price_tick": "0.25",
            "ticks": "8",
            "requested_price": "19998.25",
        },
    )


def test_fill_audit_returns_unhandled_for_deferred_protection():
    repository = _NarrowConditionalRepository()
    deferred = _native_leg(intent_payload={"placement_mode": "place-after-fill"})

    assert audit_native_bracket_fill(repository, _filled_entry(), [deferred]) is None
    assert repository.persisted == []


def test_fill_audit_rejects_mixed_native_and_deferred_group_before_mutation():
    repository = MagicMock()
    native = _native_leg()
    deferred = _native_leg(
        id="target-1",
        type="take_profit",
        intent_payload={"placement_mode": "place-after-fill"},
    )

    assert audit_native_bracket_fill(
        repository,
        _filled_entry(),
        [native, deferred],
    ) == [
        {
            "order_id": "entry-1",
            "order_type": "market",
            "reason": "mixed_native_and_deferred_protection",
        }
    ]
    assert native.intent_payload == {
        "placement_mode": "attach-at-entry",
        "price_tick": "0.25",
        "ticks": "8",
        "requested_price": "19998.25",
    }
    repository.persist_conditional_order.assert_not_called()


def test_fill_audit_rejects_missing_entry_fill_before_leg_mutation():
    repository = MagicMock()
    leg = _native_leg()

    assert audit_native_bracket_fill(
        repository,
        _filled_entry(filled_price=None),
        [leg],
    ) == [
        {
            "order_id": "entry-1",
            "order_type": "market",
            "reason": "native_bracket_entry_fill_price_missing",
        }
    ]
    repository.persist_conditional_order.assert_not_called()


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("price_tick", None),
        ("price_tick", "0"),
        ("ticks", "NaN"),
        ("requested_price", "-1"),
    ],
)
def test_fill_audit_rejects_invalid_metadata_without_persistence(field, value):
    repository = MagicMock()
    leg = _native_leg()
    _payload(leg)[field] = value

    assert audit_native_bracket_fill(
        repository,
        _filled_entry(),
        [leg],
    ) == [
        {
            "order_id": "stop-1",
            "order_type": "stop_loss",
            "reason": "native_bracket_audit_metadata_invalid",
        }
    ]
    repository.persist_conditional_order.assert_not_called()


@pytest.mark.parametrize(
    ("remote_price", "expected_confirmation", "expected_failures"),
    [
        (None, "pending_remote_event", []),
        ("19998.75", "confirmed", []),
        (
            "19998.50",
            "conflict",
            [
                {
                    "order_id": "stop-1",
                    "order_type": "stop_loss",
                    "reason": "native_bracket_remote_price_mismatch",
                }
            ],
        ),
    ],
)
def test_fill_audit_projects_exact_remote_confirmation(
    remote_price,
    expected_confirmation,
    expected_failures,
):
    repository = _NarrowConditionalRepository()
    leg = _native_leg()
    original_payload = _payload(leg)
    if remote_price is not None:
        original_payload["remote_effective_price"] = remote_price

    assert (
        audit_native_bracket_fill(
            repository,
            _filled_entry(),
            [leg],
        )
        == expected_failures
    )

    payload = _payload(leg)
    assert payload["actual_entry_fill_price"] == "20000.75"
    assert payload["expected_effective_price"] == "19998.75"
    assert payload["price_drift"] == "0.50"
    assert payload["protection_confirmation"] == expected_confirmation
    if expected_confirmation == "confirmed":
        assert leg.trigger_price == Decimal("19998.75")
        assert payload["effective_price"] == "19998.75"
    else:
        assert leg.trigger_price == Decimal("19998.25")
        assert "effective_price" not in payload
    assert repository.persisted == [leg]
    assert payload is not original_payload
    assert "actual_entry_fill_price" not in original_payload


def test_fill_audit_preserves_sell_stop_price_direction():
    repository = MagicMock()
    leg = _native_leg(
        trigger_price=Decimal("20002.25"),
        intent_payload={
            "placement_mode": "attach-at-entry",
            "price_tick": "0.25",
            "ticks": "8",
            "requested_price": "20002.25",
            "remote_effective_price": "20002.75",
        },
    )

    assert (
        audit_native_bracket_fill(
            repository,
            _filled_entry(side="sell"),
            [leg],
        )
        == []
    )
    assert leg.trigger_price == Decimal("20002.75")
    assert _payload(leg)["expected_effective_price"] == "20002.75"
    assert _payload(leg)["price_drift"] == "0.50"


def test_generic_execution_has_no_rithmic_native_fill_audit_policy():
    source = (Path(__file__).parents[1] / "src" / "core" / "execution.py").read_text()

    for provider_detail in (
        "_audit_native_bracket_fill",
        "native_bracket_entry_fill_price_missing",
        "native_bracket_audit_metadata_invalid",
        "native_bracket_remote_price_mismatch",
        "remote_effective_price",
    ):
        assert provider_detail not in source


@pytest.mark.parametrize(
    ("order_types", "expected"),
    [
        (("market",), False),
        (("limit",), False),
        (("market", "stop_loss"), True),
        (("limit", "take_profit"), True),
        (("limit", "trailing_stop"), True),
    ],
)
def test_atomic_group_eligibility_is_owned_once(order_types, expected):
    orders = [_order(type=order_type) for order_type in order_types]

    assert supports_native_bracket_group(orders) is expected


@pytest.mark.parametrize(
    ("price_type", "expected"),
    [
        ("stop_market", "stop_loss"),
        ("STOP_LIMIT", "stop_loss"),
        ("limit", "take_profit"),
        ("market_if_touched", "take_profit"),
        ("limit_if_touched", "take_profit"),
        ("market", None),
        (None, None),
    ],
)
def test_price_type_has_one_native_leg_classifier(price_type, expected):
    assert native_bracket_leg_type(price_type) == expected


def test_recovery_native_key_delegates_to_the_single_leg_classifier(monkeypatch):
    calls = []

    def classify(price_type):
        calls.append(price_type)
        return "stop_loss"

    monkeypatch.setattr(
        rithmic_recovery_module,
        "native_bracket_leg_type",
        classify,
    )

    remote = MagicMock(spec=rithmic_recovery_module._LedgerOrder)
    remote.original_basket_id = "parent-1"
    remote.price_type = "provider-token"

    assert rithmic_recovery_module._remote_native_key(remote) == (
        "parent-1",
        "stop_loss",
    )
    assert calls == ["provider-token"]


def test_plan_without_persistence_has_exact_ticks_and_no_metadata_mutation():
    entry, stop, target = _bracket_orders()
    original_payloads = tuple(dict(_payload(order)) for order in (entry, stop, target))

    plan = build_native_bracket_plan(
        [entry, stop, target],
        validate_order=lambda order: None,
        get_instrument_spec=lambda product_id: SPEC,
        order_side=_side,
        persist=False,
    )

    assert plan == {
        "entry": entry,
        "stop_ticks": 8,
        "target_ticks": 12,
        "leg_client_order_ids": {
            "stop_loss": stop.client_order_id,
            "take_profit": target.client_order_id,
        },
    }
    assert (
        tuple(_payload(order) for order in (entry, stop, target)) == original_payloads
    )


def test_plan_persists_exact_parent_and_child_metadata_after_validation():
    entry, stop, target = _bracket_orders()
    validation_trace = []

    build_native_bracket_plan(
        [entry, stop, target],
        validate_order=lambda order: validation_trace.append(order),
        get_instrument_spec=lambda product_id: SPEC,
        order_side=_side,
        persist=True,
    )

    assert validation_trace == [entry]
    assert _payload(entry)["native_protection"] == {
        "placement_mode": "attach-at-entry",
        "bracket_type": "target_and_stop_static",
        "reference_price": "20000.25",
        "price_tick": "0.25",
        "legs": {
            "stop_loss": {
                "order_id": "stop-1",
                "client_order_id": stop.client_order_id,
                "requested_price": "19998.25",
                "ticks": "8",
            },
            "take_profit": {
                "order_id": "target-1",
                "client_order_id": target.client_order_id,
                "requested_price": "20003.25",
                "ticks": "12",
            },
        },
    }
    assert _payload(stop)["native_leg_type"] == "stop_loss"
    assert _payload(target)["native_leg_type"] == "take_profit"


def test_restore_candidate_and_locked_merge_preserve_current_partial_state():
    entry, stop, target = _bracket_orders()
    build_native_bracket_plan(
        [entry, stop, target],
        validate_order=lambda order: None,
        get_instrument_spec=lambda product_id: SPEC,
        order_side=_side,
        persist=True,
    )
    _payload(stop)["native_parent_basket_id"] = "parent-1"
    restored = build_restored_native_bracket_groups([stop])

    groups, parent_ids = merge_native_bracket_groups(
        {
            "parent-1": {
                "entry": _client_id(entry),
                "take_profit": _client_id(target),
            }
        },
        {_client_id(entry)},
        restored,
    )

    assert groups == {
        "parent-1": {
            "entry": _client_id(entry),
            "stop_loss": _client_id(stop),
            "take_profit": _client_id(target),
        }
    }
    assert parent_ids == {_client_id(entry)}


def test_restore_conflict_does_not_mutate_current_state():
    current_groups = {"parent-1": {"entry": "entry-a", "stop_loss": "stop-a"}}
    current_parent_ids = {"entry-a"}

    with pytest.raises(ExchangeError, match="restore_metadata_conflict"):
        merge_native_bracket_groups(
            current_groups,
            current_parent_ids,
            {"parent-1": {"entry": "entry-b"}},
        )

    assert current_groups == {"parent-1": {"entry": "entry-a", "stop_loss": "stop-a"}}
    assert current_parent_ids == {"entry-a"}


@pytest.mark.parametrize(
    ("basket_id", "original_basket_id", "price_type", "expected"),
    [
        ("parent-1", None, None, "entry-1"),
        ("child-1", "parent-1", "stop_market", "stop-1"),
        ("child-2", "parent-1", "limit", "target-1"),
        ("unknown", "missing", "limit", None),
        ("unknown", None, "limit", None),
    ],
)
def test_event_identity_resolution_uses_exact_parent_state(
    basket_id,
    original_basket_id,
    price_type,
    expected,
):
    assert (
        resolve_native_bracket_event_client_order_id(
            client_order_id="entry-1",
            basket_id=basket_id,
            original_basket_id=original_basket_id,
            price_type=price_type,
            groups={
                "parent-1": {
                    "entry": "entry-1",
                    "stop_loss": "stop-1",
                    "take_profit": "target-1",
                }
            },
            parent_ids={"entry-1"},
        )
        == expected
    )


def test_modify_request_projects_exact_provider_arguments_without_io():
    _, stop, _ = _bracket_orders()
    stop.exchange_order_id = "child-stop-1"
    _payload(stop).update(
        {
            "placement_mode": "attach-at-entry",
            "entry_side": "buy",
            "reference_price": "20000.25",
        }
    )

    request = build_native_protection_request(
        stop,
        Decimal("19999.00"),
        get_instrument_spec=lambda product_id: SPEC,
    )

    assert request.basket_id == "child-stop-1"
    assert request.product_id == PRODUCT_ID
    assert request.quantity == "1"
    assert request.leg_type == "stop_loss"
    assert request.price == "19999.00"


@pytest.mark.parametrize(
    "entry_side,leg_type,remote,confirmation",
    [
        ("sell", "take_profit", "0", "confirmed"),
        ("sell", "take_profit", "0.25", "conflict"),
        ("buy", "stop_loss", "0", "conflict"),
    ],
)
def test_fill_audit_floors_only_the_short_take_profit_at_zero(
    entry_side, leg_type, remote, confirmation
):
    leg = _native_leg(type=leg_type)
    _payload(leg).update(ticks="8", remote_effective_price=remote)

    audit_native_bracket_fill(
        _NarrowConditionalRepository(),
        _filled_entry(side=entry_side, filled_price=Decimal("1.50")),
        [leg],
    )

    assert _payload(leg)["expected_effective_price"] == "-0.50"
    assert _payload(leg)["protection_confirmation"] == confirmation

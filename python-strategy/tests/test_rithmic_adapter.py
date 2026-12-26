import logging
import threading
from typing import Any
import weakref
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from decimal import Decimal, InvalidOperation
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

import src.core.adapters.rithmic_adapter as rithmic_adapter_module
from src.core.adapters import create_adapter
from src.core.adapters.rithmic_adapter import (
    RithmicExchangeAdapter,
    RithmicUnmappedOrderEvent,
)
from src.core.interfaces.exchange import (
    ExchangeError,
    ExchangeOrderEvent,
    ExchangeOrderSnapshot,
    NetworkError,
)
from src.core.models import PositionSide
from src.core.orm_models import Order
from src.core.order_reconciliation import OrderReconciler


PRODUCT_ID = "RITHMIC:NQ-202609"
INSTRUMENTS = {
    PRODUCT_ID: {
        "exchange": "CME",
        "quantity_step": "1",
        "price_tick": "0.25",
        "multiplier": "20",
    }
}


def order(**overrides):
    values = {
        "product_id": PRODUCT_ID,
        "client_order_id": "client-1",
        "type": "limit",
        "side": "buy",
        "quantity": Decimal("1"),
        "price": Decimal("20000.25"),
    }
    values.update(overrides)
    return SimpleNamespace(**values)


def event(**overrides):
    values = {
        "account_id": "ACCOUNT",
        "client_order_id": "client-1",
        "basket_id": "basket-1",
        "original_basket_id": None,
        "linked_basket_ids": None,
        "exchange_order_id": "exchange-1",
        "exchange": "CME",
        "symbol": "NQU6",
        "status": "partially_filled",
        "price": "20000.25",
        "trigger_price": None,
        "price_type": "limit",
        "bracket_type": None,
        "cumulative_filled_quantity": "1",
        "cumulative_average_price": "20000.25",
        "last_fill_quantity": "1",
        "last_fill_price": "20000.25",
        "timestamp_ms": 1_700_000_000_000,
        "sequence": 7,
    }
    values.update(overrides)
    return SimpleNamespace(**values)


def snapshot(**overrides):
    values = {
        "client_order_id": "client-1",
        "basket_id": "basket-1",
        "exchange_order_id": "exchange-1",
        "status": "OPEN",
        "notification_type": "STATUS",
        "quantity": "2",
        "filled_quantity": "1",
        "average_fill_price": "20000.25",
    }
    values.update(overrides)
    return SimpleNamespace(**values)


def ledger_snapshot(*, positions, account_id="ACCOUNT", orders=None):
    return SimpleNamespace(
        account_id=account_id,
        positions=positions,
        orders=orders or [],
    )


def ledger_position(**overrides):
    values = {
        "exchange": "CME",
        "symbol": "NQU6",
        "net_quantity": "1",
        "average_open_fill_price": "20000.25",
        "open_pnl": "10.50",
    }
    values.update(overrides)
    return SimpleNamespace(**values)


@pytest.fixture
def client():
    client = Mock()
    client.submit.return_value = SimpleNamespace(basket_id="basket-1")
    client.submit_bracket.return_value = SimpleNamespace(basket_id="parent-1")
    client.modify_protection.return_value = True
    client.cancel.return_value = True
    client.exit_position.return_value = True
    client.poll_event.return_value = None
    client.lookup.return_value = None
    return client


@pytest.fixture
def adapter(client):
    return RithmicExchangeAdapter(
        profile="test",
        account_id="ACCOUNT",
        instruments=INSTRUMENTS,
        client_factory=Mock(return_value=client),
    )


def test_runtime_start_is_explicit_and_idempotent(client):
    factory = Mock(return_value=client)
    adapter = RithmicExchangeAdapter(
        profile="test",
        account_id="ACCOUNT",
        instruments=INSTRUMENTS,
        client_factory=factory,
    )

    assert factory.call_count == 0
    adapter.start_order_event_stream()
    adapter.start_order_event_stream()

    factory.assert_called_once_with("test", "ACCOUNT")


@pytest.mark.parametrize("order_type", [None, "market", "stop_loss"])
def test_cancel_terminal_state_is_delivered_by_order_events(adapter, order_type):
    assert adapter.cancel_terminal_state_delivered_by_order_events(order_type) is True


def test_exit_position_uses_native_instrument_identity(adapter, client):
    adapter.start_order_event_stream()

    assert adapter.exit_position(PRODUCT_ID) is True

    client.exit_position.assert_called_once_with("CME", "NQU6")
    assert adapter.configured_product_ids == (PRODUCT_ID,)


def test_authoritative_position_exit_owns_account_identity_and_native_result(
    adapter,
    client,
):
    adapter.start_order_event_stream()

    assert (
        adapter.exit_authoritative_position(
            PRODUCT_ID,
            account_id=" ACCOUNT ",
        )
        is True
    )

    client.exit_position.assert_called_once_with("CME", "NQU6")


def test_authoritative_position_exit_rejects_account_mismatch_before_native_io(
    adapter,
    client,
):
    adapter.start_order_event_stream()

    with pytest.raises(ExchangeError, match="account_mismatch"):
        adapter.exit_authoritative_position(PRODUCT_ID, account_id="OTHER")

    client.exit_position.assert_not_called()


def test_authoritative_position_exit_rejects_false_native_result(adapter, client):
    adapter.start_order_event_stream()
    client.exit_position.return_value = False

    with pytest.raises(ExchangeError, match="returned_false"):
        adapter.exit_authoritative_position(PRODUCT_ID, account_id="ACCOUNT")


def test_exit_position_maps_ambiguous_runtime_failure(adapter, client):
    adapter.start_order_event_stream()
    client.exit_position.side_effect = RuntimeError(
        "Rithmic exit-position result is ambiguous"
    )

    with pytest.raises(NetworkError, match="rithmic_exit_position_failed"):
        adapter.exit_position(PRODUCT_ID)


def test_authoritative_position_exit_preserves_native_failure(adapter, client):
    adapter.start_order_event_stream()
    failure = NetworkError("native_exit_failed")
    adapter.exit_position = Mock(side_effect=failure)

    with pytest.raises(NetworkError) as raised:
        adapter.exit_authoritative_position(PRODUCT_ID, account_id="ACCOUNT")

    assert raised.value is failure


@pytest.mark.parametrize(
    ("net_quantity", "expected_side", "expected_quantity"),
    [
        ("2", PositionSide.LONG, Decimal("2")),
        ("-3", PositionSide.SHORT, Decimal("3")),
    ],
)
def test_ledger_positions_are_authoritative_signed_positions(
    adapter,
    net_quantity,
    expected_side,
    expected_quantity,
):
    positions = adapter.positions_from_ledger_snapshot(
        ledger_snapshot(positions=[ledger_position(net_quantity=net_quantity)])
    )

    assert len(positions) == 1
    assert positions[0].strategy_id == "LIVE"
    assert positions[0].product_id == PRODUCT_ID
    assert positions[0].side == expected_side
    assert positions[0].quantity == expected_quantity


@pytest.mark.parametrize("symbol", ["NQU6", "ESU6"])
def test_ledger_zero_position_is_omitted_before_instrument_mapping(adapter, symbol):
    positions = adapter.positions_from_ledger_snapshot(
        ledger_snapshot(positions=[ledger_position(symbol=symbol, net_quantity="0")])
    )

    assert positions == []


@pytest.mark.parametrize(
    ("snapshot_value", "error"),
    [
        (
            ledger_snapshot(positions=[], account_id="OTHER"),
            "rithmic_ledger_account_id_mismatch",
        ),
        (
            ledger_snapshot(positions=[ledger_position(symbol="ESU6")]),
            "rithmic_ledger_position_instrument_unmapped",
        ),
        (
            ledger_snapshot(positions=[ledger_position(net_quantity="not-a-number")]),
            "rithmic_ledger_position_value_invalid",
        ),
    ],
)
def test_ledger_position_conversion_fails_closed(adapter, snapshot_value, error):
    with pytest.raises(ExchangeError, match=error):
        adapter.positions_from_ledger_snapshot(snapshot_value)


def test_ledger_position_projection_delegates_once_with_owned_identity(
    adapter,
    monkeypatch,
):
    snapshot_value = ledger_snapshot(positions=[ledger_position()])
    expected = [object()]
    projection = Mock(return_value=expected)
    monkeypatch.setattr(
        rithmic_adapter_module,
        "project_rithmic_ledger_positions",
        projection,
    )

    assert adapter.positions_from_ledger_snapshot(snapshot_value) is expected
    projection.assert_called_once_with(
        snapshot_value,
        account_id="ACCOUNT",
        products_by_native_identity=adapter._products_by_native_identity,
    )


def test_stop_returns_and_ends_the_command_that_holds_the_client_lock(adapter, client):
    in_command, stopped = threading.Event(), threading.Event()

    def cancel(_basket_id):
        in_command.set()
        assert stopped.wait(5.0)
        raise RuntimeError("Rithmic order runtime stopped")

    client.cancel.side_effect = cancel
    client.stop.side_effect = stopped.set
    adapter.stop_order_session()
    client.stop.assert_not_called()
    adapter.start_order_event_stream()

    with ThreadPoolExecutor(max_workers=2) as executor:
        waiting = executor.submit(adapter.cancel_order, "basket-1", PRODUCT_ID)
        assert in_command.wait(1.0)
        executor.submit(adapter.stop_order_session).result(timeout=1.0)
        with pytest.raises(NetworkError, match="stopped"):
            waiting.result(timeout=1.0)


def test_resume_hands_both_numbers_on_and_does_not_hold_the_client_lock(
    adapter, client
):
    def resume(_generation, _sequence):
        assert not adapter._client_lock.locked()
        return False

    client.resume_submissions.side_effect = resume
    with pytest.raises(NetworkError, match="not_started"):
        adapter.resume_submissions(1, 3, 41)
    adapter.start_order_event_stream()
    assert adapter.resume_submissions(1, 3, 41) is False
    client.resume_submissions.assert_called_once_with(3, 41)

    client.resume_submissions.side_effect = RuntimeError("runtime is disconnected")
    with pytest.raises(NetworkError, match="rithmic_resume_submissions_failed"):
        adapter.resume_submissions(1, 3, 41)


def test_numbers_of_an_earlier_client_never_reopen_entries(adapter, client):
    client.resume_submissions.return_value = True
    adapter.start_order_event_stream()
    adapter.close()
    adapter.start_order_event_stream()

    assert adapter.resume_submissions(1, 1, 41) is False
    client.resume_submissions.assert_not_called()
    assert adapter.resume_submissions(2, 1, 41) is True
    client.resume_submissions.assert_called_once_with(1, 41)


def test_events_carry_their_native_sequence_and_the_client_they_came_from(
    adapter, client
):
    client.poll_event.side_effect = [event(sequence=9), event(sequence=1)]
    adapter.start_order_event_stream()
    first = adapter.poll_order_event()
    adapter.close()
    adapter.start_order_event_stream()
    second = adapter.poll_order_event()

    numbers = [
        (item.raw["native_runtime"], item.raw["native_sequence"])
        for item in (first, second)
    ]
    assert numbers == [(1, 9), (2, 1)]


def test_the_adapter_owns_one_pnl_session(adapter, client):
    ledger = SimpleNamespace(account_id="ACCOUNT")
    pnl = client.start_pnl.return_value
    pnl.stopped_reason = None
    pnl.is_connected = False
    assert adapter.wait_pnl_connected(5.0) is False
    adapter.start_order_event_stream()
    client.start_pnl.side_effect = RuntimeError("no thread")
    with pytest.raises(NetworkError, match="rithmic_pnl_start_failed: no thread"):
        adapter.start_pnl_session(ledger)
    assert adapter.pnl_client is None
    client.start_pnl.reset_mock(side_effect=True)
    adapter.start_pnl_session(ledger)
    adapter.start_pnl_session(ledger)

    client.start_pnl.assert_called_once_with(ledger)
    assert adapter.pnl_client is pnl
    assert adapter.wait_pnl_connected(0.0) is False
    with ThreadPoolExecutor(max_workers=1) as executor:
        waiting = executor.submit(adapter.wait_pnl_connected, 5.0)
        assert not waiting.done()
        pnl.is_connected = True
        assert waiting.result(timeout=1.0) is True
    pnl.is_connected = False
    pnl.stopped_reason = "refused"
    assert adapter.wait_pnl_connected(60.0) is False

    adapter.close()
    pnl.stop.assert_not_called()
    assert adapter.pnl_client is pnl
    adapter.stop_pnl_session()
    adapter.stop_pnl_session()
    pnl.stop.assert_called_once_with()
    assert adapter.pnl_client is None
    assert adapter.line_states()["PNL"] is None


def test_line_states_cover_a_refused_first_start_and_both_running_lines(client):
    refused = RuntimeError("refused")
    setattr(refused, "line_state", "refused")
    factory = Mock(side_effect=[refused, RuntimeError("lease"), refused, client])
    adapter = RithmicExchangeAdapter(
        profile="test",
        account_id="ACCOUNT",
        instruments=INSTRUMENTS,
        client_factory=factory,
    )
    assert adapter.line_states() == {"ORDER": None, "PNL": None}
    for expected in ("refused", None, "refused"):
        with pytest.raises(NetworkError, match="rithmic_order_start_failed"):
            adapter.start_order_event_stream()
        assert adapter.line_states() == {"ORDER": expected, "PNL": None}

    client.line_state = "quota"
    client.start_pnl.return_value.line_state = "session"
    adapter.start_order_event_stream()
    adapter.start_pnl_session(Mock())
    assert adapter.line_states() == {"ORDER": "quota", "PNL": "session"}
    adapter.close()
    assert adapter.line_states() == {"ORDER": None, "PNL": "session"}


def test_close_waits_for_active_order_client_call(adapter, client):
    call_started = threading.Event()
    release_call = threading.Event()
    close_finished = threading.Event()

    def blocking_submit(*_args):
        call_started.set()
        assert release_call.wait(1.0)
        return SimpleNamespace(basket_id="basket-1")

    client.submit.side_effect = blocking_submit
    adapter.start_order_event_stream()

    def close_adapter():
        adapter.close()
        close_finished.set()

    with ThreadPoolExecutor(max_workers=2) as executor:
        submit_future = executor.submit(adapter.place_order, order())
        assert call_started.wait(1.0)
        close_future = executor.submit(close_adapter)
        assert not close_finished.wait(0.05)
        release_call.set()
        assert submit_future.result(timeout=1.0) == "basket-1"
        close_future.result(timeout=1.0)

    assert close_finished.is_set()
    assert adapter._client is None


def test_close_releases_the_last_order_client_reference():
    clients = []

    class Client:
        pass

    def factory(profile: str, account_id: str | None) -> Any:
        client = Client()
        clients.append(weakref.ref(client))
        return client

    adapter = RithmicExchangeAdapter(
        profile="test",
        account_id="ACCOUNT",
        instruments=INSTRUMENTS,
        client_factory=factory,
    )
    adapter.start_order_event_stream()
    assert clients[0]() is not None

    adapter.close()

    assert clients[0]() is None


def test_limit_order_uses_native_contract_and_decimal_strings(adapter, client):
    adapter.start_order_event_stream()

    basket_id = adapter.place_order(order())

    assert basket_id == "basket-1"
    client.submit.assert_called_once_with(
        "client-1", "CME", "NQU6", "1", "buy", "limit", "20000.25"
    )


def bracket_orders(
    *, side="buy", entry_type="limit", quantity=Decimal("1")
) -> tuple[Order, Order, Order]:
    entry_client_id = "strategy-execution-long-123"
    entry = Order(
        id="entry-1",
        strategy_id="strategy-1",
        client_order_id=entry_client_id,
        product_id=PRODUCT_ID,
        exchange_id="RITHMIC",
        side=side,
        type=entry_type,
        quantity=quantity,
        price=Decimal("20000.25") if entry_type == "limit" else None,
        trigger_price=None,
        status="NEW",
        timestamp=1_700_000_000_000,
        intent_payload={},
    )
    setattr(entry, "min_notional_reference_price", Decimal("20000.25"))
    close_side = "sell" if side == "buy" else "buy"
    stop_price = Decimal("19998.25") if side == "buy" else Decimal("20002.25")
    target_price = Decimal("20003.25") if side == "buy" else Decimal("19997.25")
    stop = Order(
        id="stop-1",
        strategy_id="strategy-1",
        client_order_id="strategy-execution-sl-123",
        product_id=PRODUCT_ID,
        exchange_id="RITHMIC",
        side=close_side,
        type="stop_loss",
        quantity=quantity,
        price=None,
        trigger_price=stop_price,
        status="NEW",
        timestamp=1_700_000_000_000,
        intent_payload={"pending_entry_order_id": "entry-1"},
    )
    target = Order(
        id="target-1",
        strategy_id="strategy-1",
        client_order_id="strategy-execution-tp-123",
        product_id=PRODUCT_ID,
        exchange_id="RITHMIC",
        side=close_side,
        type="take_profit",
        quantity=quantity,
        price=None,
        trigger_price=target_price,
        status="NEW",
        timestamp=1_700_000_000_000,
        intent_payload={"pending_entry_order_id": "entry-1"},
    )
    return entry, stop, target


@pytest.mark.parametrize("side", ["buy", "sell"])
@pytest.mark.parametrize("entry_type", ["market", "limit"])
@pytest.mark.parametrize(
    ("leg_types", "stop_ticks", "target_ticks", "bracket_type"),
    [
        (("stop_loss",), 8, None, "stop_only_static"),
        (("take_profit",), None, 12, "target_only_static"),
        (
            ("stop_loss", "take_profit"),
            8,
            12,
            "target_and_stop_static",
        ),
    ],
)
def test_native_bracket_submits_one_atomic_single_contract_request(
    adapter,
    client,
    side,
    entry_type,
    leg_types,
    stop_ticks,
    target_ticks,
    bracket_type,
):
    adapter.start_order_event_stream()
    entry, stop, target = bracket_orders(side=side, entry_type=entry_type)
    legs = {"stop_loss": stop, "take_profit": target}
    orders = [entry, *(legs[leg_type] for leg_type in leg_types)]

    adapter.validate_order_group(orders)
    basket_id = adapter.place_order_group(orders)

    assert basket_id == "parent-1"
    client.submit.assert_not_called()
    client.submit_bracket.assert_called_once_with(
        entry.client_order_id,
        "CME",
        "NQU6",
        "1",
        side,
        entry_type,
        str(entry.price) if entry.price is not None else None,
        stop_ticks,
        target_ticks,
    )
    assert entry.intent_payload is not None
    native = entry.intent_payload["native_protection"]
    assert isinstance(native, dict)
    assert native["reference_price"] == "20000.25"
    assert native["bracket_type"] == bracket_type
    assert set(native["legs"]) == set(leg_types)
    for leg_type in leg_types:
        leg = legs[leg_type]
        assert leg.intent_payload is not None
        assert leg.intent_payload["placement_mode"] == "attach-at-entry"
        assert (
            leg.intent_payload["native_parent_client_order_id"] == entry.client_order_id
        )
    assert adapter._submitted_client_order_ids == {entry.client_order_id}
    assert adapter._native_bracket_parent_client_order_ids == {entry.client_order_id}
    assert adapter._native_brackets_by_parent == {
        "parent-1": {
            "entry": entry.client_order_id,
            **{leg_type: legs[leg_type].client_order_id for leg_type in leg_types},
        }
    }


def test_atomic_group_eligibility_delegates_to_native_bracket_owner(
    adapter,
    monkeypatch,
):
    entry, stop, target = bracket_orders()
    orders = [entry, stop, target]
    calls = []

    def reject(candidate_orders):
        calls.append(candidate_orders)
        return False

    monkeypatch.setattr(
        rithmic_adapter_module,
        "supports_native_bracket_group",
        reject,
        raising=False,
    )

    assert adapter.supports_atomic_order_group(orders) is False
    assert calls == [orders]


def test_group_validation_delegates_to_native_bracket_owner(
    adapter,
    monkeypatch,
):
    class Delegated(Exception):
        pass

    entry, stop, target = bracket_orders()
    orders = [entry, stop, target]

    def delegated(*args, **kwargs):
        assert args == (orders,)
        assert kwargs["persist"] is True
        assert kwargs["validate_order"].__self__ is adapter
        assert kwargs["get_instrument_spec"].__self__ is adapter
        assert adapter._client_lock.locked() is False
        raise Delegated

    monkeypatch.setattr(
        rithmic_adapter_module,
        "build_native_bracket_plan",
        delegated,
        raising=False,
    )

    with pytest.raises(Delegated):
        adapter.validate_order_group(orders)


@pytest.mark.parametrize(
    ("mutate", "message"),
    [
        (
            lambda entry, stop, target: setattr(entry, "quantity", Decimal("2")),
            "single_contract",
        ),
        (
            lambda entry, stop, target: setattr(stop, "quantity", Decimal("2")),
            "single_contract",
        ),
        (
            lambda entry, stop, target: setattr(
                stop, "trigger_price", Decimal("19998.30")
            ),
            "distance_off_tick",
        ),
        (
            lambda entry, stop, target: setattr(
                stop, "trigger_price", Decimal("20001")
            ),
            "wrong_side",
        ),
        (
            lambda entry, stop, target: setattr(target, "side", "buy"),
            "close_side_mismatch",
        ),
        (
            lambda entry, stop, target: setattr(
                target, "product_id", "RITHMIC:ES-202609"
            ),
            "product_mismatch",
        ),
        (
            lambda entry, stop, target: setattr(
                stop, "client_order_id", "strategy-execution-wrong-123"
            ),
            "client_order_id_mismatch",
        ),
        (
            lambda entry, stop, target: setattr(stop, "type", "trailing_stop"),
            "leg_unsupported",
        ),
    ],
)
def test_native_bracket_validation_fails_before_remote_submission(
    adapter, client, mutate, message
):
    adapter.start_order_event_stream()
    entry, stop, target = bracket_orders()
    mutate(entry, stop, target)

    with pytest.raises(ExchangeError, match=message):
        adapter.place_order_group([entry, stop, target])

    client.submit.assert_not_called()
    client.submit_bracket.assert_not_called()
    assert adapter._submitted_client_order_ids == set()
    assert adapter._native_bracket_parent_client_order_ids == set()
    assert adapter._native_brackets_by_parent == {}


def test_native_market_bracket_requires_a_reference_price(adapter, client):
    adapter.start_order_event_stream()
    entry, stop, target = bracket_orders(entry_type="market")
    entry.min_notional_reference_price = None

    with pytest.raises(ExchangeError, match="reference_price_required"):
        adapter.place_order_group([entry, stop, target])

    client.submit_bracket.assert_not_called()


def test_native_bracket_child_event_maps_to_local_leg_identity(adapter, client):
    adapter.start_order_event_stream()
    entry, stop, target = bracket_orders()
    adapter.place_order_group([entry, stop, target])
    client.poll_event.return_value = event(
        client_order_id=entry.client_order_id,
        basket_id="child-stop-1",
        original_basket_id="parent-1",
        price_type="stop_market",
    )

    mapped = adapter.poll_order_event()

    assert mapped.client_order_id == stop.client_order_id
    assert mapped.raw["native_parent_client_order_id"] == entry.client_order_id


def test_live_order_warning_uses_only_typed_diagnostic_or_fixed_text(adapter, client, caplog):
    sentinels = "ACCOUNT_ID_SECRET_123 BASKET_ID_SECRET_123 USER_SECRET_123 CREDENTIAL_SECRET_123"
    client.poll_event.side_effect = RuntimeError(sentinels)
    adapter.start_order_event_stream()
    with caplog.at_level(logging.WARNING, logger="RithmicAdapter"):
        with pytest.raises(ExchangeError):
            adapter.poll_order_event()
    warnings = [record for record in caplog.records if record.levelno >= logging.WARNING]
    assert warnings
    assert all(value not in record.getMessage() for record in warnings for value in sentinels.split())


def test_live_order_warning_logs_the_binding_diagnostic_attribute(adapter, client, caplog):
    diagnostic = (
        "rithmic_numeric_validation template=352 context=live notify_type=1(STATUS) "
        "field=price present=true raw_bits=0xbff0000000000000 value=-1 "
        "failure=negative identity=basket#masked:length=1 order#absent"
    )
    error = RuntimeError("untrusted account, basket, user and credential sentinels")
    setattr(error, "diagnostic", diagnostic)
    client.poll_event.side_effect = error
    adapter.start_order_event_stream()
    with caplog.at_level(logging.WARNING):
        with pytest.raises(ExchangeError):
            adapter.poll_order_event()
    records = [record for record in caplog.records if record.levelno >= logging.WARNING]
    assert any(diagnostic in record.getMessage() for record in records)
    assert all("untrusted" not in record.getMessage() for record in records)


def test_event_resolution_and_restore_merge_share_the_existing_client_lock(
    adapter,
    client,
    monkeypatch,
):
    adapter.start_order_event_stream()
    entry, stop, target = bracket_orders()
    adapter.place_order_group([entry, stop, target])
    client.poll_event.return_value = event(
        client_order_id=entry.client_order_id,
        basket_id="child-stop-1",
        original_basket_id="parent-1",
        price_type="stop_market",
    )
    resolver_entered = threading.Event()
    release_resolver = threading.Event()
    restore_built = threading.Event()
    merge_started = threading.Event()
    original_resolve = (
        rithmic_adapter_module.resolve_native_bracket_event_client_order_id
    )
    original_build = rithmic_adapter_module.build_restored_native_bracket_groups
    original_merge = rithmic_adapter_module.merge_native_bracket_groups

    def resolve(**kwargs):
        assert adapter._client_lock.locked() is True
        resolver_entered.set()
        assert release_resolver.wait(timeout=1)
        return original_resolve(**kwargs)

    def build_restored(orders):
        restored = original_build(orders)
        restore_built.set()
        return restored

    def merge_restored(*args):
        assert adapter._client_lock.locked() is True
        merge_started.set()
        return original_merge(*args)

    monkeypatch.setattr(
        rithmic_adapter_module,
        "resolve_native_bracket_event_client_order_id",
        resolve,
    )
    monkeypatch.setattr(
        rithmic_adapter_module,
        "build_restored_native_bracket_groups",
        build_restored,
    )
    monkeypatch.setattr(
        rithmic_adapter_module,
        "merge_native_bracket_groups",
        merge_restored,
    )

    with ThreadPoolExecutor(max_workers=2) as executor:
        event_future = executor.submit(adapter.poll_order_event)
        assert resolver_entered.wait(timeout=1)
        assert stop.intent_payload is not None
        stop.intent_payload["native_parent_basket_id"] = "parent-1"
        restore_future = executor.submit(adapter.restore_order_groups, [stop])
        assert restore_built.wait(timeout=1)
        assert merge_started.is_set() is False
        release_resolver.set()
        assert event_future.result(timeout=1).client_order_id == stop.client_order_id
        restore_future.result(timeout=1)


@pytest.mark.parametrize(
    ("basket_id", "remote_client_order_id", "expected_client_order_id"),
    [
        ("parent-1", "strategy-execution-long-123", "strategy-execution-long-123"),
        ("parent-1", None, "strategy-execution-long-123"),
        ("child-without-parent-1", "strategy-execution-long-123", None),
    ],
)
def test_native_bracket_event_without_parent_uses_only_exact_parent_basket(
    adapter,
    client,
    basket_id,
    remote_client_order_id,
    expected_client_order_id,
):
    adapter.start_order_event_stream()
    entry, stop, target = bracket_orders()
    adapter.place_order_group([entry, stop, target])
    client.poll_event.return_value = event(
        client_order_id=remote_client_order_id,
        basket_id=basket_id,
        original_basket_id=None,
    )

    mapped = adapter.poll_order_event()

    assert mapped.client_order_id == expected_client_order_id


def test_native_bracket_parent_basket_rejects_conflicting_client_identity(
    adapter,
    client,
):
    adapter.start_order_event_stream()
    entry, stop, target = bracket_orders()
    adapter.place_order_group([entry, stop, target])
    client.poll_event.return_value = event(
        client_order_id=stop.client_order_id,
        basket_id="parent-1",
        original_basket_id=None,
    )

    with pytest.raises(ExchangeError, match="parent_client_id_mismatch"):
        adapter.poll_order_event()


def test_ambiguous_bracket_submit_keeps_parent_tag_from_claiming_child(
    adapter,
    client,
):
    adapter.start_order_event_stream()
    entry, stop, target = bracket_orders()
    failure = RuntimeError("order result is ambiguous")
    client.submit_bracket.side_effect = failure

    with pytest.raises(NetworkError, match="ambiguous") as captured:
        adapter.place_order_group([entry, stop, target])

    assert captured.value.__cause__ is failure
    assert adapter._submitted_client_order_ids == {entry.client_order_id}
    assert adapter._native_bracket_parent_client_order_ids == {entry.client_order_id}
    assert adapter._native_brackets_by_parent == {}
    client.submit_bracket.side_effect = None
    client.poll_event.return_value = event(
        client_order_id=entry.client_order_id,
        basket_id="child-stop-1",
        original_basket_id=None,
        price_type="stop_market",
    )

    assert adapter.poll_order_event().client_order_id is None


def test_explicit_bracket_rejection_allows_safe_same_id_retry(adapter, client):
    adapter.start_order_event_stream()
    entry, stop, target = bracket_orders()
    failure = RuntimeError("request rejected")
    client.submit_bracket.side_effect = [
        failure,
        SimpleNamespace(basket_id="parent-1"),
    ]

    with pytest.raises(ExchangeError, match="request rejected") as captured:
        adapter.place_order_group([entry, stop, target])

    assert captured.value.__cause__ is failure
    assert adapter._submitted_client_order_ids == set()
    assert adapter._native_bracket_parent_client_order_ids == set()
    assert adapter._native_brackets_by_parent == {}
    assert adapter.place_order_group([entry, stop, target]) == "parent-1"


def test_duplicate_bracket_parent_fails_before_transport_without_state_drift(
    adapter,
    client,
):
    adapter.start_order_event_stream()
    entry, stop, target = bracket_orders()
    adapter._submitted_client_order_ids.add(entry.client_order_id)

    with pytest.raises(ExchangeError, match="duplicate_rithmic_client_order_id"):
        adapter.place_order_group([entry, stop, target])

    client.submit_bracket.assert_not_called()
    assert adapter._submitted_client_order_ids == {entry.client_order_id}
    assert adapter._native_bracket_parent_client_order_ids == set()
    assert adapter._native_brackets_by_parent == {}


def test_submit_ack_and_restore_merge_share_client_lock_without_lost_update(
    adapter,
    client,
    monkeypatch,
):
    adapter.start_order_event_stream()
    entry, stop, target = bracket_orders()
    submit_entered = threading.Event()
    release_submit = threading.Event()
    restore_built = threading.Event()
    merge_started = threading.Event()
    original_build = rithmic_adapter_module.build_restored_native_bracket_groups
    original_merge = rithmic_adapter_module.merge_native_bracket_groups

    def submit_bracket(*args):
        assert adapter._client_lock.locked() is True
        submit_entered.set()
        assert release_submit.wait(timeout=1)
        return SimpleNamespace(basket_id="parent-1")

    def build_restored(orders):
        restored = original_build(orders)
        restore_built.set()
        return restored

    def merge_restored(*args):
        assert adapter._client_lock.locked() is True
        merge_started.set()
        return original_merge(*args)

    client.submit_bracket.side_effect = submit_bracket
    monkeypatch.setattr(
        rithmic_adapter_module,
        "build_restored_native_bracket_groups",
        build_restored,
    )
    monkeypatch.setattr(
        rithmic_adapter_module,
        "merge_native_bracket_groups",
        merge_restored,
    )

    with ThreadPoolExecutor(max_workers=2) as executor:
        submit_future = executor.submit(
            adapter.place_order_group, [entry, stop, target]
        )
        assert submit_entered.wait(timeout=1)
        assert stop.intent_payload is not None
        stop.intent_payload["native_parent_basket_id"] = "parent-1"
        restore_future = executor.submit(adapter.restore_order_groups, [stop])
        assert restore_built.wait(timeout=1)
        assert merge_started.is_set() is False
        release_submit.set()
        assert submit_future.result(timeout=1) == "parent-1"
        restore_future.result(timeout=1)

    assert adapter._native_brackets_by_parent == {
        "parent-1": {
            "entry": entry.client_order_id,
            "stop_loss": stop.client_order_id,
            "take_profit": target.client_order_id,
        }
    }


def test_unknown_bracket_parent_cannot_claim_local_child_identity(adapter, client):
    adapter.start_order_event_stream()
    client.poll_event.return_value = event(
        client_order_id="strategy-execution-long-123",
        basket_id="child-stop-1",
        original_basket_id="unknown-parent",
        price_type="stop_market",
    )

    mapped = adapter.poll_order_event()

    assert mapped.client_order_id is None


def test_native_bracket_child_identity_restores_from_persisted_parent(client):
    original = RithmicExchangeAdapter(
        profile="test",
        account_id="ACCOUNT",
        instruments=INSTRUMENTS,
        client_factory=Mock(return_value=client),
    )
    entry, stop, target = bracket_orders()
    original.validate_order_group([entry, stop, target])
    entry.exchange_order_id = "parent-1"
    restored = RithmicExchangeAdapter(
        profile="test",
        account_id="ACCOUNT",
        instruments=INSTRUMENTS,
        client_factory=Mock(return_value=client),
    )
    restored.restore_order_groups([entry, stop, target])
    restored.start_order_event_stream()
    client.poll_event.return_value = event(
        client_order_id=entry.client_order_id,
        basket_id="child-target-1",
        original_basket_id="parent-1",
        price_type="limit",
    )

    mapped = restored.poll_order_event()

    assert mapped is not None
    assert mapped.client_order_id == target.client_order_id


def test_native_bracket_child_identity_restores_without_terminal_parent(client):
    original = RithmicExchangeAdapter(
        profile="test",
        account_id="ACCOUNT",
        instruments=INSTRUMENTS,
        client_factory=Mock(return_value=client),
    )
    entry, stop, target = bracket_orders()
    original.validate_order_group([entry, stop, target])
    for leg in (stop, target):
        assert leg.intent_payload is not None
        leg.intent_payload["native_parent_basket_id"] = "parent-1"
    restored = RithmicExchangeAdapter(
        profile="test",
        account_id="ACCOUNT",
        instruments=INSTRUMENTS,
        client_factory=Mock(return_value=client),
    )

    restored.restore_order_groups([stop, target])
    restored.start_order_event_stream()
    client.poll_event.return_value = event(
        client_order_id=entry.client_order_id,
        basket_id="child-stop-1",
        original_basket_id="parent-1",
        price_type="stop_market",
    )

    mapped = restored.poll_order_event()

    assert mapped is not None
    assert mapped.client_order_id == stop.client_order_id


def test_restored_bracket_parent_tag_cannot_claim_unknown_child(client):
    original = RithmicExchangeAdapter(
        profile="test",
        account_id="ACCOUNT",
        instruments=INSTRUMENTS,
        client_factory=Mock(return_value=client),
    )
    entry, stop, target = bracket_orders()
    original.validate_order_group([entry, stop, target])
    entry.exchange_order_id = "parent-1"
    restored = RithmicExchangeAdapter(
        profile="test",
        account_id="ACCOUNT",
        instruments=INSTRUMENTS,
        client_factory=Mock(return_value=client),
    )
    restored.restore_order_groups([entry, stop, target])
    restored.start_order_event_stream()
    client.poll_event.return_value = event(
        client_order_id=entry.client_order_id,
        basket_id="unknown-child-1",
        original_basket_id=None,
        price_type="stop_market",
    )

    mapped = restored.poll_order_event()

    assert mapped is not None
    assert mapped.client_order_id is None


def test_native_bracket_restore_merges_parent_with_partial_active_children(client):
    entry, stop, target = bracket_orders()
    adapter = RithmicExchangeAdapter(
        profile="test",
        account_id="ACCOUNT",
        instruments=INSTRUMENTS,
        client_factory=Mock(return_value=client),
    )
    adapter.validate_order_group([entry, stop, target])
    entry.exchange_order_id = "parent-1"
    assert stop.intent_payload is not None
    stop.intent_payload["native_parent_basket_id"] = "parent-1"

    adapter.restore_order_groups([entry, stop])

    assert adapter._native_brackets_by_parent["parent-1"] == {
        "entry": entry.client_order_id,
        "stop_loss": stop.client_order_id,
        "take_profit": target.client_order_id,
    }


def test_native_bracket_restore_preserves_existing_legs_on_partial_replay(
    adapter,
    client,
):
    adapter.start_order_event_stream()
    entry, stop, target = bracket_orders()
    adapter.place_order_group([entry, stop, target])
    assert stop.intent_payload is not None
    stop.intent_payload["native_parent_basket_id"] = "parent-1"

    adapter.restore_order_groups([stop])

    assert adapter._native_brackets_by_parent["parent-1"] == {
        "entry": entry.client_order_id,
        "stop_loss": stop.client_order_id,
        "take_profit": target.client_order_id,
    }


def test_native_bracket_restore_conflict_is_atomic(adapter, client):
    adapter.start_order_event_stream()
    entry, stop, target = bracket_orders()
    adapter.place_order_group([entry, stop, target])
    before_groups = {
        parent_basket_id: dict(group)
        for parent_basket_id, group in adapter._native_brackets_by_parent.items()
    }
    before_parent_ids = set(adapter._native_bracket_parent_client_order_ids)
    assert stop.intent_payload is not None
    stop.intent_payload["native_parent_basket_id"] = "parent-1"
    stop.intent_payload["native_parent_client_order_id"] = "other-parent-client"

    with pytest.raises(ExchangeError, match="restore_metadata_conflict"):
        adapter.restore_order_groups([stop])

    assert adapter._native_brackets_by_parent == before_groups
    assert adapter._native_bracket_parent_client_order_ids == before_parent_ids


def test_modify_native_protection_uses_known_child_basket(adapter, client):
    adapter.start_order_event_stream()
    entry, stop, target = bracket_orders()
    adapter.validate_order_group([entry, stop, target])
    stop.exchange_order_id = "child-stop-1"
    assert stop.intent_payload is not None
    stop.intent_payload["actual_entry_fill_price"] = "20000.75"

    assert adapter.modify_protection(stop, trigger_price=Decimal("19999.00"))

    client.modify_protection.assert_called_once_with(
        "child-stop-1",
        "CME",
        "NQU6",
        "1",
        "stop_loss",
        "19999.00",
    )


def test_modify_projection_precedes_the_existing_transport_lock(
    adapter,
    client,
    monkeypatch,
):
    adapter.start_order_event_stream()
    entry, stop, target = bracket_orders()
    adapter.validate_order_group([entry, stop, target])
    stop.exchange_order_id = "child-stop-1"
    assert stop.intent_payload is not None
    stop.intent_payload["actual_entry_fill_price"] = "20000.75"
    original_build = rithmic_adapter_module.build_native_protection_request

    def build_request(*args, **kwargs):
        assert adapter._client_lock.locked() is False
        return original_build(*args, **kwargs)

    def modify_protection(*args):
        assert adapter._client_lock.locked() is True
        return True

    monkeypatch.setattr(
        rithmic_adapter_module,
        "build_native_protection_request",
        build_request,
    )
    client.modify_protection.side_effect = modify_protection

    assert adapter.modify_protection(stop, trigger_price=Decimal("19999.00"))


@pytest.mark.parametrize(
    ("mutate", "message"),
    [
        (lambda stop: setattr(stop, "exchange_order_id", None), "basket_id_required"),
        (
            lambda stop: setattr(stop, "trigger_price", Decimal("19998.30")),
            "price_off_tick",
        ),
        (
            lambda stop: setattr(stop, "intent_payload", {}),
            "identity_required",
        ),
    ],
)
def test_modify_native_protection_validation_fails_before_remote_call(
    adapter, client, mutate, message
):
    adapter.start_order_event_stream()
    entry, stop, target = bracket_orders()
    adapter.validate_order_group([entry, stop, target])
    stop.exchange_order_id = "child-stop-1"
    mutate(stop)
    requested = getattr(stop, "trigger_price", Decimal("19999.00"))

    with pytest.raises(ExchangeError, match=message):
        adapter.modify_protection(stop, trigger_price=requested)

    client.modify_protection.assert_not_called()


def test_ambiguous_modify_failure_maps_to_network_error(adapter, client):
    adapter.start_order_event_stream()
    entry, stop, target = bracket_orders()
    adapter.validate_order_group([entry, stop, target])
    stop.exchange_order_id = "child-stop-1"
    client.modify_protection.side_effect = RuntimeError(
        "Rithmic modify-order result is ambiguous: disconnected"
    )

    with pytest.raises(NetworkError, match="ambiguous"):
        adapter.modify_protection(stop, trigger_price=Decimal("19999.00"))


def test_reduce_only_order_fails_before_submit(adapter, client):
    adapter.start_order_event_stream()

    with pytest.raises(ExchangeError, match="rithmic_reduce_only_unsupported"):
        adapter.place_order(
            order(intent_payload={"reduce_only": True, "source": "kill_switch"})
        )

    client.submit.assert_not_called()
    assert adapter._submitted_client_order_ids == set()


@pytest.mark.parametrize(
    ("candidate", "message"),
    [
        (order(quantity=Decimal("1.5")), "futures_quantity_off_step"),
        (order(price=Decimal("20000.10")), "price_off_tick"),
        (order(type="stop_loss"), "rithmic_order_type_unsupported"),
        (order(client_order_id=None), "rithmic_client_order_id_required"),
    ],
)
def test_order_validation_matrix_fails_before_submit(
    adapter, client, candidate, message
):
    adapter.start_order_event_stream()

    with pytest.raises(ExchangeError, match=message):
        adapter.place_order(candidate)

    client.submit.assert_not_called()


def test_ambiguous_runtime_failure_maps_to_network_error(adapter, client):
    adapter.start_order_event_stream()
    client.submit.side_effect = RuntimeError("order result is ambiguous")

    with pytest.raises(NetworkError, match="ambiguous"):
        adapter.place_order(order())

    with pytest.raises(ExchangeError, match="duplicate_rithmic_client_order_id"):
        adapter.place_order(order())
    assert client.submit.call_count == 1


def test_explicit_submit_rejection_allows_safe_same_id_retry(adapter, client):
    adapter.start_order_event_stream()
    client.submit.side_effect = [
        RuntimeError("request rejected"),
        SimpleNamespace(basket_id="basket-1"),
    ]

    with pytest.raises(ExchangeError, match="request rejected"):
        adapter.place_order(order())

    assert adapter.place_order(order()) == "basket-1"
    assert client.submit.call_count == 2


def test_cancel_returns_only_after_runtime_confirms_terminal(adapter, client):
    adapter.start_order_event_stream()

    assert adapter.cancel_order("basket-1", PRODUCT_ID) is True

    client.cancel.assert_called_once_with("basket-1")


@pytest.mark.parametrize(
    ("remote_status", "filled", "expected"),
    [
        ("OPEN", "0", "open"),
        ("OPEN", "1", "partially_filled"),
        ("COMPLETE", "2", "filled"),
        ("CANCELLED", "0", "cancelled"),
        ("REJECTED", "0", "rejected"),
    ],
)
def test_lookup_normalizes_remote_state_matrix(
    adapter,
    client,
    remote_status,
    filled,
    expected,
):
    adapter.start_order_event_stream()
    client.lookup.return_value = snapshot(
        status=remote_status,
        filled_quantity=filled,
    )

    result = adapter.get_order_by_client_id("client-1", PRODUCT_ID)

    assert result.status == expected
    assert result.exchange_order_id == "basket-1"
    client.lookup.assert_called_once_with("client-1", "CME", "NQU6")


def test_lookup_delegates_remote_snapshot_projection_once(adapter, client, monkeypatch):
    adapter.start_order_event_stream()
    remote = snapshot()
    trace = []

    def lookup(*_args):
        assert adapter._client_lock.locked() is True
        trace.append("lookup")
        return remote

    client.lookup.side_effect = lookup
    expected = object()

    def project(*args, **kwargs):
        assert adapter._client_lock.locked() is False
        trace.append("project")
        assert args == (remote,)
        assert kwargs == {"account_id": "ACCOUNT"}
        return expected

    monkeypatch.setattr(
        rithmic_adapter_module,
        "project_rithmic_order_snapshot",
        project,
    )

    assert adapter.get_order_by_client_id("client-1", PRODUCT_ID) is expected
    assert trace == ["lookup", "project"]


def test_cancel_by_client_id_uses_lookup_basket_identity(adapter, client):
    adapter.start_order_event_stream()
    client.lookup.return_value = snapshot()

    assert adapter.cancel_order_by_client_id("client-1", PRODUCT_ID) is True

    client.cancel.assert_called_once_with("basket-1")


def test_cancel_by_client_id_does_not_cancel_when_lookup_is_missing(adapter, client):
    adapter.start_order_event_stream()
    client.lookup.return_value = None

    assert adapter.cancel_order_by_client_id("client-1", PRODUCT_ID) is False

    client.cancel.assert_not_called()


def test_cancel_by_client_id_checks_terminal_state_before_basket_identity(
    adapter,
    client,
    monkeypatch,
):
    adapter.start_order_event_stream()
    monkeypatch.setattr(
        adapter,
        "get_order_by_client_id",
        Mock(
            return_value=ExchangeOrderSnapshot(
                client_order_id="client-1",
                exchange_order_id=None,
                status="filled",
            )
        ),
    )

    assert adapter.cancel_order_by_client_id("client-1", PRODUCT_ID) is False

    client.cancel.assert_not_called()


@pytest.mark.parametrize("exchange_order_id", [None, "", "   "])
def test_cancel_by_client_id_rejects_active_snapshot_without_basket_identity(
    adapter,
    client,
    monkeypatch,
    exchange_order_id,
):
    adapter.start_order_event_stream()
    monkeypatch.setattr(
        adapter,
        "get_order_by_client_id",
        Mock(
            return_value=ExchangeOrderSnapshot(
                client_order_id="client-1",
                exchange_order_id=exchange_order_id,
                status="open",
            )
        ),
    )

    with pytest.raises(
        ExchangeError,
        match="rithmic_order_cancel_basket_id_required",
    ):
        adapter.cancel_order_by_client_id("client-1", PRODUCT_ID)

    client.cancel.assert_not_called()


def test_cancel_by_client_id_does_not_cancel_terminal_snapshot(adapter, client):
    adapter.start_order_event_stream()
    client.lookup.return_value = snapshot(status="COMPLETE", filled_quantity="2")

    assert adapter.cancel_order_by_client_id("client-1", PRODUCT_ID) is False

    client.cancel.assert_not_called()


def test_lookup_rejects_inconsistent_terminal_snapshot(adapter, client):
    adapter.start_order_event_stream()
    client.lookup.return_value = snapshot(status="COMPLETE", filled_quantity="1")

    with pytest.raises(
        ExchangeError, match="unsupported_rithmic_order_snapshot_status"
    ):
        adapter.get_order_by_client_id("client-1", PRODUCT_ID)


def test_lookup_uses_cancel_notification_to_disambiguate_complete_status(
    adapter,
    client,
):
    adapter.start_order_event_stream()
    client.lookup.return_value = snapshot(
        status="COMPLETE",
        notification_type="CANCEL",
        filled_quantity="0",
    )

    result = adapter.get_order_by_client_id("client-1", PRODUCT_ID)

    assert result.status == "cancelled"


def test_lookup_rejects_cancel_notification_after_a_full_fill(adapter, client):
    adapter.start_order_event_stream()
    client.lookup.return_value = snapshot(
        status="COMPLETE",
        notification_type="CANCEL",
        filled_quantity="2",
    )

    with pytest.raises(
        ExchangeError, match="invalid_rithmic_cancel_snapshot_quantities"
    ):
        adapter.get_order_by_client_id("client-1", PRODUCT_ID)


def test_lookup_uses_reject_notification_to_disambiguate_complete_status(
    adapter,
    client,
):
    adapter.start_order_event_stream()
    client.lookup.return_value = snapshot(
        status="COMPLETE",
        notification_type="REJECT",
        filled_quantity="0",
    )

    result = adapter.get_order_by_client_id("client-1", PRODUCT_ID)

    assert result.status == "rejected"


def test_lookup_rejects_reject_notification_after_a_full_fill(adapter, client):
    adapter.start_order_event_stream()
    client.lookup.return_value = snapshot(
        status="COMPLETE",
        notification_type="REJECT",
        filled_quantity="2",
    )

    with pytest.raises(
        ExchangeError, match="invalid_rithmic_reject_snapshot_quantities"
    ):
        adapter.get_order_by_client_id("client-1", PRODUCT_ID)


def test_order_event_maps_native_identity_and_decimal_fields(adapter, client):
    adapter.start_order_event_stream()
    client.poll_event.return_value = event(
        original_basket_id="parent-1",
        linked_basket_ids="stop-1,target-1",
        trigger_price="19998.25",
        price_type="stop_market",
        bracket_type="target_and_stop_static",
    )

    mapped = adapter.poll_order_event()

    assert mapped.product_id == PRODUCT_ID
    assert mapped.exchange_order_id == "basket-1"
    assert mapped.cumulative_filled_quantity == Decimal("1")
    assert mapped.last_fill_price == Decimal("20000.25")
    assert mapped.raw["original_basket_id"] == "parent-1"
    assert mapped.raw["linked_basket_ids"] == "stop-1,target-1"
    assert mapped.raw["trigger_price"] == "19998.25"
    assert mapped.raw["price_type"] == "stop_market"
    assert mapped.raw["bracket_type"] == "target_and_stop_static"


def test_poll_delegates_resolved_order_event_projection_once(
    adapter,
    client,
    monkeypatch,
):
    adapter.start_order_event_stream()
    remote = event()
    client.poll_event.return_value = remote
    expected = ExchangeOrderEvent("open", PRODUCT_ID, raw={"kept": 1})
    projection = Mock(return_value=expected)
    monkeypatch.setattr(
        rithmic_adapter_module,
        "project_rithmic_order_event",
        projection,
    )

    assert adapter.poll_order_event() == replace(
        expected, raw={"kept": 1, "native_runtime": 1, "native_sequence": 7}
    )
    projection.assert_called_once_with(
        remote,
        product_id=PRODUCT_ID,
        client_order_id="client-1",
        native_identity=("CME", "NQU6"),
    )


def test_event_identity_and_bracket_resolution_precede_unlocked_projection(
    adapter,
    client,
    monkeypatch,
):
    adapter.start_order_event_stream()
    remote = event()
    trace = []

    def poll_event():
        assert adapter._client_lock.locked() is True
        trace.append("poll")
        return remote

    client.poll_event.side_effect = poll_event
    mapping_before = dict(adapter._products_by_native_identity)
    original_identity_resolver = (
        rithmic_adapter_module.resolve_rithmic_order_event_identity
    )

    def identify(*args, **kwargs):
        assert adapter._client_lock.locked() is False
        trace.append("identity")
        return original_identity_resolver(*args, **kwargs)

    def resolve(**_kwargs):
        assert adapter._client_lock.locked() is True
        trace.append("resolve")
        return "resolved-child-client-1"

    expected = ExchangeOrderEvent("open", PRODUCT_ID, raw={"kept": 1})

    def project(*args, **kwargs):
        assert adapter._client_lock.locked() is False
        trace.append("project")
        assert args == (remote,)
        assert kwargs == {
            "product_id": PRODUCT_ID,
            "client_order_id": "resolved-child-client-1",
            "native_identity": ("CME", "NQU6"),
        }
        return expected

    monkeypatch.setattr(
        rithmic_adapter_module,
        "resolve_rithmic_order_event_identity",
        identify,
    )
    monkeypatch.setattr(
        rithmic_adapter_module,
        "resolve_native_bracket_event_client_order_id",
        resolve,
    )
    monkeypatch.setattr(
        rithmic_adapter_module,
        "project_rithmic_order_event",
        project,
    )

    assert adapter.poll_order_event() == replace(
        expected, raw={"kept": 1, "native_runtime": 1, "native_sequence": 7}
    )
    assert trace == ["poll", "identity", "resolve", "project"]
    assert adapter._products_by_native_identity == mapping_before


def test_unmapped_event_stops_before_bracket_resolution_or_projection(
    adapter,
    client,
    monkeypatch,
):
    adapter.start_order_event_stream()
    client.poll_event.return_value = event(account_id="ACCOUNT-B", symbol="ESU6")
    mapping_before = dict(adapter._products_by_native_identity)
    resolver = Mock()
    projection = Mock()
    monkeypatch.setattr(
        rithmic_adapter_module,
        "resolve_native_bracket_event_client_order_id",
        resolver,
    )
    monkeypatch.setattr(
        rithmic_adapter_module,
        "project_rithmic_order_event",
        projection,
    )

    with pytest.raises(RithmicUnmappedOrderEvent) as caught:
        adapter.poll_order_event()

    assert caught.value.account_id == "ACCOUNT"
    resolver.assert_not_called()
    projection.assert_not_called()
    assert adapter._products_by_native_identity == mapping_before


def test_bracket_identity_conflict_stops_before_decimal_projection(
    adapter,
    client,
    monkeypatch,
):
    adapter.start_order_event_stream()
    client.poll_event.return_value = event(cumulative_filled_quantity="not-decimal")
    mapping_before = dict(adapter._products_by_native_identity)
    projection = Mock()

    def conflict(**_kwargs):
        assert adapter._client_lock.locked() is True
        raise ExchangeError("native_bracket_event_identity_conflict")

    monkeypatch.setattr(
        rithmic_adapter_module,
        "resolve_native_bracket_event_client_order_id",
        conflict,
    )
    monkeypatch.setattr(
        rithmic_adapter_module,
        "project_rithmic_order_event",
        projection,
    )

    with pytest.raises(ExchangeError, match="native_bracket_event_identity_conflict"):
        adapter.poll_order_event()

    projection.assert_not_called()
    assert adapter._client_lock.locked() is False
    assert adapter._products_by_native_identity == mapping_before


def test_event_decimal_failure_occurs_after_lock_release_without_mapping_mutation(
    adapter,
    client,
):
    adapter.start_order_event_stream()
    client.poll_event.return_value = event(cumulative_filled_quantity="not-decimal")
    mapping_before = dict(adapter._products_by_native_identity)

    with pytest.raises(InvalidOperation):
        adapter.poll_order_event()

    assert adapter._client_lock.locked() is False
    assert adapter._products_by_native_identity == mapping_before


def test_reconciliation_does_not_reclassify_malformed_snapshot_decimal(
    adapter,
    client,
):
    adapter.start_order_event_stream()
    client.lookup.return_value = snapshot(quantity="not-decimal")
    recoverable_order = SimpleNamespace(
        id="order-1",
        client_order_id="client-1",
        product_id=PRODUCT_ID,
        type="limit",
        status="submitted",
        intent_payload={},
    )
    repo = Mock()
    repo.list_client_orders_by_statuses.return_value = [recoverable_order]
    reconciler = OrderReconciler(
        adapter=adapter,
        order_manager=SimpleNamespace(repo=repo),
        clock=Mock(),
        db_session_factory=None,
        process_exchange_order_event=Mock(),
        place_pending_protection_for_filled_entries=Mock(),
        fail_pending_conditionals_for_terminal_entry=Mock(),
        protective_terminal_without_fill_failure=Mock(),
        cancel_protective_order_when_sibling_closed=Mock(),
        cancel_linked_conditional_for_protection_fill=Mock(),
    )

    with pytest.raises(InvalidOperation):
        reconciler.resync_recoverable_order_events()


def test_unknown_order_event_instrument_fails_closed(adapter, client):
    adapter.start_order_event_stream()
    client.poll_event.return_value = event(symbol="ESZ6")

    with pytest.raises(
        RithmicUnmappedOrderEvent,
        match="unknown_rithmic_order_event_instrument",
    ) as caught:
        adapter.poll_order_event()

    assert caught.value.account_id == "ACCOUNT"
    assert caught.value.exchange == "CME"
    assert caught.value.symbol == "ESZ6"


def test_account_queries_remain_explicitly_unavailable(adapter):
    with pytest.raises(ExchangeError, match="balance_unavailable"):
        adapter.get_balance("USD")
    with pytest.raises(ExchangeError, match="position_unavailable"):
        adapter.get_position(PRODUCT_ID, strategy_id="ignored-by-account-net-adapter")


def test_factory_selects_rithmic_without_starting_network_runtime():
    adapter = create_adapter(
        {
            "mode": "live",
            "exchange": "rithmic",
            "rithmic_profile": "test",
            "account_id": "ACCOUNT",
            "rithmic_instruments": INSTRUMENTS,
        }
    )

    assert isinstance(adapter, RithmicExchangeAdapter)
    assert adapter._client is None

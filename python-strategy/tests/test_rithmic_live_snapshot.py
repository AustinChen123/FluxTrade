import threading
from decimal import Decimal
from functools import partial
from types import SimpleNamespace
from typing import Any, cast

import pytest

from src.core.adapters.rithmic_adapter import RithmicExchangeAdapter
from src.core.adapters.rithmic_live_snapshot import load_rithmic_live_snapshot
from src.core.adapters.rithmic_recovery import load_rithmic_recovery_snapshot

PRODUCT_ID = "RITHMIC:NQ-202609"
INSTRUMENTS = {
    PRODUCT_ID: {"exchange": "CME", "quantity_step": "1", "price_tick": "0.25"}
}


def _position(exchange, quantity):
    return SimpleNamespace(
        exchange=exchange,
        symbol="NQU6",
        net_quantity=quantity,
        average_open_fill_price="20000.25",
        open_pnl="-12.50",
    )


ORDERS = [SimpleNamespace(basket_id="basket-1")]
FILLS = [SimpleNamespace(basket_id="basket-1", fill_id="fill-1")]
POSITIONS = [_position("CME", "2")]
SUMMARY = SimpleNamespace(account_balance="25000.10")


class _OrderClient:
    def __init__(self, hold=None, error=None):
        self.asked = []
        self.cancelled = []
        self.waiting = threading.Event()
        self.hold = hold
        self.error = error

    def snapshot(self, account_id, *, fill_window=None):
        self.asked.append((account_id, fill_window))
        self.waiting.set()
        if self.hold is not None:
            assert self.hold.wait(5)
        if self.error is not None:
            raise self.error
        return SimpleNamespace(
            account_id="ACCOUNT",
            account_currency="USD",
            sequence=41,
            orders=ORDERS,
            fills=FILLS,
        )

    def cancel(self, basket_id):
        self.cancelled.append(basket_id)
        return True


class _PnlClient:
    def __init__(self, hold=None, error=None):
        self.limits = []
        self.waiting = threading.Event()
        self.hold = hold
        self.error = error

    def position(self, time_limit):
        self.limits.append(time_limit)
        self.waiting.set()
        if self.hold is not None:
            assert self.hold.wait(5)
        if self.error is not None:
            raise self.error
        return SimpleNamespace(positions=list(POSITIONS), account_summary=SUMMARY)


def _adapter(client):
    adapter = RithmicExchangeAdapter(
        profile="test",
        account_id="ACCOUNT",
        instruments=INSTRUMENTS,
        client_factory=lambda profile, account_id: client,
    )
    adapter.start_order_event_stream()
    return adapter


def test_both_lines_answer_like_todays_snapshot():
    client, pnl = _OrderClient(), _PnlClient()
    adapter = _adapter(client)

    snapshot = cast(
        Any,
        load_rithmic_recovery_snapshot(
            "test",
            "ACCOUNT",
            [],
            0,
            loader=partial(load_rithmic_live_snapshot, adapter, pnl),
        ),
    )

    assert (snapshot.account_id, snapshot.account_currency) == ("ACCOUNT", "USD")
    assert snapshot.orders == ORDERS
    assert snapshot.fills == FILLS
    assert snapshot.positions == POSITIONS
    assert snapshot.order_history == []
    assert snapshot.account_summary is SUMMARY
    assert snapshot.sequence == 41
    assert snapshot.runtime == 1
    assert snapshot.ledger.orders is ORDERS
    assert client.asked == [("ACCOUNT", None)]
    assert pnl.limits == [30.0]
    assert adapter._client is client
    [position] = adapter.positions_from_ledger_snapshot(snapshot)
    assert (position.product_id, position.quantity) == (PRODUCT_ID, Decimal("2"))


def test_the_same_symbol_on_two_exchanges_stays_apart():
    pnl = _PnlClient()
    adapter = _adapter(_OrderClient())
    pnl.position = lambda time_limit: SimpleNamespace(
        positions=[_position("CBOT", "0"), _position("CME", "3")],
        account_summary=None,
    )

    snapshot = load_rithmic_live_snapshot(adapter, pnl, "test", "ACCOUNT")

    assert [(row.exchange, row.net_quantity) for row in snapshot.positions] == [
        ("CBOT", "0"),
        ("CME", "3"),
    ]
    [position] = adapter.positions_from_ledger_snapshot(snapshot)
    assert position.quantity == Decimal("3")


@pytest.mark.parametrize(
    "pnl, reason",
    [
        (None, "rithmic_pnl_not_started"),
        (
            _PnlClient(error=RuntimeError("request got no answer")),
            "request got no answer",
        ),
        (
            _PnlClient(error=RuntimeError("stopped for good: latch /x.json")),
            "latch /x.json",
        ),
    ],
)
def test_missing_positions_are_unknown_and_never_flat(pnl, reason):
    adapter = _adapter(_OrderClient())

    snapshot = load_rithmic_live_snapshot(adapter, pnl, "test", "ACCOUNT")

    assert snapshot.orders == ORDERS
    assert snapshot.fills == FILLS
    assert snapshot.account_summary is None
    with pytest.raises(RuntimeError, match="rithmic_positions_unknown.*" + reason):
        _ = snapshot.positions
    with pytest.raises(RuntimeError, match="rithmic_positions_unknown"):
        adapter.positions_from_ledger_snapshot(snapshot)


def test_a_silent_order_line_leaves_everything_unknown():
    pnl = _PnlClient()
    adapter = _adapter(_OrderClient(error=RuntimeError("ledger snapshot timed out")))

    with pytest.raises(RuntimeError, match="timed out"):
        load_rithmic_live_snapshot(adapter, pnl, "test", "ACCOUNT")

    assert pnl.limits == []
    assert adapter._client is not None


def test_recovery_history_is_unavailable_and_never_empty():
    client = _OrderClient()

    snapshot = load_rithmic_live_snapshot(
        _adapter(client),
        _PnlClient(),
        "test",
        "ACCOUNT",
        recovery_basket_ids=["basket-1"],
        fill_start_index=5,
        fill_finish_index=9,
        position_time_limit=1.5,
    )

    assert client.asked == [("ACCOUNT", (5, 9))]
    assert snapshot.fills == FILLS
    with pytest.raises(RuntimeError, match="rithmic_order_history_unavailable"):
        _ = snapshot.order_history


def test_the_callers_position_limit_reaches_the_pnl_line():
    pnl = _PnlClient()

    load_rithmic_live_snapshot(
        _adapter(_OrderClient()), pnl, "test", "ACCOUNT", position_time_limit=1.5
    )

    assert pnl.limits == [1.5]


@pytest.mark.parametrize("held", ["order", "pnl"])
def test_a_close_goes_out_while_the_loader_waits(held):
    release = threading.Event()
    client = _OrderClient(hold=release if held == "order" else None)
    pnl = _PnlClient(hold=release if held == "pnl" else None)
    adapter = _adapter(client)
    loading = threading.Thread(
        target=load_rithmic_live_snapshot, args=(adapter, pnl, "test", "ACCOUNT")
    )
    closing = threading.Thread(
        target=adapter.cancel_order, args=("basket-1", PRODUCT_ID), daemon=True
    )
    loading.start()
    try:
        assert (client if held == "order" else pnl).waiting.wait(2)
        closing.start()
        closing.join(2)
        assert client.cancelled == ["basket-1"]
    finally:
        release.set()
        loading.join(5)

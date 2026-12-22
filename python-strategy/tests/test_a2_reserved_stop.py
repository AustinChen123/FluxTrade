from decimal import Decimal

import pytest

from src.core.adapters.simulated import SimulatedAdapter
from src.core.models import Candlestick, PositionSide
from src.core.product_registry import InstrumentSpec

pytestmark = pytest.mark.rust

PRODUCT = "BINANCE:BTCUSDT-SPOT"
START = 1_704_067_200_000
STEP = 60_000
ZERO = Decimal(0)
ONE = Decimal(1)
OPEN = Decimal(100)
LIMIT = Decimal(110)
CASH = Decimal(1000)


def _bar(index: int, high: int, low: int) -> Candlestick:
    return Candlestick(
        product_id=PRODUCT,
        timeframe="1m",
        timestamp=START + index * STEP,
        open=OPEN,
        high=Decimal(high),
        low=Decimal(low),
        close=OPEN,
        volume=Decimal(1000),
    )


def _balances(adapter: SimulatedAdapter) -> tuple[Decimal, ...]:
    values = tuple(
        adapter.get_asset_balance(asset, kind)
        for asset in ("BTC", "USDT")
        for kind in ("total", "reserved", "available")
    )
    assert all(type(value) is Decimal for value in values)
    return values


def _check_stop(
    order_factory, stop: Decimal, high: int, low: int, *, reserve: bool
) -> None:
    spec = InstrumentSpec(
        product_id=PRODUCT,
        exchange="binance",
        symbol="BTC/USDT",
        base="BTC",
        quote="USDT",
        quantity_step=Decimal("0.001"),
        price_tick=ONE,
    )
    adapter = SimulatedAdapter(
        CASH, maker_fee=ZERO, taker_fee=ZERO, instrument_spec=spec
    )
    buy = order_factory(
        product_id=PRODUCT, order_type="limit", side="buy", quantity=ONE, price=OPEN
    )
    adapter.place_order(buy)
    (entry,) = adapter.on_market_data(_bar(1, 101, 99))
    assert entry["order"] is buy
    assert (
        type(entry["price"]) is type(entry["quantity"]) is type(entry["fee"]) is Decimal
    )
    assert (entry["price"], entry["quantity"], entry["fee"]) == (OPEN, ONE, ZERO)
    position = adapter.get_position(PRODUCT, buy.strategy_id)
    assert position is not None and position.side is PositionSide.LONG
    assert type(position.quantity) is Decimal and position.quantity == ONE
    protection = order_factory(
        product_id=PRODUCT,
        strategy_id=buy.strategy_id,
        order_type="stop_loss",
        side="sell",
        quantity=ONE,
        trigger_price=stop,
        price=None,
        timestamp=START + STEP,
    )
    adapter.place_order(protection)
    quote = CASH - OPEN * ONE
    assert _balances(adapter) == (ONE, ZERO, ONE, quote, ZERO, quote)
    if reserve:
        limit = order_factory(
            product_id=PRODUCT,
            strategy_id=buy.strategy_id,
            order_type="limit",
            side="sell",
            quantity=ONE,
            price=LIMIT,
            timestamp=START + STEP,
        )
        adapter.place_order(limit)
        assert _balances(adapter) == (ONE, ONE, ZERO, quote, ZERO, quote)
    assert adapter.drain_order_rejections() == []
    fills = adapter.on_market_data(_bar(2, high, low))
    rejected = [
        (r["order"].type, r["reason"]) for r in adapter.drain_order_rejections()
    ]
    assert rejected == []
    (exit_fill,) = fills
    assert exit_fill["order"] is protection
    assert type(exit_fill["fill_type"]) is str and exit_fill["fill_type"] == "STOP_LOSS"
    assert (
        type(exit_fill["price"])
        is type(exit_fill["quantity"])
        is type(exit_fill["fee"])
        is Decimal
    )
    assert (exit_fill["price"], exit_fill["quantity"], exit_fill["fee"]) == (
        stop,
        ONE,
        ZERO,
    )
    quote += stop * ONE
    assert adapter.get_position(PRODUCT, buy.strategy_id) is None
    assert _balances(adapter) == (ZERO, ZERO, ZERO, quote, ZERO, quote)
    assert adapter.get_matching_open_orders() == ()


@pytest.mark.xfail(
    strict=True,
    reason="AUDIT-B-18: untouched sell reserves the unit needed by the stop (also AUDIT-C-05)",
)
def test_untouched_limit_releases_unit_to_stop(order_factory) -> None:
    _check_stop(order_factory, Decimal(90), 101, 89, reserve=True)


@pytest.mark.xfail(
    strict=True,
    reason="AUDIT-C-05: competing sell reservation blocks the winning stop",
)
def test_both_touched_adverse_stop_wins(order_factory) -> None:
    _check_stop(order_factory, Decimal(95), 111, 94, reserve=True)


def test_unreserved_stop_closes_spot_long(order_factory) -> None:
    _check_stop(order_factory, Decimal(90), 101, 89, reserve=False)

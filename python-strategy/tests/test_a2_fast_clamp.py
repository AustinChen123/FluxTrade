from decimal import Decimal

import pytest

from src.core.fast_bar import (
    BarView,
    FastBarReplayRunner,
    InvalidFastBarIntent,
    MarketTape,
    SignalIntent,
)
from src.core.models import Candlestick, OrderSide, SignalType

PRODUCT = "BINANCE:BTCUSDT-PERP"
START = 1_700_000_000_000
STEP = 60_000
ONE = Decimal(1)
TWO = Decimal(2)
ENTRY = Decimal(100)
EXIT = Decimal(110)
RATE = Decimal("0.001")

pytestmark = [
    pytest.mark.rust,
    pytest.mark.parametrize(
        ("entry", "close", "opposite"),
        [
            pytest.param(
                SignalType.LONG, SignalType.EXIT_LONG, SignalType.EXIT_SHORT, id="long"
            ),
            pytest.param(
                SignalType.SHORT,
                SignalType.EXIT_SHORT,
                SignalType.EXIT_LONG,
                id="short",
            ),
        ],
    ),
]


class ClampProbe:
    strategy_id = "fast_clamp"

    def __init__(self, entry: SignalType, close: SignalType, requested: Decimal):
        self.intents = iter(
            (
                SignalIntent(entry, quantity=ONE),
                SignalIntent(close, quantity=requested),
                None,
            )
        )

    def on_bar(self, bar: BarView) -> SignalIntent | None:
        return next(self.intents)


def _runner(
    entry: SignalType, close: SignalType, requested: Decimal
) -> FastBarReplayRunner:
    candles = [
        Candlestick(
            product_id=PRODUCT,
            timeframe="1m",
            timestamp=START + i * STEP,
            open=price,
            high=price,
            low=price,
            close=price,
            volume=Decimal(1000),
        )
        for i, price in enumerate((Decimal(90), ENTRY, EXIT))
    ]
    return FastBarReplayRunner(
        tape=MarketTape.from_candles(candles, product_id=PRODUCT, timeframe="1m"),
        strategy=ClampProbe(entry, close, requested),
        taker_fee=RATE,
    )


def _assert_flat(result: dict, entry: SignalType) -> None:
    long = entry is SignalType.LONG
    opening, closing = (
        (OrderSide.BUY, OrderSide.SELL) if long else (OrderSide.SELL, OrderSide.BUY)
    )
    fees = (ENTRY + EXIT) * ONE * RATE
    gross = (EXIT - ENTRY) * (ONE if long else -ONE)
    first, last = result["raw_trades"]
    for trade, side, price, index in (
        (first, opening, ENTRY, 1),
        (last, closing, EXIT, 2),
    ):
        assert trade.side is side
        assert type(trade.timestamp) is int and trade.timestamp == START + index * STEP
        assert type(trade.quantity) is Decimal and trade.quantity == ONE
        assert type(trade.price) is Decimal and trade.price == price
        assert type(trade.fee) is Decimal and trade.fee == price * ONE * RATE
    assert type(result["total_pnl"]) is Decimal
    assert result["total_pnl"] == gross - fees
    assert result["endpoint_state"].positions == ()
    assert result["endpoint_state"].working_orders == ()


@pytest.mark.xfail(
    strict=True,
    raises=pytest.RaisesExc(
        InvalidFastBarIntent,
        match=r"\Ainvalid_fast_bar_intent: exit quantity exceeds owned position\Z",
    ),
    reason="AUDIT-B-31: FastBar rejects a same-side exit of two instead of closing one",
)
def test_oversized_exit_clamps_to_one(
    entry: SignalType, close: SignalType, opposite: SignalType
):
    _assert_flat(_runner(entry, close, TWO).run(), entry)


def test_exact_exit_closes_one(
    entry: SignalType, close: SignalType, opposite: SignalType
):
    _assert_flat(_runner(entry, close, ONE).run(), entry)


def test_opposite_oversized_exit_rejected(
    entry: SignalType, close: SignalType, opposite: SignalType
):
    with pytest.raises(
        InvalidFastBarIntent,
        match="^invalid_fast_bar_intent: exit position side mismatch$",
    ):
        _runner(entry, opposite, TWO).run()

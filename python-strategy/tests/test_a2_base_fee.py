from decimal import Decimal

import pytest

from src.core.data_sources.memory import MemoryDataSource
from src.core.models import Candlestick, OrderSide, Signal, SignalType
from src.core.product_registry import InstrumentSpec
from src.core.research_backtest_runner import ResearchBacktestRunner
from src.core.strategy_context import StrategyContext
from src.strategies.base import BaseStrategy, StrategyRequirements

pytestmark = pytest.mark.rust

PRODUCT = "BINANCE:BTCUSDT-SPOT"
START = 1_700_000_000_000
STEP = 60_000
PRICE = Decimal(10)
BUY = Decimal(1001)
LOT = Decimal("0.001")
RATE = Decimal("0.001")


class BaseFeeProbe(BaseStrategy):
    def __init__(self, exit_quantity: Decimal | None) -> None:
        super().__init__("base_fee_probe", PRODUCT)
        self.exit_quantity = exit_quantity
        self.rejections: list[str] = []

    @property
    def requirements(self) -> StrategyRequirements:
        return StrategyRequirements(PRODUCT, "1m", 1)

    def on_candle(
        self, candle: Candlestick, context: StrategyContext | None = None
    ) -> list[Signal] | None:
        assert context is not None
        self.rejections.extend(r.reason for r in context.latest_rejections)
        entry = candle.timestamp == START
        if not entry and candle.timestamp != START + STEP:
            return None
        return [
            Signal(
                strategy_id=self.strategy_id,
                product_id=PRODUCT,
                timeframe="1m",
                timestamp=candle.timestamp,
                type=SignalType.LONG if entry else SignalType.EXIT_LONG,
                quantity=BUY if entry else self.exit_quantity,
            )
        ]


def _check_exit(*, explicit: bool) -> None:
    buy_fee = BUY * RATE
    net = BUY - buy_fee
    sell = (net // (LOT * (1 + RATE))) * LOT
    sell_fee = sell * RATE
    assert net == Decimal("999.999") == sell + sell_fee

    spec = InstrumentSpec(
        product_id=PRODUCT,
        exchange="binance",
        symbol="BTC/USDT",
        base="BTC",
        quote="USDT",
        quantity_step=LOT,
        price_tick=Decimal(1),
    )
    candles = [
        Candlestick(
            product_id=PRODUCT,
            timeframe="1m",
            timestamp=START + i * STEP,
            open=PRICE,
            high=PRICE,
            low=PRICE,
            close=PRICE,
            volume=Decimal(2000),
        )
        for i in range(4)
    ]
    runner = ResearchBacktestRunner(
        start_time=START,
        end_time=candles[-1].timestamp,
        product_id=PRODUCT,
        timeframe="1m",
        data_source=MemoryDataSource(candles),
        instrument_spec=spec,
        initial_balance=Decimal(20000),
        fee_config={"maker": RATE, "taker": RATE},
        spot_fee_asset="base",
    )
    probe = BaseFeeProbe(sell if explicit else None)
    runner.add_strategy(probe)
    result = runner.run()
    fills = []
    for trade in result["raw_trades"]:
        assert type(trade.side) is OrderSide
        assert type(trade.timestamp) is int
        assert type(trade.price) is type(trade.quantity) is type(trade.fee) is Decimal
        fills.append((trade.side, trade.quantity, trade.price, trade.fee, trade.timestamp))

    entry = (OrderSide.BUY, BUY, PRICE, buy_fee, START + STEP)
    exit_fill = (OrderSide.SELL, sell, PRICE, sell_fee, START + 2 * STEP)
    assert fills[:1] == [entry]
    assert probe.rejections == []
    assert fills == [entry, exit_fill]
    assert result["endpoint_state"].positions == ()


@pytest.mark.xfail(
    strict=True,
    reason="AUDIT-B-17: default spot exit exceeds the position at fill with base fee",
)
def test_default_spot_exit_includes_base_fee() -> None:
    _check_exit(explicit=False)


def test_explicit_step_aligned_spot_exit_flattens() -> None:
    _check_exit(explicit=True)

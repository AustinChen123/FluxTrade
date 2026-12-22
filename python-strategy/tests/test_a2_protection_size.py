from decimal import Decimal

import pytest

from src.core.data_sources.memory import MemoryDataSource
from src.core.models import Candlestick, OrderSide, PositionSide, Signal, SignalType
from src.core.product_registry import FeeModel, InstrumentSpec
from src.core.research_backtest_runner import ResearchBacktestRunner
from src.core.strategy_context import StrategyContext
from src.strategies.base import BaseStrategy, StrategyRequirements

pytestmark = pytest.mark.rust

START = 1_700_000_000_000
STEP = 60_000
ONE = Decimal(1)
SIZE = Decimal(2)
OPEN = Decimal(110)
STOP = Decimal(100)
RATE = Decimal("0.001")


class ProtectionProbe(BaseStrategy):
    def __init__(self, product: str, reduction: Decimal):
        super().__init__("protection_probe", product)
        self.reduction = reduction
        self.rejections: list[str] = []

    @property
    def requirements(self) -> StrategyRequirements:
        return StrategyRequirements(self.product_id, "1m", 1)

    def on_candle(
        self, candle: Candlestick, context: StrategyContext | None = None
    ) -> list[Signal] | None:
        assert context is not None
        self.rejections.extend(r.reason for r in context.latest_rejections)
        entry = candle.timestamp == START
        if not entry and not (self.reduction and candle.timestamp == START + STEP):
            return None
        return [
            Signal(
                strategy_id=self.strategy_id,
                product_id=self.product_id,
                timeframe="1m",
                timestamp=candle.timestamp,
                type=SignalType.LONG if entry else SignalType.EXIT_LONG,
                quantity=SIZE if entry else self.reduction,
                stop_loss=STOP if entry else None,
            )
        ]


def _check_stop(reduction: Decimal, *, spot: bool = False) -> None:
    product = "BINANCE:BTCUSDT-SPOT" if spot else "BINANCE:BTCUSDT-PERP"
    spec = InstrumentSpec(
        product_id=product,
        exchange="binance",
        symbol="BTC/USDT" if spot else "BTC/USDT:USDT",
        base="BTC",
        quote="USDT",
        quantity_step=ONE,
        price_tick=ONE,
        fee_model=None if spot else FeeModel.PER_CONTRACT,
    )
    candles = [
        Candlestick(
            product_id=product,
            timeframe="1m",
            timestamp=START + i * STEP,
            open=OPEN,
            high=OPEN,
            low=STOP - ONE if i == 2 else OPEN,
            close=OPEN,
            volume=Decimal(1000),
        )
        for i in range(4)
    ]
    fee = RATE if spot else ONE
    runner = ResearchBacktestRunner(
        start_time=START,
        end_time=candles[-1].timestamp,
        product_id=product,
        timeframe="1m",
        data_source=MemoryDataSource(candles),
        instrument_spec=spec,
        fee_config={"maker": fee, "taker": fee},
        spot_fee_asset="quote",
    )
    probe = ProtectionProbe(product, reduction)
    runner.add_strategy(probe)
    result = runner.run()
    trades = result["raw_trades"]
    endpoint = result["endpoint_state"]
    for trade in trades:
        assert type(trade.side) is OrderSide
        assert type(trade.timestamp) is int
        assert type(trade.price) is type(trade.quantity) is type(trade.fee) is Decimal
    for position in endpoint.positions:
        assert type(position.side) is PositionSide
        assert type(position.quantity) is Decimal

    residual = SIZE - reduction
    open_fee = OPEN * RATE if spot else ONE
    stop_fee = STOP * RATE if spot else ONE
    trigger_time = START + 2 * STEP
    expected = [(OrderSide.BUY, SIZE, OPEN, SIZE * open_fee, START + STEP)]
    if reduction:
        expected.append(
            (OrderSide.SELL, reduction, OPEN, reduction * open_fee, trigger_time)
        )
    expected.append((OrderSide.SELL, residual, STOP, residual * stop_fee, trigger_time))
    fills = [(t.side, t.quantity, t.price, t.fee, t.timestamp) for t in trades]
    sold = sum((t.quantity for t in trades if t.side is OrderSide.SELL), Decimal(0))
    positions = [(p.side, p.quantity) for p in endpoint.positions]
    assert fills[: len(expected) - 1] == expected[:-1], probe.rejections
    assert probe.rejections == []
    assert (fills, sold, positions) == (expected, SIZE, []), (
        f"{fills[-1]=}, {sold=}, {positions=}"
    )
    assert endpoint.working_orders == ()


@pytest.mark.xfail(
    strict=True,
    reason="AUDIT-B-02: stop reports two units and charges two after selling one",
)
def test_partial_exit_stop_quantity_and_fee() -> None:
    _check_stop(ONE)


@pytest.mark.xfail(
    strict=True,
    reason="AUDIT-C-03: spot stop requests two units with only one remaining",
)
def test_spot_residual_stop_is_not_rejected() -> None:
    _check_stop(ONE, spot=True)


def test_untouched_position_full_size_stop() -> None:
    _check_stop(Decimal(0))

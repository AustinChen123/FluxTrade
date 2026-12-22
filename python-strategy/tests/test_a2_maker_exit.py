from decimal import Decimal

import pytest

from src.core.data_sources.memory import MemoryDataSource
from src.core.models import Candlestick, OrderSide, PositionSide, Signal, SignalType
from src.core.product_registry import InstrumentSpec
from src.core.research_backtest_runner import ResearchBacktestRunner
from src.core.strategy_context import StrategyContext
from src.strategies.base import BaseStrategy, StrategyRequirements

pytestmark = pytest.mark.rust

PRODUCT = "BINANCE:BTCUSDT-SPOT"
START = 1_700_000_000_000
STEP = 60_000
ONE = Decimal(1)
OPEN = Decimal(99)
LIMIT = Decimal(100)
MAKER = Decimal("0.001")
TAKER = Decimal("0.002")


class MakerExitProbe(BaseStrategy):
    def __init__(self) -> None:
        super().__init__("maker_exit_probe", PRODUCT)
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
                quantity=ONE,
                price=None if entry else LIMIT,
            )
        ]


def _run(taker: Decimal) -> tuple[dict, list[str]]:
    spec = InstrumentSpec(
        product_id=PRODUCT,
        exchange="binance",
        symbol="BTC/USDT",
        base="BTC",
        quote="USDT",
        quantity_step=ONE,
        price_tick=ONE,
    )
    candles = [
        Candlestick(
            product_id=PRODUCT,
            timeframe="1m",
            timestamp=START + i * STEP,
            open=OPEN,
            high=LIMIT if i == 3 else OPEN,
            low=OPEN,
            close=OPEN,
            volume=Decimal(1000),
        )
        for i in range(5)
    ]
    runner = ResearchBacktestRunner(
        start_time=START,
        end_time=candles[-1].timestamp,
        product_id=PRODUCT,
        timeframe="1m",
        data_source=MemoryDataSource(candles),
        instrument_spec=spec,
        fee_config={"maker": MAKER, "taker": taker},
        spot_fee_asset="quote",
    )
    probe = MakerExitProbe()
    runner.add_strategy(probe)
    return runner.run(), probe.rejections


def _assert_ledger(result: dict, taker: Decimal) -> None:
    trades = result["raw_trades"]
    endpoint = result["endpoint_state"]
    for trade in trades:
        assert type(trade.side) is OrderSide
        assert type(trade.timestamp) is int
        assert type(trade.price) is type(trade.quantity) is type(trade.fee) is Decimal
    for position in endpoint.positions:
        assert type(position.side) is PositionSide
        assert type(position.quantity) is Decimal

    fills = [(t.side, t.quantity, t.price, t.fee, t.timestamp) for t in trades]
    positions = [(p.side, p.quantity) for p in endpoint.positions]
    buy = (OrderSide.BUY, ONE, OPEN, ONE * OPEN * taker, START + STEP)
    sell = (OrderSide.SELL, ONE, LIMIT, ONE * LIMIT * MAKER, START + 3 * STEP)
    assert fills[:1] == [buy]
    assert (fills, positions) == ([buy, sell], []), f"{fills=}, {positions=}"
    assert endpoint.working_orders == ()


@pytest.mark.xfail(
    strict=True,
    reason="AUDIT-B-03: touched maker exit leaves one long (AUDIT-C-04)",
)
def test_spot_limit_exit_fills_as_maker_and_closes() -> None:
    result, _ = _run(TAKER)
    _assert_ledger(result, TAKER)


@pytest.mark.xfail(
    strict=True,
    reason="AUDIT-C-04: settlement demands taker fee 0.2 (AUDIT-B-03)",
)
def test_spot_limit_exit_is_not_rejected_for_taker_fee() -> None:
    result, rejections = _run(TAKER)
    assert rejections == []
    _assert_ledger(result, TAKER)


def test_spot_limit_exit_equal_rates() -> None:
    result, rejections = _run(MAKER)
    assert rejections == []
    _assert_ledger(result, MAKER)

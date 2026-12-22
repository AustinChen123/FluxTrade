from decimal import Decimal

import pytest

from src.core.data_sources.memory import MemoryDataSource
from src.core.models import Candlestick, OrderSide, PositionSide, Signal, SignalType
from src.core.research_backtest_runner import ResearchBacktestRunner
from src.core.strategy_context import StrategyContext
from src.strategies.base import BaseStrategy, StrategyRequirements

pytestmark = pytest.mark.rust

PRODUCT = "BINANCE:BTCUSDT-PERP"
START = 1_700_000_000_000
STEP = 60_000
ONE = Decimal(1)
OPEN = Decimal(100)
LIMIT = Decimal(110)
RATE = Decimal("0.001")
Intent = tuple[SignalType, Decimal, Decimal | None]
EXIT: Intent = (SignalType.EXIT_LONG, ONE, None)
RESTING: Intent = (SignalType.EXIT_LONG, ONE, LIMIT)


class ExitProbe(BaseStrategy):
    def __init__(self, batches: tuple[tuple[Intent, ...], ...]):
        super().__init__("exit_probe", PRODUCT)
        self.batches = batches

    @property
    def requirements(self) -> StrategyRequirements:
        return StrategyRequirements(PRODUCT, "1m", 1)

    def on_candle(
        self, candle: Candlestick, context: StrategyContext | None = None
    ) -> list[Signal] | None:
        index = (candle.timestamp - START) // STEP
        if index >= len(self.batches):
            return None
        return [
            Signal(
                strategy_id=self.strategy_id,
                product_id=PRODUCT,
                timeframe="1m",
                timestamp=candle.timestamp,
                type=kind,
                quantity=quantity,
                price=price,
            )
            for kind, quantity, price in self.batches[index]
        ]


def _run(*batches: tuple[Intent, ...], touch: bool = False) -> dict:
    candles = [
        Candlestick(
            product_id=PRODUCT,
            timeframe="1m",
            timestamp=START + i * STEP,
            open=OPEN,
            high=Decimal(111 if touch and i == len(batches) + 1 else 105),
            low=Decimal(99),
            close=OPEN,
            volume=Decimal(1000),
        )
        for i in range(len(batches) + 2)
    ]
    runner = ResearchBacktestRunner(
        start_time=START,
        end_time=candles[-1].timestamp,
        product_id=PRODUCT,
        timeframe="1m",
        data_source=MemoryDataSource(candles),
        fee_config={"maker": RATE, "taker": RATE},
    )
    runner.add_strategy(ExitProbe((((SignalType.LONG, ONE, None),), *batches)))
    return runner.run()


def _assert_ledger(result: dict, sell: Decimal, sell_bar: int) -> None:
    trades = result["raw_trades"]
    endpoint = result["endpoint_state"]
    for trade in trades:
        assert type(trade.side) is OrderSide
        assert type(trade.timestamp) is int
        assert type(trade.price) is type(trade.quantity) is type(trade.fee) is Decimal
    for position in endpoint.positions:
        assert type(position.side) is PositionSide
        assert type(position.quantity) is Decimal

    actual = (
        [(t.side, t.quantity, t.price, t.fee, t.timestamp) for t in trades],
        [(p.side, p.quantity) for p in endpoint.positions],
        sum((t.fee for t in trades), Decimal(0)),
    )
    short = sell - ONE
    expected = (
        [
            (OrderSide.BUY, ONE, OPEN, OPEN * ONE * RATE, START + STEP),
            (OrderSide.SELL, sell, OPEN, OPEN * sell * RATE, START + sell_bar * STEP),
        ],
        [(PositionSide.SHORT, short)] if short else [],
        OPEN * (ONE + sell) * RATE,
    )
    assert actual == expected, f"positions={actual[1]}, fees={actual[2]}"
    assert endpoint.working_orders == ()


@pytest.mark.xfail(
    strict=True, reason="AUDIT-B-01: second market exit opens a short and charges a fee"
)
def test_two_market_exits_in_one_batch() -> None:
    _assert_ledger(_run((EXIT, EXIT)), ONE, 2)


@pytest.mark.xfail(
    strict=True, reason="AUDIT-C-01: resting exit opens a short after market close"
)
def test_resting_exit_touched_after_market_close() -> None:
    before = _run((RESTING,))["endpoint_state"]
    (position,) = before.positions
    assert position.side is PositionSide.LONG
    assert type(position.quantity) is Decimal
    assert position.quantity == ONE
    (order,) = before.working_orders
    assert order.side is OrderSide.SELL
    assert type(order.order_type) is str and order.order_type == "LIMIT"
    assert type(order.price) is type(order.quantity) is Decimal
    assert order.price == LIMIT
    assert order.quantity == ONE

    _assert_ledger(_run((RESTING,), (EXIT,), touch=True), ONE, 3)


def test_unrestricted_short_reverses_long() -> None:
    sell = ONE + ONE
    _assert_ledger(_run(((SignalType.SHORT, sell, None),)), sell, 2)

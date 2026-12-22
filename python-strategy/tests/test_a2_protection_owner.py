from collections import Counter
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
LIMIT = Decimal(80)
NEW_STOP = Decimal(70)
RATE = Decimal("0.001")
BUY, SELL = OrderSide.BUY, OrderSide.SELL
Intent = tuple[SignalType, Decimal | None, Decimal | None]
EXIT: Intent = (SignalType.EXIT_LONG, None, None)
REBUY: Intent = (SignalType.LONG, None, None)
RESTING: Intent = (SignalType.LONG, LIMIT, None)
QUIET = (100, 99)
TOUCH = (100, 89)
GAP = (90, 79)


class OwnerProbe(BaseStrategy):
    def __init__(self, batches: tuple[tuple[Intent, ...], ...]):
        super().__init__("owner_probe", PRODUCT)
        self.batches = batches
        self.rejections: list[str] = []

    @property
    def requirements(self) -> StrategyRequirements:
        return StrategyRequirements(PRODUCT, "1m", 1)

    def on_candle(
        self, candle: Candlestick, context: StrategyContext | None = None
    ) -> list[Signal] | None:
        assert context is not None
        self.rejections.extend(r.reason for r in context.latest_rejections)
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
                quantity=ONE,
                price=price,
                stop_loss=stop,
            )
            for kind, price, stop in self.batches[index]
        ]


def _check(
    batches: tuple[tuple[Intent, ...], ...],
    bars: tuple[tuple[int, int], ...],
    ledger: tuple[tuple[OrderSide, Decimal, int], ...],
    orders: tuple[tuple[OrderSide, str, Decimal | None, Decimal | None, Decimal], ...] = (),
) -> None:
    candles = [
        Candlestick(
            product_id=PRODUCT,
            timeframe="1m",
            timestamp=START + i * STEP,
            open=Decimal(price),
            high=Decimal(price + 2),
            low=Decimal(low),
            close=Decimal(price),
            volume=Decimal(1000),
        )
        for i, (price, low) in enumerate((QUIET, QUIET, *bars))
    ]
    runner = ResearchBacktestRunner(
        start_time=START,
        end_time=candles[-1].timestamp,
        product_id=PRODUCT,
        timeframe="1m",
        data_source=MemoryDataSource(candles),
        fee_config={"maker": RATE, "taker": RATE},
    )
    probe = OwnerProbe(batches)
    runner.add_strategy(probe)
    result = runner.run()
    endpoint = result["endpoint_state"]
    fills = []
    for t in result["raw_trades"]:
        assert type(t.side) is OrderSide and type(t.timestamp) is int
        assert type(t.price) is type(t.quantity) is type(t.fee) is Decimal
        fills.append((t.side, t.price, t.quantity, t.fee, t.timestamp))
    positions = []
    for p in endpoint.positions:
        assert type(p.side) is PositionSide
        assert type(p.quantity) is type(p.average_entry_price) is Decimal
        positions.append((p.side, p.quantity, p.average_entry_price))
    working = []
    for o in endpoint.working_orders:
        assert type(o.side) is OrderSide and type(o.order_type) is str
        assert type(o.quantity) is Decimal
        assert o.price is None or type(o.price) is Decimal
        assert o.trigger_price is None or type(o.trigger_price) is Decimal
        working.append((o.side, o.order_type, o.price, o.trigger_price, o.quantity))

    expected = []
    balance = Decimal(0)
    for side, price, bar in ledger:
        balance += ONE if side is BUY else -ONE
        expected.append((side, price, ONE, price * ONE * RATE, START + bar * STEP))
    remaining = [(PositionSide.LONG, balance, ledger[-1][1])] if balance else []
    assert probe.rejections == []
    assert fills[: len(expected)] == expected
    assert (fills, positions) == (expected, remaining), (fills, positions)
    assert Counter(working) == Counter(orders), working


LONG: Intent = (SignalType.LONG, None, Decimal(90))
PROTECTED: Intent = (SignalType.LONG, None, NEW_STOP)
FIRST: Intent = (SignalType.LONG, None, Decimal(95))
PENDING: Intent = (SignalType.LONG, LIMIT, NEW_STOP)
CLOSED = ((BUY, OPEN, 1), (SELL, OPEN, 2))
REOPENED = (*CLOSED, (BUY, OPEN, 2))
KEEP = (SELL, "STOP_LOSS", None, NEW_STOP, ONE)


@pytest.mark.xfail(
    strict=True,
    reason="AUDIT-B-09: same-open rebuy keeps old stop 90 alongside its own 70",
)
def test_same_open_rebuy_retires_only_old_stop() -> None:
    _check(((LONG,), (EXIT, PROTECTED)), (QUIET,), REOPENED, (KEEP,))


@pytest.mark.xfail(
    strict=True,
    reason="AUDIT-B-09: old stop sells the unprotected rebuy at 90 on the same bar",
)
def test_same_open_rebuy_survives_old_stop_touch() -> None:
    _check(((LONG,), (EXIT, REBUY)), (TOUCH,), REOPENED)


@pytest.mark.xfail(
    strict=True,
    reason="AUDIT-B-09: old stop sells the protected rebuy at 90 on the next bar",
)
def test_rebuy_survives_next_bar_old_stop_touch() -> None:
    _check(((LONG,), (EXIT, PROTECTED)), (QUIET, TOUCH), REOPENED, (KEEP,))


@pytest.mark.xfail(
    strict=True,
    reason="AUDIT-C-02: pending buy at 80 retains old stop 95 alongside its own 70",
)
def test_resting_buy_retains_only_its_own_stop() -> None:
    limit = (BUY, "LIMIT", LIMIT, None, ONE)
    _check(((FIRST, PENDING), (EXIT,)), (QUIET,), CLOSED, (limit, KEEP))


@pytest.mark.xfail(
    strict=True,
    reason="AUDIT-C-02: old stop sells the new limit fill at 90 after buying at 80",
)
def test_resting_buy_fill_survives_old_stop_gap() -> None:
    _check(((FIRST, RESTING), (EXIT,)), (QUIET, GAP), (*CLOSED, (BUY, LIMIT, 3)))


def test_live_long_keeps_its_stop_until_touch() -> None:
    _check(((LONG,),), (QUIET, TOUCH), ((BUY, OPEN, 1), (SELL, Decimal(90), 3)))

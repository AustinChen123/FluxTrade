from decimal import Decimal as D
from typing import Any
from src.core.data_sources.memory import MemoryDataSource
from src.core.models import Candlestick, Signal, SignalType as S
from src.core.product_registry import InstrumentSpec
from src.core.research_backtest_runner import ResearchBacktestRunner
from src.strategies.base import BaseStrategy, StrategyRequirements

PERP, SPOT = "BINANCE:BTCUSDT-PERP", "BINANCE:BTCUSDT-SPOT"
T0, DT = 1_700_000_000_000, 60_000
Q = (100, 101, 99)
M, K = D("0.001"), D("0.002")


def _decimals(kw) -> dict[str, Any]:
    return {n: (None if v is None else D(str(v))) for n, v in kw.items()}


class Probe(BaseStrategy):
    def __init__(self, sid, pid, batches):
        super().__init__(sid, pid)
        self.b = batches
        self.rej = []

    @property
    def requirements(self):
        return StrategyRequirements(self.product_id, "1m", 1)

    def on_candle(self, candle, context=None):
        assert context is not None
        self.rej += [r.reason for r in context.latest_rejections]
        i = (candle.timestamp - T0) // DT
        if i >= len(self.b):
            return None
        return [
            Signal(
                strategy_id=self.strategy_id,
                product_id=self.product_id,
                timeframe="1m",
                timestamp=candle.timestamp,
                type=k,
                **_decimals(kw),
            )
            for k, kw in self.b[i]
        ]


def run(pid, bars, *books, fee="quote", maker=M, taker=K):
    cs = [
        Candlestick(
            product_id=pid,
            timeframe="1m",
            timestamp=T0 + i * DT,
            open=D(o),
            high=D(h),
            low=D(lo),
            close=D(o),
            volume=D(1000),
        )
        for i, (o, h, lo) in enumerate(bars)
    ]
    spec = (
        InstrumentSpec(
            product_id=SPOT,
            exchange="binance",
            symbol="BTC/USDT",
            base="BTC",
            quote="USDT",
            quantity_step=D("0.001"),
            price_tick=D(1),
        )
        if pid == SPOT
        else None
    )
    r = ResearchBacktestRunner(
        start_time=T0,
        end_time=cs[-1].timestamp,
        product_id=pid,
        timeframe="1m",
        data_source=MemoryDataSource(cs),
        fee_config={"maker": maker, "taker": taker},
        instrument_spec=spec,
        spot_fee_asset=fee,
    )
    ps = [Probe(f"s{n}", pid, b) for n, b in enumerate(books)]
    for p in ps:
        r.add_strategy(p)
    res = r.run()
    ep = res["endpoint_state"]
    fills = [
        (
            t.strategy_id,
            t.side.value,
            t.quantity,
            t.price,
            t.fee,
            (t.timestamp - T0) // DT,
        )
        for t in res["raw_trades"]
    ]
    pos = sorted((p.strategy_id, p.side.value, p.quantity) for p in ep.positions)
    orders = sorted(
        (
            o.strategy_id,
            o.side.value,
            o.order_type,
            o.price or o.trigger_price,
            o.quantity,
        )
        for o in ep.working_orders
    )
    return fills, pos, orders, [p.rej for p in ps]


L, X, H, XS = S.LONG, S.EXIT_LONG, S.SHORT, S.EXIT_SHORT
q1 = dict(quantity=1)


def test_s2_spot_stop_pays_taker():
    f, p, o, r = run(
        SPOT, [Q, Q, (100, 101, 89)], [[(L, dict(quantity=1, stop_loss=90))]]
    )
    assert f == [
        ("s0", "buy", 1, 100, D("0.2"), 1),
        ("s0", "sell", 1, 90, D("0.18"), 2),
    ] and (p, o, r) == ([], [], [[]])

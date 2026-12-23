from decimal import Decimal as D
from typing import Any
from src.core.adapters.simulated import SimulatedAdapter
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


def _adapter(order_factory, sells):
    spec = InstrumentSpec(
        product_id=SPOT,
        exchange="binance",
        symbol="BTC/USDT",
        base="BTC",
        quote="USDT",
        quantity_step=D("0.001"),
        price_tick=D(1),
    )
    a = SimulatedAdapter(D(1000), instrument_spec=spec)

    def mk(**k):
        return order_factory(product_id=SPOT, **k)

    def bar(i, h, lo):
        return Candlestick(
            product_id=SPOT,
            timeframe="1m",
            timestamp=T0 + i * DT,
            open=D(100),
            high=D(h),
            low=D(lo),
            close=D(100),
            volume=D(1),
        )

    a.place_order(
        mk(order_type="limit", side="buy", quantity=D(2), price=D(100), strategy_id="A")
    )
    a.on_market_data(bar(1, 101, 99))
    a.place_order(
        mk(
            order_type="stop_loss",
            side="sell",
            quantity=D(1),
            trigger_price=D(90),
            price=None,
            strategy_id="A",
        )
    )
    for sid, q in sells:
        a.place_order(
            mk(
                order_type="limit",
                side="sell",
                quantity=D(q),
                price=D(110),
                strategy_id=sid,
            )
        )
    fills = a.on_market_data(bar(2, 101, 89))
    return a, fills


def test_s3_partial_stop_keeps_limit_and_balances_consistent(order_factory):
    a, fills = _adapter(order_factory, [("A", 2)])
    assert [(x["fill_type"], x["quantity"]) for x in fills] == [("STOP_LOSS", D(1))]
    assert [
        a.get_asset_balance("BTC", k) for k in ("total", "reserved", "available")
    ] == [1, 1, 0]
    (o,) = a.get_matching_open_orders()
    assert D(o.quantity) == 2
    a.cancel_order(str(a.get_open_orders(SPOT, "A")[0].exchange_order_id), SPOT)
    assert [
        a.get_asset_balance("BTC", k) for k in ("total", "reserved", "available")
    ] == [1, 0, 1]


def test_s3_other_strategy_hold_does_not_block_close(order_factory):
    a, fills = _adapter(order_factory, [("B", 2)])
    assert [(x["fill_type"], x["quantity"]) for x in fills] == [("STOP_LOSS", D(1))]
    assert a.drain_order_rejections() == []
    assert [o.strategy_id for o in a.get_matching_open_orders()] == ["B"]


def test_s3_stop_close_releases_dropped_limit_hold(order_factory):
    a, fills = _adapter(order_factory, [])
    a.place_order(
        order_factory(
            product_id=SPOT,
            order_type="stop_loss",
            side="sell",
            quantity=D(1),
            trigger_price=D(90),
            price=None,
            strategy_id="A",
        )
    )
    a.place_order(
        order_factory(
            product_id=SPOT,
            order_type="limit",
            side="sell",
            quantity=D(1),
            price=D(110),
            strategy_id="A",
        )
    )

    def bar(i, lo):
        return Candlestick(
            product_id=SPOT,
            timeframe="1m",
            timestamp=T0 + i * DT,
            open=D(100),
            high=D(101),
            low=D(lo),
            close=D(100),
            volume=D(1),
        )

    assert [x["fill_type"] for x in a.on_market_data(bar(3, 89))] == ["STOP_LOSS"]
    assert not a.get_matching_open_orders()
    a.place_order(
        order_factory(
            product_id=SPOT,
            order_type="limit",
            side="buy",
            quantity=D(1),
            price=D(100),
            strategy_id="A",
        )
    )
    a.on_market_data(bar(4, 99))
    assert [
        a.get_asset_balance("BTC", k) for k in ("total", "reserved", "available")
    ] == [1, 0, 1]


def test_s4_market_exit_not_blocked_by_own_limit():
    f, p, o, r = run(
        SPOT, [Q] * 5, [[(L, q1)], [(X, dict(quantity=1, price=110))], [(X, q1)]]
    )
    assert f == [
        ("s0", "buy", 1, 100, D("0.2"), 1),
        ("s0", "sell", 1, 100, D("0.2"), 3),
    ] and (p, o, r) == ([], [], [[]])


def test_s4_short_double_exit():
    f, p, o, r = run(PERP, [Q] * 4, [[(H, q1)], [(XS, q1), (XS, q1)]], taker=M)
    assert f == [
        ("s0", "sell", 1, 100, D("0.1"), 1),
        ("s0", "buy", 1, 100, D("0.1"), 2),
    ] and (p, o) == ([], [])


def test_s4_limit_exit_clamped_to_residual():
    f, p, o, r = run(
        PERP,
        [Q, Q, Q, Q, (100, 111, 99), (100, 111, 99)],
        [[(L, dict(quantity=2))], [(X, dict(quantity=2, price=110))], [(X, q1)]],
        taker=M,
    )
    assert f[1:] == [
        ("s0", "sell", 1, 100, D("0.1"), 3),
        ("s0", "sell", 1, 110, D("0.11"), 4),
    ] and (p, o) == ([], [])


def test_s4_exit_limit_after_flat_is_dropped():
    f, p, o, r = run(
        PERP,
        [Q, Q, Q, (100, 111, 99)],
        [[(L, q1)], [(X, q1), (X, dict(quantity=1, price=110))]],
        taker=M,
    )
    assert len(f) == 2 and (p, o) == ([], [])


def test_s4_exit_after_reversal_does_not_add_short():
    f, p, o, r = run(
        PERP, [Q] * 4, [[(L, q1)], [(H, dict(quantity=2)), (X, q1)]], taker=M
    )
    assert [x[1:3] for x in f] == [("buy", 1), ("sell", 2)] and p == [
        ("s0", "SHORT", 1)
    ]


def test_s4_reversal_stop_covers_residual():
    f, p, o, r = run(
        PERP,
        [Q, Q, Q, (100, 111, 99)],
        [[(L, q1)], [(H, dict(quantity=2, stop_loss=110))]],
        taker=M,
    )
    assert f[-1] == ("s0", "buy", 1, 110, D("0.11"), 3) and (p, o) == ([], [])


def test_s4_base_fee_stop_and_dust():
    f, p, o, r = run(
        SPOT,
        [Q, Q, (100, 101, 89), Q],
        [[(L, dict(quantity=1, stop_loss=90))]],
        fee="base",
    )
    assert f[-1] == ("s0", "sell", D("0.996"), 90, D("0.001992"), 2) and r == [[]]
    assert p == [("s0", "LONG", D("0.998") - D("0.996") * D("1.002"))]


def test_s4_base_fee_dust_stop_is_rejected_not_filled():
    f, p, o, r = run(
        SPOT,
        [Q, Q, Q, (100, 101, 89), Q],
        [[(L, dict(quantity=1, stop_loss=90))], [(X, dict(quantity=None))]],
        fee="base",
    )
    assert (
        len(f) == 2 and len(r[0]) == 1 and "insufficient strategy position" in r[0][0]
    )


def test_s4_base_fee_limit_exit_uses_maker_step():
    f, p, o, r = run(
        SPOT,
        [Q, Q, Q, (100, 111, 99), Q],
        [[(L, q1)], [(X, dict(quantity=None, price=110))]],
        fee="base",
    )
    assert f[-1][2:] == (D("0.997"), 110, D("0.000997"), 3) and r == [[]]


def test_s4_exit_limit_touched_on_the_closing_candle_does_not_open():
    f, p, o, r = run(
        PERP,
        [Q, Q, (100, 111, 99), Q],
        [[(L, q1)], [(X, q1), (X, dict(quantity=1, price=110))]],
        taker=M,
    )
    assert len(f) == 2 and (p, o) == ([], [])


def test_s4_plain_reversal_limit_keeps_its_size():
    f, p, o, r = run(
        PERP,
        [Q, Q, (100, 111, 99), Q],
        [[(L, q1)], [(H, dict(quantity=2, price=110))]],
        taker=M,
    )
    assert f[-1] == ("s0", "sell", 2, 110, D("0.22"), 2) and p == [("s0", "SHORT", 1)]


def test_s4_dropped_exit_releases_its_hold(order_factory):
    spec = InstrumentSpec(
        product_id=SPOT,
        exchange="binance",
        symbol="BTC/USDT",
        base="BTC",
        quote="USDT",
        quantity_step=D("0.001"),
        price_tick=D(1),
    )
    a = SimulatedAdapter(D(1000), instrument_spec=spec)

    def place(order_type, side, sid, **k):
        o = order_factory(
            product_id=SPOT,
            order_type=order_type,
            side=side,
            quantity=D(1),
            strategy_id=sid,
            **k,
        )
        if side == "sell":
            o.intent_payload = {"reduce_only": True}
        a.place_order(o)

    def bar(i):
        return Candlestick(
            product_id=SPOT,
            timeframe="1m",
            timestamp=T0 + i * DT,
            open=D(100),
            high=D(101),
            low=D(99),
            close=D(100),
            volume=D(1),
        )

    place("limit", "buy", "A", price=D(100))
    place("limit", "buy", "B", price=D(100))
    a.on_market_data(bar(1))
    place("market", "sell", "A", price=D(100))
    place("market", "sell", "A", price=D(100))
    assert len(a.on_market_data(bar(2))) == 1
    assert not a.get_matching_open_orders()
    assert [
        a.get_asset_balance("BTC", k) for k in ("total", "reserved", "available")
    ] == [1, 0, 1]

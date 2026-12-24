from decimal import Decimal as D
from types import SimpleNamespace
from typing import Any
import fluxtrade_core
import pytest
from sqlalchemy import update
from src.core.orm_models import Product
from src.core.adapters.simulated import SimulatedAdapter, create_simulated_adapter
from src.core.data_sources.memory import MemoryDataSource
from src.core.models import Candlestick, PositionSide, Signal, SignalType as S
from src.core.product_registry import InstrumentSpec
from src.core.research_backtest_runner import ResearchBacktestRunner
from src.strategies.base import BaseStrategy, StrategyRequirements
from src.validation import paper_lifecycle as paper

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


def run(pid, bars, *books, fee="quote", maker=M, taker=K, cash=10000):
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
        initial_balance=D(cash),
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


def test_s5_unfilled_parent_take_profit_leaves_existing_long():
    f, p, o, r = run(
        PERP,
        [Q] * 4,
        [[(L, q1)], [(L, dict(quantity=1, price=80, stop_loss=70, take_profit=90))]],
        taker=M,
    )
    assert len(f) == 1 and p == [("s0", "LONG", 1)]
    assert o == [
        ("s0", "buy", "LIMIT", 80, 1),
        ("s0", "sell", "STOP_LOSS", 70, 1),
        ("s0", "sell", "TAKE_PROFIT", 90, 1),
    ]


def test_s5_old_exit_limit_leaves_rebuy():
    f, p, o, r = run(
        PERP,
        [Q, Q, Q, Q, (100, 111, 99)],
        [[(L, q1)], [(X, dict(quantity=1, price=110))], [(X, q1), (L, q1)]],
        taker=M,
    )
    assert len(f) == 3 and (p, o) == ([("s0", "LONG", 1)], [])


def test_s5_new_exit_limit_closes_rebuy():
    f, p, o, r = run(
        PERP,
        [Q, Q, Q, (100, 111, 99)],
        [[(L, q1)], [(X, q1), (L, q1), (X, dict(quantity=1, price=110))]],
        taker=M,
    )
    assert f[-1] == ("s0", "sell", 1, 110, D("0.11"), 3) and (p, o) == ([], [])


def test_s5_partial_close_keeps_stop_and_other_strategy_untouched():
    f, p, o, r = run(
        PERP,
        [Q] * 4,
        [[(L, dict(quantity=2, stop_loss=90))], [(X, q1)]],
        [[(L, dict(quantity=1, stop_loss=80))]],
        [[(L, dict(quantity=1, stop_loss=70))], [(X, q1), (L, q1)]],
        taker=M,
    )
    assert o == [("s0", "sell", "STOP_LOSS", 90, 2), ("s1", "sell", "STOP_LOSS", 80, 1)]
    assert p == [("s0", "LONG", 1), ("s1", "LONG", 1), ("s2", "LONG", 1)]


def test_s5_short_rebuy_retires_old_stop():
    f, p, o, r = run(
        PERP,
        [Q, Q, Q, (100, 111, 99)],
        [
            [(H, dict(quantity=1, stop_loss=110))],
            [(XS, q1), (H, dict(quantity=1, stop_loss=130))],
        ],
        taker=M,
    )
    assert (
        len(f) == 3
        and p == [("s0", "SHORT", 1)]
        and o == [("s0", "buy", "STOP_LOSS", 130, 1)]
    )


def test_s5_reversal_retires_old_stop_keeps_new():
    f, p, o, r = run(
        PERP,
        [Q] * 4,
        [
            [(L, dict(quantity=1, stop_loss=90))],
            [(H, dict(quantity=2, stop_loss=130)), (L, dict(quantity=2, stop_loss=70))],
        ],
        taker=M,
    )
    assert p == [("s0", "LONG", 1)] and o == [("s0", "sell", "STOP_LOSS", 70, 2)]


def test_s5_dropped_entry_protection_leaves_other_long():
    books = [
        [
            (L, dict(quantity=1, price=77, take_profit=90)),
            (H, dict(quantity=1, price=102, take_profit=98)),
        ],
        [(L, q1)],
    ]
    f, p, o, r = run(PERP, [Q, (100, 103, 97), Q, Q], books, taker=M)
    assert p == [("s0", "LONG", 1)] and o == []


def _rejected_entry_keeps_first_long(bars, entry):
    f, p, o, r = run(
        SPOT, bars, [[(L, q1)], [(L, entry)]], maker=D(0), taker=D(0), cash=150
    )
    assert [x[1:4] for x in f] == [("buy", 1, 100)] and len(r[0]) == 1
    assert p == [("s0", "LONG", 1)] and o == []


@pytest.mark.parametrize(
    "bars",
    [[Q, Q, Q, (100, 101, 69), Q], [Q, Q, (100, 101, 69), Q]],
    ids=["later", "same"],
)
def test_s5_rejected_market_entry_protection_is_cancelled(bars):
    _rejected_entry_keeps_first_long(
        bars, dict(quantity=1, stop_loss=70, take_profit=200)
    )


@pytest.mark.parametrize(
    "bars",
    [[Q, Q, (100, 101, 79), (100, 121, 99), Q], [Q, Q, (100, 121, 79), Q]],
    ids=["later", "same"],
)
def test_s5_rejected_limit_entry_protection_is_cancelled(bars):
    _rejected_entry_keeps_first_long(bars, dict(quantity=1, price=80, take_profit=120))


def test_s5_unpriceable_market_entry_protection_is_cancelled():
    engine = fluxtrade_core.PyMatchingEngine(
        "1000", market_slippage_bps="10000", market_slippage_price_tick="1"
    )

    def order(order_id, side, order_type, price="0", **k):
        engine.submit_order(
            fluxtrade_core.Order(
                order_id, PERP, side, order_type, price, "1", T0, strategy_id="s0", **k
            )
        )

    def bar(i, high):
        return engine.on_candle(
            fluxtrade_core.Candlestick(
                PERP, "1m", T0 + i * DT, "100", str(high), "99", "100", "1"
            )
        )

    order("first", "SHORT", "LIMIT", price="100")
    assert [x.order_id for x in bar(1, 101)] == ["first"]
    order("entry", "SHORT", "MARKET")
    order("stop", "SHORT", "STOP_LOSS", trigger_price="110", parent_order_id="entry")
    assert bar(2, 101) == []
    assert bar(3, 111) == []
    assert [(p.side, p.quantity) for p in engine.get_positions().values()] == [
        ("SHORT", "1")
    ]


@pytest.mark.parametrize(
    "batch,closed",
    [
        ((0, 1, 2), False),
        ((1, 0, 2), False),
        ((0, 2, 1), True),
    ],
)
def test_s6_earlier_exit_limit_is_retired_by_entry_from_flat(batch, closed):
    signals = [(X, q1), (X, dict(quantity=1, price=110)), (L, q1)]
    f, p, o, _ = run(
        PERP,
        [Q, Q, Q, (100, 111, 99), Q],
        [[(L, q1)], [signals[i] for i in batch]],
        taker=M,
    )
    assert [x[3] for x in f].count(110) == int(closed)
    assert (p, o) == ([] if closed else [("s0", "LONG", 1)], [])


def _local(order_factory, config):
    a = create_simulated_adapter(config)

    def place(order_type, side, sid="A", reduce_only=True, price=D(100)):
        order = order_factory(
            product_id=PERP,
            order_type=order_type,
            side=side,
            quantity=D(1),
            price=price,
            strategy_id=sid,
        )
        if reduce_only:
            order.intent_payload = {"reduce_only": True}
        a.place_order(order)
        return order

    def bar(i, high=101):
        return a.on_market_data(
            Candlestick(
                product_id=PERP,
                timeframe="1m",
                timestamp=T0 + i * DT,
                open=D(100),
                high=D(high),
                low=D(99),
                close=D(100),
                volume=D(1),
            )
        )

    def rejected():
        return [
            (r["order"].id, r["reason"], r["timestamp"])
            for r in a.drain_order_rejections()
        ]

    return a, place, bar, rejected


LOCAL = {"mode": "simulated"}
NO_POSITION = "reduce_only_exit_without_position"


@pytest.mark.parametrize("order_type,price", [("market", 100), ("limit", 110)])
def test_s6_exit_without_position_is_rejected(order_factory, order_type, price):
    a, place, bar, rejected = _local(order_factory, LOCAL)
    order = place(order_type, "sell", price=D(price))
    assert bar(1) == []
    assert rejected() == [(order.id, NO_POSITION, T0 + DT)]
    assert a.get_open_orders() == []


def test_s6_other_strategy_fill_does_not_hide_the_rejection(order_factory):
    _, place, bar, rejected = _local(order_factory, LOCAL)
    place("market", "buy", "B", reduce_only=False)
    order = place("market", "sell")
    fills = bar(1)
    assert len(fills) == 1 and "cancelled_orders" not in fills[0]
    assert rejected() == [(order.id, NO_POSITION, T0 + DT)]


def test_s6_exit_cancelled_with_its_position_is_not_rejected(order_factory):
    _, place, bar, rejected = _local(order_factory, LOCAL)
    place("market", "buy", reduce_only=False)
    bar(1)
    resting = place("limit", "sell", price=D(110))
    place("market", "sell")
    fills = bar(2)
    assert fills[-1]["cancelled_orders"] == [resting]
    assert rejected() == []


def test_s6_resting_exit_with_position_is_not_rejected(order_factory):
    a, place, bar, rejected = _local(order_factory, LOCAL)
    place("market", "buy", reduce_only=False)
    bar(1)
    resting = place("limit", "sell", price=D(110))
    assert bar(2) == [] and rejected() == []
    assert a.get_open_orders() == [resting]


def test_s6_dropped_non_exit_order_is_not_reported(order_factory):
    a, place, bar, rejected = _local(order_factory, LOCAL)
    place("stop_loss", "sell", reduce_only=False, price=D(90))
    assert bar(1) == [] and rejected() == []
    assert a.get_matching_open_orders() == ()


def test_s6_backtest_adapter_does_not_report_dropped_exit(order_factory):
    _, place, bar, rejected = _local(order_factory, {})
    place("market", "sell")
    assert bar(1) == [] and rejected() == []
    assert run(PERP, [Q] * 3, [[(X, q1)]])[3] == [[]]


def test_s6_dropped_exit_order_ends_failed(tmp_path):
    factory = paper._session_factory(tmp_path / "s6.db", PERP, "s")
    with factory() as db:
        db.execute(update(Product).values(base_asset="BTC", quote_asset="USDT"))
        db.commit()
    adapter = create_simulated_adapter(LOCAL)
    clock = paper.BacktestClock()
    engine = paper._execution_engine(factory, adapter, clock)
    engine._position_loader = lambda s, q: SimpleNamespace(
        strategy_id=s, product_id=q, side=PositionSide.LONG, quantity=D(1)
    )
    candle = paper._candle(PERP, T0)
    clock.set_time(T0 / 1000)
    exit_signal = Signal(
        strategy_id="s",
        product_id=PERP,
        timeframe="5m",
        timestamp=T0,
        type=X,
        quantity=D(1),
    )
    order_id = engine.execute_signal(exit_signal, candle)
    assert order_id is not None
    assert engine.process_market_data(paper._candle(PERP, T0 + 5 * DT)) == []
    order = engine.order_manager.repo.get_order(order_id)
    assert order is not None and order.status == "failed"

import logging
from concurrent.futures import Future
from dataclasses import replace
from datetime import datetime, timezone
from decimal import Decimal
from threading import Event, Thread
from unittest.mock import MagicMock, Mock, patch

import pytest
from conftest import MockClock, MockExchangeAdapter
from sqlalchemy import text
from test_migrations import _publication_pg
from test_profile_bootstrap_pg_fixture import (
    CUTOVER,
    MINUTE,
    PRODUCT,
    Consumer,
    build,
    evidence,
)
from test_profile_context_enrichment import context
from test_signal_processor import DummyStrategy, make_candle

from src.core.execution import ExecutionEngine
from src.core.live_candle_application import LiveCandleApplicationService
from src.core.market_data.profiles.composite_types import CompositeProfilePoc
from src.core.market_data.profiles.decision_context import StrategyMarketDataContext
from src.core.market_data.profiles.decision_identity import (
    strategy_decision_composition,
)
from src.core.market_data.profiles.decision_input import MarketDataDecisionInput
from src.core.market_data.profiles.decision_owner import MarketDataDecisionOwner
from src.core.market_data.profiles.invalidation import (
    ProfileInvalidationStore,
)
from src.core.market_data.profiles.read_types import DailyProfileRef
from src.core.market_data.profiles.repository import ProfileRepository
from src.core.market_data.profiles.types import ProfileBin
from src.core.models import Position, PositionSide, Signal, SignalType
from src.core.orm_models import Strategy
from src.core.signal_execution_service import SignalExecutionService
from src.core.signal_processor import SignalProcessor
from src.core.strategy_registry import StrategyRegistry
from tests import test_s3_exit_persistence_pg

pytestmark = pytest.mark.integration
migrated_pg = test_s3_exit_persistence_pg.migrated_pg
QTY = Decimal(2)


class Venue(MockExchangeAdapter):
    exchange_id = "BINANCE"


class LookupFailure(RuntimeError):
    pass


def _exercise(migrated_pg, monkeypatch):
    engine, normal = migrated_pg
    with engine.begin() as conn:
        conn.execute(
            text(
                "INSERT INTO product (id, exchange_id, base_asset, quote_asset) "
                "VALUES ('BINANCE:BTCUSDT-SPOT', 'BINANCE', 'BTC', 'USDT')"
            )
        )
    original, initial_reader, _, inputs, _, _ = build(engine, True)
    monkeypatch.setattr(Consumer, "fresh_instance_for_replay", lambda _: Consumer())
    start = CUTOVER + 3 * MINUTE
    prefix = initial_reader.prepare(original, start)
    publication = _publication_pg()
    bins = (ProfileBin(0, Decimal(7), Decimal(70), 1),)
    publication = replace(
        publication,
        content=replace(publication.content, grid_id="btc_spot_usdt_10_v1", bins=bins),
        source_available_at=datetime(1970, 1, 2, tzinfo=timezone.utc),
    )
    published = ProfileRepository(normal).publish(publication)
    item = evidence(2).profiles[0]
    assert item.profile is not None
    reference = DailyProfileRef(
        published.snapshot_id, published.revision, published.content_sha256, 0, 86400000
    )
    profile = replace(
        item.profile,
        manifest=replace(item.profile.manifest, days=(reference,)),
        bins=bins,
        base_volume=Decimal(7),
        quote_volume=Decimal(70),
        aggregate_count=1,
        poc=CompositeProfilePoc(0, Decimal(0), Decimal(10)),
    )
    item = replace(item, profile=profile, decision_time_ms=start + MINUTE)
    pinned = MarketDataDecisionInput(
        prefix.plan.seed.key.decision_key(start),
        original.requirements.profile_requirements,
        start + MINUTE,
        StrategyMarketDataContext(start + MINUTE, (item,)),
    )
    inputs.pin(pinned)
    stored = inputs.get(pinned.key)
    assert stored is not None and stored.value.canonical_bytes == pinned.canonical_bytes
    application = LiveCandleApplicationService(
        environment_identity=lambda: "live", db_session_factory=normal
    )
    candle = make_candle().model_copy(
        update={"product_id": PRODUCT, "timestamp": start}
    )
    assert not application.was_applied(candle)
    invalidations = ProfileInvalidationStore(normal)
    entered, release = Event(), Event()
    checks = []

    def checker(ids):
        checks.append(ids)
        if not release.is_set():
            entered.set()
            assert release.wait(timeout=10)
            raise LookupFailure
        return invalidations.any_revoked(ids)

    cache = MagicMock()
    cache.live_requests.side_effect = AssertionError("cache")
    cache.decision_many.side_effect = AssertionError("cache")
    owner = MarketDataDecisionOwner(
        environment="live",
        execution_scope_id="deployment",
        identity_resolver=lambda s: strategy_decision_composition("deployment", s),
        cache=cache,
        input_store=inputs,
        utc_ms=lambda: start + MINUTE,
        monotonic_ms=lambda: 100,
        revoked_checker=checker,
    )
    with normal.begin() as db:
        db.add_all([Strategy(id=name, name=name) for name in ("exit21", "s")])
    venue = Venue()
    venue.positions[PRODUCT] = Position(
        strategy_id="exit21",
        product_id=PRODUCT,
        side=PositionSide.LONG,
        quantity=QTY,
        entry_price=Decimal(60),
        unrealized_pnl=Decimal(0),
    )
    clock = MockClock()
    sent = []
    issued = []

    def decide(strategy, bar, context=None):
        assert bar == candle
        if strategy is original:
            assert context is not None
            assert context.market_data.canonical_bytes == pinned.context.canonical_bytes
            kind = SignalType.LONG
        else:
            kind = SignalType.EXIT_LONG
        signal = Signal(
            strategy_id=strategy.strategy_id,
            product_id=bar.product_id,
            timeframe=bar.timeframe,
            timestamp=bar.timestamp,
            type=kind,
            quantity=QTY,
        )
        issued.append((signal.strategy_id, signal.type))
        return signal

    monkeypatch.setattr(Consumer, "on_candle", decide)
    monkeypatch.setattr(DummyStrategy, "on_candle", decide)
    registry = StrategyRegistry()
    registry.register(DummyStrategy("exit21", PRODUCT))
    registry.register(original)
    with patch("src.core.order_manager.create_redis_client"):
        execution = ExecutionEngine(
            db_session=None,
            db_session_factory=normal,
            adapter=venue,
            clock=clock,
            audit_external_orders=True,
            is_backtest=False,
        )

    service = SignalExecutionService(
        clock=clock,
        default_entry_quantity=lambda: QTY,
        check_risk=lambda signal, current_price: (True, "accepted"),
        route_authoritative_exit=lambda *args: (False, False),
        execute_signal=execution.execute_signal,
        execute_authoritative_exit_signal=Mock(),
        portfolio_id_for_sleeve=Mock(),
        audit_external_orders=lambda: True,
        db_session_factory=normal,
        event_logger=logging.getLogger(__name__),
    )
    def handle(signal, bar):
        sent.append((signal.strategy_id, signal.metadata["client_order_id"]))
        return service.process(signal, bar)

    processor = SignalProcessor(
        registry,
        execution,
        signal_handler=handle,
        strategy_context_loader=lambda s, c, _: replace(
            context(),
            strategy_id=s.strategy_id,
            product_id=c.product_id,
            timestamp=c.timestamp,
            position=None,
        ),
    )

    def apply_new(current):
        scope = owner.begin_candle(current)
        processor.on_candle(current, decision_scope=scope)
        return scope.build()

    def unexpected(bar):
        pytest.fail("unexpected prior receipt")

    def ledger():
        rows = []
        for order in venue.open_orders:
            assert type(order.quantity) is Decimal and type(order.side) is str
            assert type(order.client_order_id) is str and order.client_order_id
            rows.append(
                (
                    order.strategy_id,
                    order.product_id,
                    order.side,
                    order.quantity,
                    order.client_order_id,
                )
            )
        return rows

    pending = Future()

    def run_application():
        try:
            application.apply(
                candle, apply_new=apply_new, rebuild_applied=unexpected
            )
        except BaseException as error:
            pending.set_exception(error)
        else:
            pending.set_result(None)

    worker = Thread(target=run_application, daemon=True)
    worker.start()
    try:
        assert entered.wait(timeout=5)
        before = ledger()
        produced = issued.copy()
    finally:
        release.set()
        worker.join(timeout=10)
        assert not worker.is_alive()
    with pytest.raises(LookupFailure):
        pending.result(timeout=0)
    exit_a = ("exit21", SignalType.EXIT_LONG)
    assert produced == issued == [exit_a]
    assert checks == [(published.snapshot_id,)]
    assert not application.was_applied(candle)
    failed = ledger()
    assert all(row[2] == "sell" for row in failed)
    application.replay(
        candle,
        rewind_pending=lambda _: None,
        apply_new=apply_new,
        rebuild_applied=unexpected,
    )
    assert application.was_applied(candle)
    assert checks == [(published.snapshot_id,)] * 2
    assert issued == [exit_a, exit_a, ("s", SignalType.LONG)]
    replayed = ledger()
    apply_new(candle)
    assert sorted(name for name, _ in set(sent)) == ["exit21", "s"], sent
    a, b = dict(sent)["exit21"], dict(sent)["s"]
    assert a != b
    expected = ("exit21", PRODUCT, "sell", Decimal(2), a)
    assert failed in ([], [expected])
    recovered = [expected, ("s", PRODUCT, "buy", Decimal(2), b)]
    assert replayed == recovered
    assert ledger() == recovered
    assert before in ([], [expected])
    return len(before)


def test_failed_entry_and_replay(migrated_pg, monkeypatch):
    _exercise(migrated_pg, monkeypatch)


@pytest.mark.xfail(
    strict=True,
    raises=pytest.RaisesExc(
        AssertionError, match=r"\Abefore release exits=0 expected=1(?:\n|\Z)"
    ),
    reason="AUDIT-G-02: pending EXIT waits for another strategy’s revocation lookup",
)
def test_exit_before_lookup_release(migrated_pg, monkeypatch):
    count = _exercise(migrated_pg, monkeypatch)
    expected = 1
    assert count == expected, f"before release exits={count} expected={expected}"

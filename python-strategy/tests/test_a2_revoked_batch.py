from dataclasses import replace
from datetime import datetime, timezone
from decimal import Decimal
from unittest.mock import MagicMock

import pytest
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
from test_profile_pending_recovery_pg import terminal_counts
from test_signal_processor import make_candle

from src.core.bootstrap_hydration_reader import BootstrapHydrationReader
from src.core.live_candle_application import LiveCandleApplicationService
from src.core.market_data.profiles.composite_types import CompositeProfilePoc
from src.core.market_data.profiles.decision_context import StrategyMarketDataContext
from src.core.market_data.profiles.decision_identity import (
    strategy_decision_composition,
)
from src.core.market_data.profiles.decision_input import MarketDataDecisionInput
from src.core.market_data.profiles.decision_owner import MarketDataDecisionOwner
from src.core.market_data.profiles.invalidation import (
    ConfirmedInvalidationRequest,
    ProfileInvalidationStore,
)
from src.core.market_data.profiles.read_types import DailyProfileRef
from src.core.market_data.profiles.repository import ProfileRepository
from src.core.market_data.profiles.types import ProfileBin
from src.core.models import PositionSide, Signal, SignalType
from src.core.pending_market_replay import PendingMarketReplayService
from src.core.signal_processor import SignalProcessor
from src.core.strategy_context import PositionSnapshot
from src.core.strategy_hydration_service import StrategyHydrationService
from src.core.strategy_registry import StrategyRegistry
from tests import test_s3_exit_persistence_pg

pytestmark = pytest.mark.integration
migrated_pg = test_s3_exit_persistence_pg.migrated_pg


def _exercise(migrated_pg, monkeypatch, side, revoked):
    engine, normal = migrated_pg
    with engine.begin() as conn:
        conn.execute(
            text(
                "INSERT INTO product (id, exchange_id, base_asset, quote_asset) "
                "VALUES ('BINANCE:BTCUSDT-SPOT', 'BINANCE', 'BTC', 'USDT')"
            )
        )
    original, initial_reader, seeds, inputs, _, _ = build(engine, True)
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
    if revoked:
        invalidations.append_confirmed(
            ConfirmedInvalidationRequest(
                "revoked", published.snapshot_id, "BAD_DATA", None, "test"
            )
        )
    checker = MagicMock(wraps=invalidations.any_revoked)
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
    seen = []
    position = PositionSnapshot(side, Decimal(2), Decimal(60), None, None, Decimal(0))
    issued = {
        PositionSide.LONG: (SignalType.EXIT_LONG, SignalType.SHORT),
        PositionSide.SHORT: (SignalType.EXIT_SHORT, SignalType.LONG),
    }[side]
    callback = Consumer.on_candle

    def consume(self, bar, context=None):
        signal = callback(self, bar, context)
        if bar.timestamp != start:
            return signal
        assert context is not None
        seen.append((context.market_data.canonical_bytes, context.position))
        return [
            Signal(
                strategy_id="s",
                product_id=PRODUCT,
                timeframe="1m",
                timestamp=start,
                type=kind,
                quantity=Decimal(2),
            )
            for kind in issued
        ]

    monkeypatch.setattr(Consumer, "on_candle", consume)
    registry = StrategyRegistry()
    registry.register(original)
    handler = MagicMock(return_value=True)
    processor = SignalProcessor(
        registry,
        MagicMock(),
        signal_handler=handler,
        strategy_context_loader=lambda s, c, _: replace(
            context(),
            strategy_id=s.strategy_id,
            product_id=c.product_id,
            timestamp=c.timestamp,
            position=position,
        ),
    )
    account = MagicMock()
    account.get_position.return_value = None
    hydration = StrategyHydrationService(
        signal_processor=processor, account_service=account
    )
    hydration.hydrate_candles(
        original, prefix.candles, decision_scope_loader=prefix.decision_scope_loader
    )
    assert original.accumulator == Decimal(14593) and not seen
    reader = BootstrapHydrationReader(
        db_session_factory=normal,
        seed_store=seeds,
        application=application,
        decision_owner=owner,
        environment="live",
        identity_resolver=lambda s: strategy_decision_composition("deployment", s),
        max_seed_candles=2,
        max_recorded_candles=4,
    )
    replay = PendingMarketReplayService(
        db_session_factory=normal,
        live_candle_application=application,
        strategy_hydration=hydration,
        list_active_strategies=registry.list_active,
        publish_replacement=registry.register,
        bootstrap_hydration_reader=reader,
    )

    def apply_new(current):
        scope = owner.begin_candle(current)
        processor.on_candle(current, decision_scope=scope)
        return scope.build()

    application.apply(
        candle, apply_new=apply_new, rebuild_applied=replay.rebuild_applied
    )
    assert application.was_applied(candle)
    checker.assert_called_once_with((published.snapshot_id,))
    assert seen == [(pinned.context.canonical_bytes, position)]
    first = handler.call_args_list.copy()
    replay.replay(candle, apply_new=apply_new)
    assert handler.call_args_list == first
    assert len(seen) == 2 and seen[1] == seen[0]
    checker.assert_called_once()
    with normal() as db:
        assert terminal_counts(db, start) == (1, 1, 1)
    actual = []
    for call in first:
        signal, bar = call.args
        assert bar == candle
        assert type(signal) is Signal and type(signal.type) is SignalType
        assert type(signal.quantity) is Decimal and signal.quantity == Decimal(2)
        assert (
            signal.strategy_id,
            signal.product_id,
            signal.timeframe,
            signal.timestamp,
        ) == ("s", PRODUCT, "1m", start)
        actual.append(signal.type.value)
    return actual


@pytest.mark.xfail(
    strict=True,
    raises=pytest.RaisesExc(
        AssertionError,
        match=r"\Aexpected=\['EXIT_LONG'\] actual=\[\] count=0(?:\n|\Z)",
    ),
    reason="AUDIT-G-01: revoked pin discards EXIT_LONG with the entry",
)
def test_revoked_long(migrated_pg, monkeypatch):
    actual = _exercise(migrated_pg, monkeypatch, PositionSide.LONG, True)
    expected = ["EXIT_LONG"]
    assert actual == expected, (
        f"expected={expected} actual={actual} count={len(actual)}"
    )


@pytest.mark.xfail(
    strict=True,
    raises=pytest.RaisesExc(
        AssertionError,
        match=r"\Aexpected=\['EXIT_SHORT'\] actual=\[\] count=0(?:\n|\Z)",
    ),
    reason="AUDIT-G-01: revoked pin discards EXIT_SHORT with the entry",
)
def test_revoked_short(migrated_pg, monkeypatch):
    actual = _exercise(migrated_pg, monkeypatch, PositionSide.SHORT, True)
    expected = ["EXIT_SHORT"]
    assert actual == expected, (
        f"expected={expected} actual={actual} count={len(actual)}"
    )


def test_short_replay(migrated_pg, monkeypatch):
    actual = _exercise(migrated_pg, monkeypatch, PositionSide.SHORT, False)
    assert actual == ["EXIT_SHORT", "LONG"]


def test_long_replay(migrated_pg, monkeypatch):
    actual = _exercise(migrated_pg, monkeypatch, PositionSide.LONG, False)
    assert actual == ["EXIT_LONG", "SHORT"]

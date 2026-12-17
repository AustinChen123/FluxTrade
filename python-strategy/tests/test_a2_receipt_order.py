import os
from collections import deque
from pathlib import Path
from unittest.mock import MagicMock
from uuid import uuid4

import pytest
from alembic import command
from alembic.config import Config
from sqlalchemy import create_engine, text
from sqlalchemy.orm import sessionmaker

from src.core.database_url import build_postgres_url
from src.core.live_candle_application import LiveCandleApplicationService
from src.core.models import Candlestick
from src.core.orm_models import Candlestick as History
from src.core.pending_market_replay import PendingMarketReplayService
from src.core.signal_processor import SignalProcessor
from src.core.strategy_hydration_service import StrategyHydrationService
from src.core.strategy_registry import StrategyRegistry
from src.strategies.base import BaseStrategy, StrategyRequirements

pytestmark = pytest.mark.integration
PRODUCT = "BINANCE:BTCUSDT-SPOT"
A = 1_800_000_000_000
B = A + 60_000
C = B + 60_000


@pytest.fixture
def migrated_pg():
    if os.getenv("FLUXTRADE_RUN_POSTGRES_MIGRATION_TESTS") != "1":
        pytest.skip("requires isolated PostgreSQL")
    name = f"a224_{uuid4().hex}"
    url = build_postgres_url(
        {
            "POSTGRES_USER": os.getenv("POSTGRES_USER", "fluxtrade"),
            "POSTGRES_PASSWORD": os.getenv("POSTGRES_PASSWORD", "fluxtrade"),
            "POSTGRES_HOST": os.getenv("POSTGRES_HOST", "localhost"),
            "POSTGRES_PORT": os.getenv("POSTGRES_PORT", "5432"),
            "POSTGRES_DB": "postgres",
        }
    ).set(drivername="postgresql+psycopg2")
    admin = create_engine(url, isolation_level="AUTOCOMMIT")
    engine = create_engine(url.set(database=name))
    try:
        with admin.connect() as conn:
            conn.execute(text(f'CREATE DATABASE "{name}"'))
        try:
            cfg = Config(
                str(Path(__file__).resolve().parents[2] / "database/alembic.ini")
            )
            target = engine.url.render_as_string(hide_password=False)
            cfg.set_main_option("sqlalchemy.url", target.replace("%", "%%"))
            cfg.attributes["expected_isolated_database"] = name
            command.upgrade(cfg, "head")
            with engine.begin() as conn:
                conn.execute(
                    text(
                        "INSERT INTO product (id, exchange_id, base_asset, quote_asset) "
                        "VALUES (:id, 'BINANCE', 'BTC', 'USDT')"
                    ),
                    {"id": PRODUCT},
                )
            yield sessionmaker(engine, expire_on_commit=False)
        finally:
            engine.dispose()
            with admin.connect() as conn:
                conn.execute(text(f'DROP DATABASE "{name}" WITH (FORCE)'))
    finally:
        admin.dispose()


class Window(BaseStrategy):
    def __init__(self):
        super().__init__("receipt", PRODUCT)
        self.memory: deque[int] = deque(maxlen=2)
        self.before_c: list[tuple[int, ...]] = []

    @property
    def requirements(self):
        return StrategyRequirements(PRODUCT, "1m", 2)

    def fresh_instance_for_replay(self):
        return Window()

    def replay_configuration(self):
        return self.requirements

    def on_candle(self, candle: Candlestick, context=None):
        if candle.timestamp == C:
            self.before_c.append(tuple(self.memory))
        self.memory.append(candle.timestamp)


@pytest.fixture
def delivery(migrated_pg, candlestick_factory):
    def bar(timestamp):
        return candlestick_factory(
            product_id=PRODUCT, timeframe="1m", timestamp=timestamp
        )

    registry = StrategyRegistry()
    original = Window()
    registry.register(original)
    processor = SignalProcessor(registry, MagicMock())
    account = MagicMock()
    account.get_position.return_value = None
    hydration = StrategyHydrationService(
        signal_processor=processor, account_service=account
    )
    with migrated_pg.begin() as db:
        for timestamp in (A - 120_000, A - 60_000):
            db.add(History(**bar(timestamp).model_dump()))
        hydration.warm_up(db, original, before_timestamp=A)
    application = LiveCandleApplicationService(
        environment_identity=lambda: "live", db_session_factory=migrated_pg
    )
    replay = PendingMarketReplayService(
        db_session_factory=migrated_pg,
        live_candle_application=application,
        strategy_hydration=hydration,
        list_active_strategies=registry.list_active,
        publish_replacement=registry.register,
    )
    executions = []

    def apply_new(current):
        assert current.timestamp not in executions
        executions.append(current.timestamp)
        processor.on_candle(current)

    for timestamp in (A, B, A, C):
        candle = bar(timestamp)
        application.apply(
            candle, apply_new=apply_new, rebuild_applied=replay.rebuild_applied
        )
        assert application.was_applied(candle)
        if timestamp == B:
            assert tuple(original.memory) == (A, B)
    assert application.was_applied(bar(B))
    active = registry.get("receipt")
    assert isinstance(active, Window)
    assert len(active.before_c) == 1
    return executions, active.before_c[0]


def test_older_receipt_executes_once(delivery):
    executions, _ = delivery
    assert executions == [A, B, C]


@pytest.mark.xfail(
    strict=True,
    raises=pytest.RaisesExc(
        AssertionError,
        match=(
            r"\Aexpected=\(1800000000000, 1800000060000\) "
            r"actual=\(1799999940000, 1800000000000\) count=2(?:\n|\Z)"
        ),
    ),
    reason="AUDIT-D-07: older receipt rebuilds through A and loses B before C",
)
def test_memory_before_c(delivery):
    _, actual = delivery
    expected = (A, B)
    assert actual == expected, (
        f"expected={expected} actual={actual} count={len(actual)}"
    )

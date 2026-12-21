import os
import re
from pathlib import Path
from threading import Timer
from typing import Any
from uuid import uuid4

import pytest
import redis
from alembic import command
from alembic.config import Config
from sqlalchemy import create_engine, text
from sqlalchemy.orm import sessionmaker

from src.core import consumer
from src.core.database_url import build_postgres_url
from src.core.live_candle_application import LiveCandleApplicationService
from src.core.models import Candlestick
from src.core.orm_models import MarketDataApplication
from src.strategies.base import BaseStrategy, StrategyRequirements

pytestmark = pytest.mark.integration
PRODUCT = "BINANCE:BTCUSDT-SPOT"
A = 1_800_000_000_000


@pytest.fixture
def migrated_pg():
    if os.getenv("FLUXTRADE_RUN_POSTGRES_MIGRATION_TESTS") != "1":
        pytest.skip("requires isolated PostgreSQL")
    name = f"a237_{uuid4().hex}"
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


class LastBar(BaseStrategy):
    def __init__(self):
        super().__init__("lease", PRODUCT)
        self.last: Candlestick | None = None
        self.applied: list[int] = []
        self.rebuilt: list[int] = []

    @property
    def requirements(self):
        return StrategyRequirements(PRODUCT, "1m", 1)

    def on_candle(self, candle: Candlestick, context=None):
        self.last = candle
        self.applied.append(candle.timestamp)

    def rewind(self, candle: Candlestick):
        self.last = None

    def rebuild(self, candle: Candlestick):
        self.last = candle
        self.rebuilt.append(candle.timestamp)


@pytest.fixture(params=["after_read", "during_application"])
def takeover(request, monkeypatch, migrated_pg, candlestick_factory):
    url = os.getenv("FLUXTRADE_REDIS_INTEGRATION_URL")
    if not url:
        pytest.skip("requires isolated Redis")
    candle = candlestick_factory(product_id=PRODUCT, timeframe="1m", timestamp=A)
    group = f"a237_{uuid4().hex}"
    stream = f"stream:market:binance:{group}:1m"
    env = consumer.RuntimeEnvironment("live")
    former, survivor = LastBar(), LastBar()

    def application():
        return LiveCandleApplicationService(
            environment_identity=lambda: env.identity, db_session_factory=migrated_pg
        )

    first, second = application(), application()

    def count():
        with migrated_pg() as db:
            return db.query(MarketDataApplication).count()

    def transfer():
        assert count() == 0
        assert client.get(old._ownership_key) == old._ownership_token
        assert client.pexpire(old._ownership_key, 0)
        new._acquire_ownership()
        assert client.get(old._ownership_key) == new._ownership_token
        show_lease(old._ownership_token)

    def show_lease(token):
        client.set(old._ownership_key, token, px=old._ownership_lease_ms)

    def apply_old(model):
        former.on_candle(model)
        if request.param == "during_application":
            transfer()

    def deliver(model):
        assert model == candle
        try:
            with first.application_fence(model):
                first.apply(model, apply_new=apply_old, rebuild_applied=former.rebuild)
        finally:
            show_lease(new._ownership_token)

    def replay(model):
        assert model == candle
        second.replay(
            model,
            rewind_pending=survivor.rewind,
            apply_new=survivor.on_candle,
            rebuild_applied=survivor.rebuild,
        )

    def reader(callback):
        return consumer.DataConsumer(
            [stream],
            callback,
            runtime_environment=env,
            group_name=group,
            pending_replay_callback=callback,
            pending_claim_idle_ms=0,
        )

    client: Any = redis.Redis.from_url(
        url, decode_responses=True, socket_timeout=2, socket_connect_timeout=2
    )
    monkeypatch.setattr(consumer, "create_redis_client", lambda: client)
    old, new = reader(deliver), reader(replay)
    read = old._read_next_owned_message

    def pause_after_read(key):
        response = read(key)
        if response:
            transfer()
        return response

    if request.param == "after_read":
        monkeypatch.setattr(old, "_read_next_owned_message", pause_after_read)
    keys = stream, old._ownership_key, old._stream_registry_key
    assert client.exists(*keys) == 0
    timer = Timer(5, old.request_stop)
    try:
        old._acquire_ownership()
        old._ensure_consumer_groups([stream])
        mid = client.xadd(stream, {"json": candle.model_dump_json()})
        old.running = True
        timer.start()
        with pytest.raises(
            consumer.MarketStreamOwnershipError, match="ownership was lost"
        ):
            old._consume_loop()
        stale = count()
        pending = client.xpending_range(stream, group, "-", "+", 2)
        before = [(p["message_id"], p["consumer"]) for p in pending]
        new._ensure_no_abandoned_pending([stream])
        after = client.xpending(stream, group)["pending"]
        assert count() == 1
        assert second.was_applied(candle)
        assert survivor.last == candle
        return (stale, survivor.applied, survivor.rebuilt), (
            before,
            mid,
            old.consumer_name,
            after,
        )
    finally:
        timer.cancel()
        if timer.ident is not None:
            timer.join(timeout=2)
        client.delete(*keys)
        assert client.exists(*keys) == 0
        client.close()
        lag = consumer.CONSUMER_LAG_MS
        lag.remove(stream)
        assert all(
            sample.labels["stream_key"] != stream
            for metric in lag.collect()
            for sample in metric.samples
        )


def test_only_successor_acks(takeover):
    _, (before, mid, owner, after) = takeover
    assert before == [(mid, owner)]
    assert type(after) is int and after == 0


@pytest.mark.xfail(
    strict=True,
    raises=pytest.RaisesExc(
        AssertionError,
        match=r"\A"
        + re.escape("actual=(1, 0, 1) expected=(0, 1, 0)")
        + r"(?:\n|\Z)",
    ),
    reason="AUDIT-D-22: superseded receipt forces the successor to rebuild",
)
def test_successor_owns_receipt(takeover):
    (stale, applied, rebuilt), _ = takeover
    expected = (0, 1, 0)
    actual = stale, len(applied), len(rebuilt)
    assert applied + rebuilt == [A]
    assert actual == expected, f"actual={actual!r} expected={expected!r}"

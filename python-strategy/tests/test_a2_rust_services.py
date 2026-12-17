import os
import subprocess
from collections.abc import Iterator
from pathlib import Path
from urllib.parse import urlsplit
from uuid import uuid4

import pytest
import sqlalchemy as sa
from alembic import command
from alembic.config import Config

from src.core.database_url import build_postgres_url

pytestmark = pytest.mark.integration
ROOT = Path(__file__).resolve().parents[2]


@pytest.fixture
def service_env(name: str) -> Iterator[dict[str, str]]:
    if name.startswith("publisher::a2_account::"):
        url = os.getenv("FLUXTRADE_REDIS_INTEGRATION_URL")
        if not url:
            pytest.skip("requires isolated Redis")
        publisher_url = urlsplit(url)._replace(path="/2").geturl()
        yield dict(os.environ, DATA_PUBLISHER_TEST_REDIS_URL=publisher_url)
        return
    if os.getenv("FLUXTRADE_RUN_POSTGRES_MIGRATION_TESTS") != "1":
        pytest.skip("requires isolated PostgreSQL migration tests")
    product_case = name.startswith("historical::a2_product::")
    name = f"a2_{uuid4().hex}"
    url = build_postgres_url(dict(os.environ, POSTGRES_DB="postgres")).set(
        drivername="postgresql+psycopg2"
    )
    admin = sa.create_engine(url, isolation_level="AUTOCOMMIT")
    try:
        with admin.connect() as conn:
            conn.execute(sa.text(f'CREATE DATABASE "{name}"'))
        try:
            db = url.set(database=name)
            cfg = Config(str(ROOT / "database/alembic.ini"))
            cfg.set_main_option(
                "sqlalchemy.url",
                db.render_as_string(hide_password=False).replace("%", "%%"),
            )
            cfg.attributes["expected_isolated_database"] = name
            command.upgrade(cfg, "head")
            if product_case:
                engine = sa.create_engine(db)
                try:
                    with engine.begin() as conn:
                        conn.execute(sa.text("DELETE FROM product"))
                finally:
                    engine.dispose()
            yield dict(
                os.environ,
                POSTGRES_DB=name,
                A2_TEST_PG_URL=db.set(drivername="postgresql").render_as_string(
                    hide_password=False
                ),
            )
        finally:
            with admin.connect() as conn:
                conn.execute(sa.text(f'DROP DATABASE "{name}" WITH (FORCE)'))
    finally:
        admin.dispose()


class VenueOverwrite(AssertionError):
    pass


class SpotArchiveFailure(AssertionError):
    pass


class BackpackBaseFailure(AssertionError):
    pass


class OffGridFailure(AssertionError):
    pass


class MaskedObservation(AssertionError):
    pass


@pytest.mark.parametrize(
    "name",
    [
        "publisher::a2_account::balance_zero",
        "publisher::a2_account::position_normal",
        pytest.param(
            "publisher::a2_account::balance_venues",
            marks=pytest.mark.xfail(
                strict=True, raises=VenueOverwrite, reason="AUDIT-D-21: balance overwritten"
            ),
        ),
        pytest.param(
            "publisher::a2_account::position_venues",
            marks=pytest.mark.xfail(
                strict=True, raises=VenueOverwrite, reason="AUDIT-D-21: position overwritten"
            ),
        ),
        "historical::a2_family::futures_rest_only",
        "historical::a2_grid::same_batch_1m",
        pytest.param(
            "historical::a2_observed::same_batch_then_real",
            marks=pytest.mark.xfail(
                strict=True,
                raises=MaskedObservation,
                reason="AUDIT-E-18: synthetic gap masks later observed 1m bar",
            ),
        ),
        "historical::a2_observed::split_batches_then_real",
        "historical::a2_observed::real_zero_volume",
        "historical::a2_grid::split_batches_30m",
        pytest.param(
            "historical::a2_grid::same_batch_30m",
            marks=pytest.mark.xfail(
                strict=True,
                raises=OffGridFailure,
                reason="AUDIT-D-16: adjacent 30m bars produce 29 off-grid rows",
            ),
        ),
        "historical::a2_product::binance_btcusdt_perp",
        pytest.param(
            "historical::a2_product::backpack_btc_usdc_perp",
            marks=pytest.mark.xfail(
                strict=True,
                raises=BackpackBaseFailure,
                reason="AUDIT-D-14: Backpack base retains underscore",
            ),
        ),
        pytest.param(
            "historical::a2_family::perp_month_boundary",
            marks=pytest.mark.xfail(
                strict=True,
                raises=SpotArchiveFailure,
                reason="AUDIT-D-13: spot OHLCV persisted as PERP",
            ),
        ),
    ],
)
def test_rust_service(
    name: str, service_env: dict[str, str], request: pytest.FixtureRequest
) -> None:
    args = [
        "cargo",
        "test",
        "--no-default-features",
        "--bin",
        "rust-data-service",
        "--features",
        "a2-services",
        "--",
    ]
    if request.node.get_closest_marker("xfail"):
        args.append("--ignored")
    result = subprocess.run(
        [*args, "--exact", name],
        cwd=ROOT / "rust-data-service",
        env=service_env,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
    )
    print(result.stdout)
    assert "running 1 test" in result.stdout.splitlines()
    if result.returncode == 101 and "D-21 venue readback" in result.stdout:
        lines = result.stdout.splitlines()
        assert f"test {name} ... FAILED" in lines
        assert '  left: Some("29")' in lines
        assert ' right: Some("17")' in lines
        raise VenueOverwrite(result.stdout)
    if result.returncode == 101 and "E-18 persisted observed 1m OHLCV" in result.stdout:
        lines = result.stdout.splitlines()
        first = "(0, [101, 105, 99, 102, 17])"
        last = "(120000, [301, 305, 299, 302, 37])"
        assert f"  left: [{first}, (60000, [102, 102, 102, 102, 0]), {last}]" in lines
        assert f" right: [{first}, (60000, [201, 205, 199, 202, 27]), {last}]" in lines
        raise MaskedObservation(result.stdout)
    if result.returncode == 101 and "D-16 persisted grid" in result.stdout:
        lines = result.stdout.splitlines()
        assert f"  left: {list(range(0, 1_800_001, 60_000))}" in lines
        assert " right: [0, 1800000]" in lines
        raise OffGridFailure(result.stdout)
    if result.returncode == 101 and "D-14 Backpack product" in result.stdout:
        lines = result.stdout.splitlines()
        assert '  left: [("BACKPACK:BTC_USDC-PERP", "BACKPACK", "BTC_", "USDC")]' in lines
        assert ' right: [("BACKPACK:BTC_USDC-PERP", "BACKPACK", "BTC", "USDC")]' in lines
        raise BackpackBaseFailure(result.stdout)
    if (
        result.returncode == 101
        and "D-13 PERP archive source and persisted ms OHLCV" in result.stdout
    ):
        assert 'left: (["data.binance.vision/data/spot/' in result.stdout
        assert ", 101, 105, 99, 102, 17)" in result.stdout
        raise SpotArchiveFailure(result.stdout)
    assert result.returncode == 0
    assert f"test {name} ... ok" in result.stdout

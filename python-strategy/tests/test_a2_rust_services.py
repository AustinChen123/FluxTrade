import os
import subprocess
from collections.abc import Iterator
from pathlib import Path
from uuid import uuid4

import pytest
import sqlalchemy as sa
from alembic import command
from alembic.config import Config

from src.core.database_url import build_postgres_url

pytestmark = pytest.mark.integration
ROOT = Path(__file__).resolve().parents[2]

if os.getenv("FLUXTRADE_RUN_POSTGRES_MIGRATION_TESTS") != "1":
    pytest.skip("requires isolated PostgreSQL migration tests", allow_module_level=True)


@pytest.fixture
def migrated_pg() -> Iterator[dict[str, str]]:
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


class SpotArchiveFailure(AssertionError):
    pass


@pytest.mark.parametrize(
    "name",
    [
        "historical::a2_family::futures_rest_only",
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
    name: str, migrated_pg: dict[str, str], request: pytest.FixtureRequest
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
        env=migrated_pg,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
    )
    print(result.stdout)
    assert "running 1 test" in result.stdout.splitlines()
    if (
        result.returncode == 101
        and "D-13 PERP archive source and persisted ms OHLCV" in result.stdout
    ):
        assert 'left: (["data.binance.vision/data/spot/' in result.stdout
        assert ", 101, 105, 99, 102, 17)" in result.stdout
        raise SpotArchiveFailure(result.stdout)
    assert result.returncode == 0
    assert f"test {name} ... ok" in result.stdout

"""Diagnostic rejection on the migrated system_events table."""

from __future__ import annotations

import os

import pytest
from sqlalchemy import Engine, text
from sqlalchemy.orm import Session, sessionmaker

PG_ENABLED = os.getenv("FLUXTRADE_RUN_POSTGRES_MIGRATION_TESTS") == "1"
pytestmark = [
    pytest.mark.integration,
    pytest.mark.skipif(
        not PG_ENABLED,
        reason="set FLUXTRADE_RUN_POSTGRES_MIGRATION_TESTS=1 to use disposable PostgreSQL",
    ),
]

if PG_ENABLED:
    from tests import test_s3_exit_persistence_pg

    migrated_pg = test_s3_exit_persistence_pg.migrated_pg

MigratedPG = tuple[Engine, sessionmaker[Session]]


class NoopAdapter:
    def close(self) -> None:
        pass


@pytest.fixture
def diagnostic_pg(migrated_pg: MigratedPG) -> MigratedPG:
    engine, _ = migrated_pg
    with engine.begin() as connection:
        connection.execute(
            text(
                """CREATE FUNCTION reject_diagnostic() RETURNS trigger
                LANGUAGE plpgsql AS $$ BEGIN
                  IF NEW.payload #>> '{safe_diagnostic,raw_bits}' = '123' THEN
                    RAISE EXCEPTION 'injected diagnostic statement failure';
                  END IF;
                  RETURN NEW;
                END $$"""
            )
        )
        connection.execute(
            text(
                "CREATE TRIGGER reject_diagnostic BEFORE INSERT ON system_events "
                "FOR EACH ROW EXECUTE FUNCTION reject_diagnostic()"
            )
        )
    return migrated_pg


def test_disposable_diagnostic_schema_has_jsonb_rejection_gate(diagnostic_pg: MigratedPG) -> None:
    engine, _ = diagnostic_pg
    with engine.connect() as connection:
        table = connection.execute(
            text(
                "SELECT data_type FROM information_schema.columns "
                "WHERE table_schema = current_schema() AND table_name = 'system_events' "
                "AND column_name = 'payload'"
            )
        ).scalar_one()
    assert table == "jsonb"

"""Use an isolated PostgreSQL schema for Provider command/outbox acceptance."""

from tests.core.test_native_metadata_postgres_live import pg_database as pg_database
from tests.core.test_provider_jobs import (
    test_refresh_and_acquire_durable_commands as _exercise,
)


def test_provider_jobs_postgres(pg_database, tmp_path, monkeypatch):
    database, _, _ = pg_database
    _exercise(database, tmp_path, monkeypatch)

"""Bounded external cleanup against the explicitly configured disposable test DB."""

import json
import os
import time

import pytest
from liuxin_testing import CleanupError
from liuxin_testing.ownership import root_path
from liuxin_testing.resources import (
    cleanup_resource,
    new_postgres_schema,
    release_postgres_schema,
)


@pytest.fixture
def postgres_url():
    value = os.environ.get("LIUXIN_TEST_POSTGRES_URL")
    if not value:
        pytest.skip("Set LIUXIN_TEST_POSTGRES_URL to a disposable database")
    return value


def test_locked_schema_cleanup_is_bounded_and_retryable(postgres_url):
    driver = pytest.importorskip("psycopg2")
    schema = new_postgres_schema(create=True)
    path = (
        root_path()
        / "evidence"
        / os.environ["LIUXIN_TEST_RUN_ID"]
        / f"postgres-{schema}.json"
    )
    connection = driver.connect(postgres_url)
    try:
        with connection, connection.cursor() as cursor:
            cursor.execute(f'CREATE TABLE "{schema}".payload (v int)')
        with connection.cursor() as cursor:
            cursor.execute(f'SELECT * FROM "{schema}".payload')
        started = time.monotonic()
        with pytest.raises(CleanupError, match="pending"):
            cleanup_resource(path)
        assert time.monotonic() - started < 5
        assert path.exists()
        assert json.loads(path.read_text())["schema"] == schema
    finally:
        connection.rollback()
        connection.close()
        release_postgres_schema(schema)
    assert not path.exists()


def test_unreachable_schema_cleanup_preserves_its_record(postgres_url, monkeypatch):
    schema = new_postgres_schema(create=True)
    path = (
        root_path()
        / "evidence"
        / os.environ["LIUXIN_TEST_RUN_ID"]
        / f"postgres-{schema}.json"
    )
    try:
        with monkeypatch.context() as patch:
            patch.setenv(
                "LIUXIN_TEST_POSTGRES_URL", "postgresql://localhost:1/unavailable"
            )
            started = time.monotonic()
            with pytest.raises(CleanupError):
                cleanup_resource(path)
            assert time.monotonic() - started < 6
            assert path.exists()
    finally:
        release_postgres_schema(schema)
    assert not path.exists()

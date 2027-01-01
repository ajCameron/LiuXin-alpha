"""Look for a library's password in everything which Core says and keeps."""

from __future__ import annotations

import json
import os
import time
import traceback
from collections.abc import Iterator
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit, urlunsplit

import pytest

from LiuXin_alpha.core.factory import create_core
from tests.support.core_crash import disposable_database

SERVER = os.environ.get("LIUXIN_TEST_POSTGRES_URL", "")
SECRET = "hunter2-a-password"
pytestmark = pytest.mark.skipif(not SERVER, reason="needs LIUXIN_TEST_POSTGRES_URL")


@pytest.fixture
def address() -> Iterator[str]:
    """Make a database whose owner has a password that nothing else is called."""
    import psycopg2

    connection = psycopg2.connect(SERVER)
    connection.autocommit = True
    cursor = connection.cursor()
    cursor.execute(
        "SELECT rolsuper OR rolcreaterole FROM pg_roles WHERE rolname = current_user"
    )
    if not cursor.fetchone()[0]:
        pytest.skip("The server's user may not create others")
    role = f"liuxin_hidden_{os.getpid()}"
    try:
        with disposable_database(SERVER) as (name, url):
            cursor.execute(f"CREATE ROLE {role} LOGIN PASSWORD '{SECRET}'")
            cursor.execute(f'ALTER DATABASE "{name}" OWNER TO {role}')
            parts = urlsplit(url)
            place = parts.netloc.rpartition("@")[2]
            yield urlunsplit(parts._replace(netloc=f"{role}:{SECRET}@{place}"))
    finally:
        cursor.execute(f"DROP ROLE IF EXISTS {role}")
        connection.close()


def test_the_password_stays_where_it_is_needed(address: str, tmp_path: Path) -> None:
    """Every query is asked, and a job has to find its way to the library without it."""
    with create_core(
        db_type="PostgreSQL",
        database_metadata={"postgres_url": address, "schema": "library"},
        create=True,
        durable_job_path=str(tmp_path / "jobs.sqlite"),
        enable_maintenance=False,
    ) as core:
        created = core.command(
            "metadata.create", {"level": "work", "data": {"title": "Persuasion"}}
        )
        job = core.command("storage.recovery.recover-pending", {})
        said = [repr(created), repr(job), repr(core.database), str(core.database)]
        said.extend(repr(row) for row in core.database.get_all_rows("works"))
        finished = _finished(core)
        assert finished["state"] == "succeeded", finished
        job_id = finished["job_id"]
        for name in core._query_handlers:
            payloads: list[dict[str, Any]] = [{}, {"job_id": job_id, "timeout_s": 1}]
            for payload in payloads:
                try:
                    said.append(repr(core.query(name, payload)))
                except Exception as error:
                    said.extend(traceback.format_exception(error))
        said.extend(_tables(core))
    assert "Persuasion" in "".join(said)
    assert [text[:300] for text in said if SECRET in text] == []
    for file in tmp_path.rglob("*"):
        assert SECRET not in str(file)
        assert file.is_dir() or SECRET.encode() not in file.read_bytes()


def test_a_client_may_send_back_the_address_it_was_shown(
    address: str, tmp_path: Path
) -> None:
    """It still means this library. Another address's password would have to be kept."""
    with create_core(
        db_type="PostgreSQL",
        database_metadata={"postgres_url": address, "schema": "library"},
        create=True,
        durable_job_path=str(tmp_path / "jobs.sqlite"),
        enable_maintenance=False,
    ) as core:
        shown = core.query("database.info")["metadata"]["database_path"]
        assert shown == address.replace(SECRET, "***")
        accepted = core.command(
            "sync.store.start",
            {"sync_kwargs": {"database_path": shown, "store_id": 1, "mode": "local"}},
        )
        assert SECRET not in json.dumps(accepted)


def _finished(core: Any) -> dict[str, Any]:
    """Wait for the only job there is."""
    limit = time.monotonic() + 60
    while time.monotonic() < limit:
        for job in core.query("jobs.list", {})["jobs"]:
            if job["state"] in ("succeeded", "failed"):
                return dict(job)
        time.sleep(0.2)
    raise AssertionError("The job has not finished")


def _tables(core: Any) -> Iterator[str]:
    """Read every row of the library."""
    with core.database.macros.read_transaction() as connection:
        for table in core.database.get_tables():
            with connection.execute(f'SELECT * FROM "{table}"') as cursor:
                yield from (repr(tuple(row)) for row in cursor.fetchall())

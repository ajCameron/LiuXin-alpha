"""Run the worker gateway's own contract against live PostgreSQL.

Crashes, restarts and separate client processes are in ``test_core_crash_recovery.py``.
"""

import json
import os
from collections import Counter

import pytest

from LiuXin_alpha.core.factory import create_core
from LiuXin_alpha.databases.database_driver_plugins.PostgreSQL.connection import (
    PostgresConnectionAdapter,
)
from tests.core.test_native_metadata_postgres_live import pg_database as pg_database
from tests.core.test_worker_gateway import (
    test_cancel_at_owner_completion_rolls_back_receipt_and_book as _cancel,
)
from tests.core.test_worker_gateway import (
    test_durable_worker_writes_report_without_opening_catalogue as _report,
)
from tests.core.test_worker_gateway import (
    test_local_and_http_replay_and_claim_fencing as _fencing,
)
from tests.support.core_crash import library_template


@pytest.mark.parametrize("remote", [False, True])
def test_replay_and_claim_fencing(pg_database, tmp_path, monkeypatch, remote):
    _fencing(pg_database[0], tmp_path, monkeypatch, remote)


@pytest.mark.parametrize("boundary", ["callback", "completion"])
@pytest.mark.parametrize("remote", [False, True])
def test_cancellation_at_completion_rolls_back(
    pg_database, tmp_path, monkeypatch, remote, boundary
):
    _cancel(pg_database[0], tmp_path, monkeypatch, remote, boundary)


def test_worker_report(pg_database, tmp_path, monkeypatch):
    _report(pg_database[0], tmp_path, monkeypatch)


def test_one_book_checks_the_schema_a_bounded_number_of_times(tmp_path, monkeypatch):
    """Each check opens a connection. Thousands per book held Core for most of a minute."""
    if not os.environ.get("LIUXIN_TEST_POSTGRES_URL"):
        pytest.skip("LIUXIN_TEST_POSTGRES_URL is not configured.")
    checks = Counter()
    execute = PostgresConnectionAdapter.execute

    def counted(connection, sql, *args, **kwargs):
        checks["schema"] += "as schema_fingerprint" in sql.lower()
        return execute(connection, sql, *args, **kwargs)

    with library_template("PostgreSQL", tmp_path, 3) as library:
        books = len(json.loads(library.plan.read_text())["books"])
        with create_core(**library.options(start_jobs=False)) as runtime:
            runtime.query("metadata.search", {})
            monkeypatch.setattr(PostgresConnectionAdapter, "execute", counted)
            result = runtime.command(
                "ingest.metadata.apply", {"plan_path": str(library.plan)}
            )
        assert result["summary"]["outcomes"] == {"created": books}
        # 15 to 26 per book when written, and not one per row.
        assert 0 < checks["schema"] <= 40 * books, checks

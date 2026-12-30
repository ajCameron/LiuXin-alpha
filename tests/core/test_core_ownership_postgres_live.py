"""Live PostgreSQL lifetime fencing and automatic client attachment."""

import os
from contextlib import closing

import pytest
from liuxin_testing.resources import new_postgres_schema

from LiuXin_alpha.core.factory import create_core
from LiuXin_alpha.core.owner_host import connect_or_start
from LiuXin_alpha.core.ownership import (
    CatalogueOwnedError,
    CatalogueOwnership,
    CatalogueOwnershipLost,
)
from LiuXin_alpha.databases.database_driver_plugins.PostgreSQL.connection import (
    connect_postgres,
)
from tests.core.test_native_metadata_completion import result


@pytest.fixture
def target():
    url = os.environ.get("LIUXIN_TEST_POSTGRES_URL")
    if not url:
        pytest.skip(
            "LIUXIN_TEST_POSTGRES_URL is required for live ownership acceptance"
        )
    metadata = {"postgres_url": url, "schema": new_postgres_schema()}
    yield {"db_type": "PostgreSQL", "database_metadata": metadata}
    with closing(connect_postgres(metadata, prompt_for_password=False)) as raw:
        with raw, raw.cursor() as cursor:
            cursor.execute('DROP SCHEMA IF EXISTS "' + metadata["schema"] + '" CASCADE')


def test_connection_fences_survive_control_connection_loss(target):
    owner = CatalogueOwnership(**target)
    connection = owner.fence_postgres_connection(
        connect_postgres(target["database_metadata"], prompt_for_password=False)
    )
    try:
        with pytest.raises(CatalogueOwnedError):
            CatalogueOwnership(**target)
        owner._handle.close()
        with pytest.raises(CatalogueOwnershipLost):
            owner.check()
        # An issued connection can still be completing a write: takeover waits.
        with pytest.raises(CatalogueOwnedError):
            CatalogueOwnership(**target)
        connection.close()
        with CatalogueOwnership(**target):
            pass
    finally:
        connection.close()
        owner.close()


def test_postgres_core_rejects_second_owner_and_reopens(target):
    options = {
        **target,
        "enable_storage_manager": False,
        "enable_maintenance": False,
        "repair_bootstrap_rows": False,
        "cache_type": "schema_backed",
    }
    with create_core(**options, create=True) as runtime:
        with pytest.raises(CatalogueOwnedError):
            create_core(**options)
        result(runtime, "metadata.create", data={"title": "Committed"})
    with create_core(**options) as runtime:
        assert runtime.query("metadata.search", {})["total_count"] == 1


def test_postgres_auto_attach_and_option_conflicts(target, tmp_path, monkeypatch):
    monkeypatch.setenv("LIUXIN_CORE_RUNTIME_DIR", str(tmp_path / "discovery"))
    options = {
        **target,
        "enable_storage_manager": False,
        "enable_maintenance": False,
        "repair_bootstrap_rows": False,
        "cache_type": "schema_backed",
    }
    first = connect_or_start(**options, create=True)
    second = None
    try:
        second = connect_or_start(**options, create=False)
        assert (
            first.query("owner.info")["instance"]
            == second.query("owner.info")["instance"]
        )
        result(first, "metadata.create", data={"title": "Two clients"})
        assert second.query("metadata.search", {})["total_count"] == 1
        first.command("shutdown", {})
    finally:
        for client in (second, first):
            if client is not None:
                try:
                    client.command("shutdown", {})
                except Exception:
                    pass
                client.close()

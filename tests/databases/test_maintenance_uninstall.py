"""Remove plugins whose code may be gone, without disturbing anything else."""

import pytest

from LiuXin_alpha.databases.db_types.maintenance_types import MaintenanceMode
from LiuXin_alpha.databases.maintenance import uninstall
from LiuXin_alpha.databases.maintenance.projection_sql import put_projection
from LiuXin_alpha.databases.maintenance.rebuild import RebuildDefinition, rebuild_page
from LiuXin_alpha.databases.maintenance.runtime import MaintenanceFailure
from tests.databases.test_maintenance_runtime import Projection
from tests.databases.test_maintenance_runtime import runtime_factory as runtime_factory


class Lazy(Projection):
    name = "lazy"
    mode = MaintenanceMode.LAZY


class Dependent(Lazy):
    name = "dependent"
    dependencies = ("projection",)


class Wide(Lazy):
    name = "wide"
    tables = ("works", "expression_work_links")


def _write(runtime, value):
    with runtime.unit() as connection:
        connection.execute("INSERT INTO works VALUES (?,?)", (value, f"work {value}"))


def _link(runtime, value):
    with runtime.unit() as connection:
        connection.execute(
            "INSERT INTO expression_work_links VALUES (?,?,?)", (value, value, value)
        )


def _count(runtime, table):
    with runtime.unit() as connection, runtime._internal():
        return connection.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0]


def _capture_triggers(runtime):
    """List the source tables that still carry one of the runtime's triggers."""
    sql = (
        "SELECT DISTINCT c.relname FROM pg_trigger t "
        "JOIN pg_class c ON c.oid=t.tgrelid "
        "JOIN pg_namespace n ON n.oid=c.relnamespace "
        "WHERE n.nspname=? AND t.tgname LIKE 'liuxin_m_%' ORDER BY 1"
        if runtime.schema
        else "SELECT DISTINCT tbl_name FROM sqlite_master "
        "WHERE type='trigger' AND name LIKE 'liuxin_m_%' ORDER BY 1"
    )
    with runtime.unit() as connection, runtime._internal():
        found = connection.execute(sql, (runtime.schema,) if runtime.schema else ())
        return [row[0] for row in found.fetchall()]


@pytest.mark.parametrize("paused", [False, True])
def test_missing_prompt_plugin_can_be_removed_and_writes_resume(
    runtime_factory, paused
):
    installed = runtime_factory([Projection()])
    installed.install()
    _write(installed, 1)
    bare = runtime_factory([])
    if paused:
        bare.set_enabled("projection", False)
    with pytest.raises(Exception, match="prompt maintenance is unavailable"):
        _write(bare, 2)

    preview = bare.uninstall("projection")
    assert preview["dry_run"] and preview["mode"] == "prompt"
    assert preview["enabled"] is not paused
    assert preview["uncaptured_tables"] == ["works"]
    with pytest.raises(Exception, match="prompt maintenance is unavailable"):
        _write(bare, 2)

    result = bare.uninstall(
        "projection",
        expected_definition=preview["expected_definition"],
        dry_run=False,
    )
    assert result == {**preview, "dry_run": False}
    _write(bare, 2)
    assert bare.status()["plugins"] == []
    assert _capture_triggers(bare) == []
    assert _count(bare, "works") == 2
    # The plugin's own table belongs to it, so removal leaves the row alone.
    assert _count(bare, "effects") == 1


def test_removal_discards_only_this_plugins_records(runtime_factory):
    runtime = runtime_factory([Lazy(), Wide()])
    runtime.install()
    _write(runtime, 1)
    _link(runtime, 1)
    with runtime.unit() as connection, runtime._internal():
        for name in ("lazy", "wide"):
            put_projection(connection, name, "1", "{}", 1)
    for name in ("lazy", "wide"):
        rebuild_page(runtime, RebuildDefinition(name, "1", "works", (name,)))

    preview = runtime.uninstall("wide")
    assert preview["tables"] == ["expression_work_links", "works"]
    assert preview["uncaptured_tables"] == ["expression_work_links"]
    assert preview["discarded_pending"] == 3
    assert preview["discarded_rebuilds"] == ["wide"]
    runtime.uninstall("wide", dry_run=False)

    status = runtime.status()
    assert [row["plugin_id"] for row in status["plugins"]] == ["lazy"]
    assert {row["plugin_id"] for row in status["pending"]} == {"lazy"}
    assert [row["name"] for row in status["rebuilds"]] == ["lazy"]
    assert _capture_triggers(runtime) == ["works"]
    pending = len(status["pending"])
    _write(runtime, 2)
    _link(runtime, 2)
    assert len(runtime.status()["pending"]) == pending + 1


def test_removal_refuses_dependents_unknown_plugins_and_stale_previews(
    runtime_factory,
):
    runtime = runtime_factory([Projection(), Dependent()])
    with pytest.raises(ValueError, match="not installed in this catalogue"):
        runtime.uninstall("projection")
    runtime.install()
    assert runtime.uninstall("projection")["blockers"] == [
        "Uninstall the dependent plugin first: dependent"
    ]
    with pytest.raises(MaintenanceFailure, match="dependent plugin first"):
        runtime.uninstall("projection", dry_run=False)
    with pytest.raises(MaintenanceFailure, match="changed since preview"):
        runtime.uninstall("dependent", expected_definition="stale", dry_run=False)
    with pytest.raises(ValueError, match="plugin is not installed: absent"):
        runtime.uninstall("absent", dry_run=False)
    with pytest.raises(ValueError, match="dry_run"):
        runtime.uninstall("dependent", dry_run=0)
    assert len(runtime.status()["plugins"]) == 2

    runtime.uninstall("dependent", dry_run=False)
    runtime.uninstall("projection", dry_run=False)
    assert runtime.status()["plugins"] == []


def test_failed_removal_changes_nothing(runtime_factory, monkeypatch):
    runtime = runtime_factory([Projection()])
    runtime.install()
    _write(runtime, 1)
    before = runtime.status()

    def fail(*args, **kwargs):
        raise RuntimeError("interrupted")

    monkeypatch.setattr(uninstall, "remove_capture", fail)
    with pytest.raises(RuntimeError, match="interrupted"):
        runtime.uninstall("projection", dry_run=False)
    assert runtime.status() == before
    assert _capture_triggers(runtime) == ["works"]
    _write(runtime, 2)
    assert _count(runtime, "effects") == 2


def test_queued_job_is_harmless_and_reinstall_starts_afresh(runtime_factory):
    runtime = runtime_factory([Lazy()])
    runtime.install()
    _write(runtime, 1)
    [queued] = runtime.status()["pending"]
    runtime.uninstall("lazy", dry_run=False)

    job = {"expected_version": "1", "job_run_id": 7, "job_ledger_uuid": "ledger"}
    assert runtime.deliver("lazy", [queued["obligation_id"]], **job) == {"handled": 0}
    _write(runtime, 2)
    assert _count(runtime, "effects") == 0

    runtime.install()
    assert runtime.status()["pending"] == []
    _write(runtime, 3)
    [fresh] = runtime.status()["pending"]
    # A reused identity would let the old job act on the new obligation.
    assert fresh["obligation_id"] > queued["obligation_id"]
    runtime.deliver("lazy", [fresh["obligation_id"]])
    assert _count(runtime, "effects") == 1

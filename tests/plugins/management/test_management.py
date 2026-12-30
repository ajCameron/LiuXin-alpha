"""Passive inventory, scope isolation and durable desired-state recovery."""

import contextlib
import json

import pytest

from LiuXin_alpha.plugins.management.models import (
    PluginDescription,
    PluginManagementError,
)
from LiuXin_alpha.plugins.management.policy import PluginPolicy
from LiuXin_alpha.plugins.management.service import PluginManager


def configure(
    manager, *, source="books", previous=None, root="/source", command="create"
):
    return manager.change(
        "configure",
        {
            "id": "source:" + source,
            "plugin": "example",
            "options": {"root": root},
            "expected_revision": previous,
        },
        command,
    )


def test_listing_is_passive_and_does_not_create_state(manager, monkeypatch):
    from LiuXin_alpha.plugins import loading

    monkeypatch.setattr(
        loading, "build_plugins", lambda *a, **k: pytest.fail("initialized plugins")
    )
    rows = manager.list()
    assert not manager.directory.exists()
    item = next(item for item in rows if item.id == "provider:example")
    assert item.available is None and item.runtime_state == "unknown"
    assert item.parent_id == "distribution:example-package"
    assert {item.family for item in rows} >= {
        "provider",
        "database",
        "storage",
        "utility",
        "application",
    }


def test_duplicate_provider_is_visible_and_cannot_configure(manager, installed):
    installed["liuxin.providers"].append(installed["liuxin.providers"][0])
    item = manager.describe("provider:example")
    assert item.available is False and "Duplicate" in item.reason
    with pytest.raises(PluginManagementError, match="ambiguous"):
        configure(manager)


def test_missing_package_keeps_source_visible(manager, installed):
    configure(manager)
    configure(manager, source="second", command="second")
    installed["liuxin.providers"].clear()
    assert manager.describe("provider:example").installed is False
    assert manager.describe("source:books").available is False
    assert manager.describe("source:second").available is False


def test_uninstalled_contribution_retains_visible_policy(manager, installed):
    manager.change("disable", {"id": "provider:example"}, "disable")
    installed["liuxin.providers"].clear()
    item = manager.describe("provider:example")
    assert not item.installed and not item.enabled


def test_damaged_source_does_not_hide_other_inventory(manager):
    configure(manager)
    config = manager.sources.get("books")
    path = (
        manager.sources.directory / "books/configurations" / (config.revision + ".json")
    )
    value = json.loads(path.read_text())
    value["options"]["root"] = "/tampered"
    path.write_text(json.dumps(value))
    assert manager.describe("source:books").available is False
    assert manager.describe("provider:example").installed


def test_two_instances_and_contribution_override(manager):
    configure(manager)
    configure(manager, source="other", command="create-other")
    manager.change("disable", {"id": "source:books"}, "disable-one")
    assert manager.policy.reason("example", "books")
    assert manager.policy.reason("example", "other") is None
    manager.change("disable", {"id": "provider:example"}, "disable-all")
    manager.change("enable", {"id": "source:books"}, "enable-one")
    assert manager.describe("source:books").enabled is False
    assert PluginPolicy(manager.policy.path).reason("example", "other")
    manager.change("enable", {"id": "provider:example"}, "enable-all")
    assert manager.describe("source:books").enabled is True


def test_policy_replay_does_not_undo_later_change_and_cas(manager):
    payload = {"id": "provider:example", "expected_revision": 0}
    first = manager.change("disable", payload, "first")
    manager.change(
        "enable", {"id": "provider:example", "expected_revision": 1}, "second"
    )
    replay = manager.change("disable", payload, "first")
    assert replay == {**first, "replayed": True}
    assert manager.policy.reason("example") is None
    with pytest.raises(PluginManagementError, match="revision changed"):
        manager.change("disable", payload, "third")
    with pytest.raises(PluginManagementError, match="different input"):
        manager.change("enable", payload, "first")


def test_empty_policy_file_is_readable_during_first_initialization(tmp_path):
    path = tmp_path / "policy.sqlite"
    path.touch()
    policy = PluginPolicy(path)
    assert policy.states() == {}
    assert policy.outcome("not-yet-created") is None


def test_new_policy_file_has_private_permissions(manager):
    import os
    import stat

    manager.change("disable", {"id": "provider:example"}, "private")
    if os.name == "posix":
        assert stat.S_IMODE(manager.policy.path.stat().st_mode) == 0o600


@pytest.mark.parametrize("table", ["policy", "commands"])
def test_partial_policy_loss_fails_closed(manager, table):
    import sqlite3

    manager.change("disable", {"id": "provider:example"}, "disable")
    with (
        contextlib.closing(sqlite3.connect(manager.policy.path)) as connection,
        connection,
    ):
        connection.execute("DROP TABLE " + table)
    with pytest.raises(PluginManagementError, match="incomplete"):
        manager.policy.require("example")
    with pytest.raises(PluginManagementError, match="incomplete"):
        manager.change("enable", {"id": "provider:example"}, "enable")


def test_config_cas_pinned_revision_and_historical_replay(manager):
    first = configure(manager)
    old = manager.sources.get("books")
    second = configure(
        manager, previous=first["revision"], root="/other", command="second"
    )
    assert old.options == manager.sources.get("books", old.revision).options
    assert manager.sources.get("books").options["root"] == "/other"
    assert configure(manager)["replayed"]
    assert manager.sources.get("books").revision == second["revision"]
    with pytest.raises(PluginManagementError, match="revision changed"):
        configure(manager, previous=first["revision"], command="stale")


def test_crash_after_publication_resumes_same_command(manager, monkeypatch):
    original = manager.sources.configure

    def crash(*args, **kwargs):
        original(*args, **kwargs)
        raise KeyboardInterrupt()

    monkeypatch.setattr(manager.sources, "configure", crash)
    with pytest.raises(KeyboardInterrupt):
        configure(manager)
    assert manager.policy.outcome("create")["state"] == "pending"
    with pytest.raises(PluginManagementError, match="pending command"):
        configure(manager, command="competing")
    fresh = PluginManager(manager.directory)
    result = configure(fresh)
    assert result["state"] == "succeeded"
    assert fresh.sources.get("books").revision == result["revision"]


def test_crash_before_publication_and_conflicting_external_edit(manager, monkeypatch):
    monkeypatch.setattr(
        manager.sources,
        "configure",
        lambda *a, **k: (_ for _ in ()).throw(KeyboardInterrupt()),
    )
    with pytest.raises(KeyboardInterrupt):
        configure(manager)
    fresh = PluginManager(manager.directory)
    fresh.sources.configure("books", "example", {"root": "/external"})
    with pytest.raises(PluginManagementError, match="interrupted"):
        configure(fresh)
    assert fresh.sources.get("books").options["root"] == "/external"
    assert fresh.policy.outcome("create")["state"] == "failed"
    current = fresh.sources.get("books").revision
    assert (
        configure(fresh, previous=current, root="/reviewed", command="reviewed")[
            "state"
        ]
        == "succeeded"
    )


@pytest.mark.parametrize(
    "options",
    [
        {},
        {"root": 2},
        {"root": "/x", "unknown": 1},
        {"root": "/x", "api_key": "never-print-this"},
        {"root": "/x", "x": float("nan")},
    ],
)
def test_validation_has_no_effects_or_secret_echo(manager, options):
    with pytest.raises(PluginManagementError) as error:
        manager.validate("source:books", plugin="example", options=options)
    assert "never-print-this" not in str(error.value)
    assert not manager.directory.exists()


def test_environment_references_are_not_resolved_in_reads(
    manager, installed, monkeypatch, tmp_path
):
    path = tmp_path / "example/descriptor.json"
    spec = json.loads(path.read_text())
    spec["fields"]["api_key_env"] = {"type": "string", "secret_reference": True}
    path.write_text(json.dumps(spec))
    monkeypatch.setenv("MY_API_KEY", "never-print-this")
    manager.change(
        "configure",
        {
            "id": "source:books",
            "plugin": "example",
            "options": {"root": "/x", "api_key_env": "MY_API_KEY"},
            "expected_revision": None,
        },
        "create",
    )
    shown = manager.configuration("source:books")
    assert shown["options"]["api_key_env"] == "MY_API_KEY"
    assert "never-print-this" not in json.dumps(shown)


def test_registered_families_remain_diagnostic(manager):
    manager.registered = lambda: (
        PluginDescription(
            "maintenance:test",
            "test",
            "maintenance",
            scope="library",
            runtime_state="registered",
        ),
        PluginDescription(
            "terminal:test",
            "test",
            "terminal",
            scope="session",
            runtime_state="registered",
        ),
    )
    assert manager.describe("terminal:test").runtime_state == "registered"
    with pytest.raises(PluginManagementError, match="diagnostic"):
        manager.change("disable", {"id": "maintenance:test"}, "disable")


def test_legacy_scope_cannot_be_redirected(manager, monkeypatch):
    from LiuXin_alpha.plugins.management import inventory

    monkeypatch.setattr(
        inventory,
        "application",
        lambda: [
            PluginDescription(
                "application:test",
                "test",
                "application",
                scope="process",
                actions=("enable", "disable", "configure"),
            )
        ],
    )
    monkeypatch.setattr(manager, "_legacy_scope_matches", lambda: False)
    with pytest.raises(PluginManagementError, match="diagnostic"):
        manager.change("disable", {"id": "application:test"}, "disable")


def test_unmanifested_zip_is_visible_without_loading(manager, monkeypatch, tmp_path):
    from zipfile import ZipFile

    from LiuXin_alpha.plugins import configuration

    path = tmp_path / "old.zip"
    with ZipFile(path, "w") as archive:
        archive.writestr("__init__.py", "raise AssertionError('must not load')")
    monkeypatch.setattr(
        configuration,
        "config",
        {
            "plugins": {"old": str(path)},
            "enabled_plugins": set(),
            "disabled_plugins": set(),
        },
    )
    monkeypatch.setattr(manager, "_legacy_scope_matches", lambda: True)
    item = manager.describe("application:old")
    assert "limited" in item.reason and "disable" not in item.actions

"""Availability describes observed failures and explicitly unsupported families."""

import json
from dataclasses import asdict

from LiuXin_alpha_plugins import availability


def test_import_failure_is_visible_without_initializing_provider(manager, monkeypatch):
    from LiuXin_alpha.file_formats import plugin_runtime

    monkeypatch.setattr(plugin_runtime, "_initialized_plugins", [])
    monkeypatch.setattr(availability, "_observations", {})
    availability.import_failed(
        "LiuXin_alpha.metadata.web_sources.amazon.Amazon",
        ImportError("a sensitive dependency path"),
    )
    row = manager.describe("application:Amazon.com")
    assert row.available is False
    assert row.runtime_state == "import_failed"
    assert row.observations[0].error_type == "ImportError"
    assert "sensitive" not in json.dumps(asdict(row))
    assert row.support_status == "compatibility"


def test_retired_and_missing_families_have_no_enable_or_configuration_actions(manager):
    rows = {row.id: row for row in manager.list()}
    for name, status in (
        ("device-drivers", "unavailable"),
        ("catalog-exporters", "unavailable"),
        ("folder-store-driver", "retired"),
        ("abstract-plugin-api", "retired"),
        ("database-trigger", "retired"),
    ):
        row = rows["legacy:" + name]
        assert row.support_status == status
        assert row.available is False
        assert row.actions == ()
        assert row.reason


def test_cleanup_failure_does_not_mark_replacement_unavailable(manager, monkeypatch):
    from LiuXin_alpha.file_formats import plugin_runtime
    from LiuXin_alpha.plugins.base import Plugin

    class Current(Plugin):
        name = "Amazon.com"

    monkeypatch.setattr(availability, "_observations", {})
    monkeypatch.setattr(plugin_runtime, "_initialized_plugins", [Current(None)])
    availability.observe("application:Amazon.com", "initialization", "initialized")
    availability.observe(
        "application:Amazon.com",
        "shutdown",
        "shutdown_failed",
        error=OSError("private resource"),
    )
    row = manager.describe("application:Amazon.com")
    assert row.available is True
    assert row.runtime_state == "initialized"
    assert "A superseded plugin instance failed to shut down" in row.reason
    assert {item.phase for item in row.observations} == {"initialization", "shutdown"}


def test_observations_are_bounded_and_replace_each_phase(monkeypatch):
    monkeypatch.setattr(availability, "_observations", {})
    for index in range(4100):
        availability.observe(str(index), "initialization", "initialized")
    assert len(availability.observations()) == 4096
    availability.observe(
        "4099", "initialization", "initialization_failed", error=ValueError()
    )
    assert len(availability.observations()) == 4096
    assert availability.observations()[-1].error_type == "ValueError"

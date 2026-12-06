"""Passive package manifests and extension point ownership across distributions."""

import json
from importlib import metadata
from pathlib import PurePosixPath
from types import SimpleNamespace

import pytest
from liuxin_alpha_plugins.registry import PluginRegistry
from liuxin_alpha_plugins.registry.extensions import (
    GROUP,
    ExtensionPoint,
    discover_extensions,
)

ROOT = ExtensionPoint("test.commands", "test.command.v1")


def declaration(name="example", *, point=ROOT.id, contract=ROOT.contract, provides=()):
    return {
        "id": name,
        "point": point,
        "contract": contract,
        "data": {},
        "provides": list(provides),
    }


def install_manifest(tmp_path, monkeypatch, specs, *, name="example-package", raw=None):
    """Supply distribution metadata without putting any Python package on sys.path."""
    path = tmp_path / "example" / "extensions.json"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(
        raw if raw is not None else json.dumps({"version": 1, "contributions": specs})
    )
    dist = SimpleNamespace(
        metadata={"Name": name},
        version="1.0",
        files=[PurePosixPath("example/extensions.json")],
        locate_file=lambda path: tmp_path / str(path),
    )
    entry = SimpleNamespace(
        name="commands",
        value="example:extensions.json",
        dist=dist,
        load=lambda: pytest.fail("Loaded a manifest as Python"),
    )
    monkeypatch.setattr(
        metadata, "entry_points", lambda *, group: (entry,) if group == GROUP else ()
    )
    return entry


def capture():
    return PluginRegistry((discover_extensions,)).refresh()


def test_management_shares_policy_and_retains_removed_extension(tmp_path, monkeypatch):
    from LiuXin_alpha.plugins.management.service import PluginManager

    install_manifest(tmp_path, monkeypatch, [declaration()])
    manager = PluginManager(tmp_path / "components")
    try:
        row = manager.list(family="extension")[0]
        assert row.enabled is True
        receipt = manager.change(
            "disable", {"id": row.id, "expected_revision": 0}, "disable-extension"
        )
        assert receipt["enabled"] is False
        assert manager.describe(row.id).enabled is False
        assert (
            manager.change(
                "disable", {"id": row.id, "expected_revision": 0}, "disable-extension"
            )["replayed"]
            is True
        )
        monkeypatch.setattr(metadata, "entry_points", lambda **kw: ())
        retained = manager.describe(row.id)
        assert (
            retained.family == "extension"
            and not retained.installed
            and not retained.enabled
        )
    finally:
        manager.close()

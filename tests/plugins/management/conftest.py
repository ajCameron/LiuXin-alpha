"""Installed metadata doubles that cannot execute entry points."""

import json
from pathlib import Path, PurePosixPath
from types import SimpleNamespace

import pytest


@pytest.fixture
def installed(monkeypatch, tmp_path):
    from importlib import metadata

    from LiuXin_alpha.plugins.management import schema

    root = Path(__file__).resolve().parents[3]
    descriptor = root / "src/LiuXin_alpha/plugins/management/local_files.json"
    # conftest is under tests/plugins/management; parents[3] is repository root.
    value = json.loads(descriptor.read_text())
    value["name"] = "example"
    manifest = tmp_path / "example" / "descriptor.json"
    manifest.parent.mkdir()
    manifest.write_text(json.dumps(value))
    dist = SimpleNamespace(
        metadata={"Name": "example-package"},
        version="1.2.3",
        files=[PurePosixPath("example/descriptor.json")],
        locate_file=lambda path: tmp_path / str(path),
    )

    def forbidden():
        raise AssertionError("Passive discovery loaded plugin code")

    provider = SimpleNamespace(
        name="example", value="example.plugin:plugin", dist=dist, load=forbidden
    )
    description = SimpleNamespace(
        name="example", value="example:descriptor.json", dist=dist, load=forbidden
    )
    entries = {"liuxin.providers": [provider], schema.GROUP: [description]}
    monkeypatch.setattr(
        metadata, "entry_points", lambda *, group: entries.get(group, [])
    )
    return entries


@pytest.fixture
def manager(tmp_path, installed):
    from LiuXin_alpha.plugins.management.service import PluginManager

    return PluginManager(tmp_path / "components")

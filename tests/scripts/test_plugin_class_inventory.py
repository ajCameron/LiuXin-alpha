"""Exercise class discovery and drift detection using disposable source trees."""

from __future__ import annotations

import copy
import json
import sys
from pathlib import Path

import pytest

from scripts import check_plugin_class_inventory as inventory


def write(path: Path, text: str) -> None:
    """
    Write a source fixture without importing it.


    :param path: Fixture destination, including its parent directories.
    :param text: UTF-8 Python source or JSON content.
    :return: ``None``.
    """
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8")


@pytest.fixture
def source_trees(tmp_path: Path, monkeypatch):
    """Supply isolated host/SDK packages with a transitive compatibility alias."""
    monkeypatch.setattr(inventory, "EXPLICIT", set())
    monkeypatch.setattr(inventory, "SUPPORT_MODULES", set())
    host, sdk = tmp_path / "host", tmp_path / "sdk"
    write(host / "src/LiuXin_alpha/__init__.py", "")
    write(sdk / "src/LiuXin_alpha_plugins/__init__.py", "")
    write(sdk / "src/LiuXin_alpha_plugins/api/coverage.json", '{"bindings": []}')
    write(
        sdk / "src/LiuXin_alpha_plugins/base.py",
        "class Plugin:\n    def run(self): pass\n",
    )
    write(
        host / "src/LiuXin_alpha/compat.py",
        "from LiuXin_alpha_plugins.base import Plugin as OldPlugin\n",
    )
    write(
        host / "src/LiuXin_alpha/example.py",
        (
            "from .compat import OldPlugin as Parent\n"
            'raise RuntimeError("Source must never be imported")\n'
            "class Custom(Parent):\n    pass\n"
            "class Derived(Custom):\n    pass\n"
            "def helper():\n    class LocalPlugin: pass\n"
        ),
    )
    return host, sdk


def reviewed(actual):
    """Turn fixture facts into explicit decisions for testing drift detection."""
    return {
        "schema_version": 1,
        "sdk_revision": "a" * 40,
        "classes": [
            {
                "id": key,
                **{field: row[field] for field in inventory.FACTS},
                "family": "Fixture",
                "role": "extension-base",
                "status": "host-owned",
                "reason": "Fixture decision.",
                "next_action": "Retain fixture ownership.",
                "sdk_targets": [],
                "evidence": [row["repository"] + ":" + row["source"]],
            }
            for key, row in actual.items()
        ],
    }


def test_discovery_follows_aliases_and_descendants_without_importing(source_trees):
    """Find an innocuously named subclass and avoid function-local classes."""
    host, sdk = source_trees
    actual = inventory.collect(host, sdk)
    assert "LiuXin_alpha.example.Custom" in actual
    assert "LiuXin_alpha.example.Derived" in actual
    assert not any("LocalPlugin" in key for key in actual)
    assert actual["LiuXin_alpha_plugins.base.Plugin"]["host_aliases"] == [
        "LiuXin_alpha.compat.OldPlugin",
        "LiuXin_alpha.example.Parent",
    ]
    assert inventory.audit(reviewed(actual), actual, host, sdk) == []


def test_new_base_in_an_unlisted_module_requires_review(source_trees):
    """Catch a new contract without requiring a family-inventory edit first."""
    host, sdk = source_trees
    baseline = reviewed(inventory.collect(host, sdk))
    write(
        host / "src/LiuXin_alpha/unlisted.py",
        "from abc import ABC\nclass Novel(ABC): pass\n",
    )
    errors = inventory.audit(baseline, inventory.collect(host, sdk), host, sdk)
    assert errors == ["Unreviewed class: LiuXin_alpha.unlisted.Novel"]


def test_removal_member_and_alias_changes_require_review(source_trees):
    """Detect a renamed class, a changed hook and a lost compatibility export."""
    host, sdk = source_trees
    baseline = reviewed(inventory.collect(host, sdk))
    write(host / "src/LiuXin_alpha/example.py", "class RenamedPlugin: pass\n")
    write(
        sdk / "src/LiuXin_alpha_plugins/base.py",
        "class Plugin:\n    def changed(self): pass\n",
    )
    errors = inventory.audit(baseline, inventory.collect(host, sdk), host, sdk)
    assert "Unreviewed class: LiuXin_alpha.example.RenamedPlugin" in errors
    assert "Removed/renamed class: LiuXin_alpha.example.Custom" in errors
    assert "LiuXin_alpha_plugins.base.Plugin: changed methods" in errors
    assert "LiuXin_alpha_plugins.base.Plugin: changed host_aliases" in errors


def test_inheritance_and_declaration_changes_require_review(source_trees):
    """Flag changed authoring declarations even when the class name survives."""
    host, sdk = source_trees
    baseline = reviewed(inventory.collect(host, sdk))
    write(
        host / "src/LiuXin_alpha/example.py",
        "class CustomPlugin: pass\nclass Custom(CustomPlugin):\n    priority = 5\n",
    )
    errors = inventory.audit(baseline, inventory.collect(host, sdk), host, sdk)
    assert "LiuXin_alpha.example.Custom: changed bases" in errors
    assert "LiuXin_alpha.example.Custom: changed attributes" in errors


def test_conditional_classes_and_source_encoding_are_supported(source_trees):
    """Record conditional variants and honor a Python coding cookie."""
    host, sdk = source_trees
    path = host / "src/LiuXin_alpha/conditional.py"
    path.write_bytes(
        (
            "# coding: latin-1\n# caf\xe9\n"
            "try:\n    class OptionalPlugin:\n        def first(self): pass\n"
            "except ImportError:\n    class OptionalPlugin:\n        def second(self): pass\n"
        ).encode("latin-1")
    )
    row = inventory.collect(host, sdk)["LiuXin_alpha.conditional.OptionalPlugin"]
    assert row["variants"] == 2
    assert row["methods"] == ["first", "second"]


def test_alias_cycles_terminate_and_draft_bindings_seed_unusual_names(source_trees):
    """Bound expanding aliases and discover a name supplied by a draft binding."""
    host, sdk = source_trees
    write(host / "src/LiuXin_alpha/odd.py", "loop = loop.more\nclass Unusual: pass\n")
    write(
        sdk / "src/LiuXin_alpha_plugins/api/coverage.json",
        json.dumps(
            {"bindings": [{"source": "src/LiuXin_alpha/odd.py", "class": "Unusual"}]}
        ),
    )
    assert "LiuXin_alpha.odd.Unusual" in inventory.collect(host, sdk)


def test_historical_sdk_inventory_path_remains_readable(source_trees):
    """Allow audits of existing SDK pins that predate the domain API layout."""
    host, sdk = source_trees
    canonical = sdk / "src/LiuXin_alpha_plugins/api/coverage.json"
    historical = canonical.parent / "drafts/coverage.json"
    historical.parent.mkdir()
    canonical.rename(historical)
    assert "LiuXin_alpha.example.Custom" in inventory.collect(host, sdk)


def test_migrated_explicit_and_coverage_anchors_resolve_to_sdk(
    source_trees, monkeypatch
):
    """Extraction keeps discovery anchored even when the old class is an alias."""
    host, sdk = source_trees
    monkeypatch.setattr(inventory, "EXPLICIT", {"LiuXin_alpha.compat.OldPlugin"})
    write(
        sdk / "src/LiuXin_alpha_plugins/api/coverage.json",
        json.dumps(
            {
                "bindings": [
                    {"source": "src/LiuXin_alpha/compat.py", "class": "OldPlugin"}
                ]
            }
        ),
    )
    assert "LiuXin_alpha_plugins.base.Plugin" in inventory.collect(host, sdk)
    write(host / "src/LiuXin_alpha/compat.py", "OldPlugin = OldPlugin.more\n")
    with pytest.raises(ValueError, match="Missing explicit/draft classes"):
        inventory.collect(host, sdk)


def test_canonical_sdk_inventory_wins_over_historical_leftovers(source_trees):
    """Do not let a stale old inventory override the current canonical one."""
    host, sdk = source_trees
    write(
        sdk / "src/LiuXin_alpha_plugins/api/drafts/coverage.json",
        '{"bindings": [{"source": "src/missing.py", "class": "Missing"}]}',
    )
    assert "LiuXin_alpha.example.Custom" in inventory.collect(host, sdk)


@pytest.mark.parametrize(
    "defect, expected",
    [
        ("status", "invalid status or role"),
        ("reason", "missing rationale or next action"),
        ("sdk_targets", "missing SDK target"),
        ("evidence", "missing/invalid evidence"),
        ("malformed_evidence", "missing/invalid evidence"),
        ("extracted", "extraction needs an SDK definition and a host alias"),
    ],
)
def test_decisions_need_valid_status_targets_and_evidence(
    source_trees, defect, expected
):
    """Reject unsupported claims independently of source-structure matching."""
    host, sdk = source_trees
    actual = inventory.collect(host, sdk)
    data = reviewed(actual)
    row = next(r for r in data["classes"] if r["repository"] == "host")
    values = {
        "status": "everything-done",
        "reason": "",
        "sdk_targets": ["missing.Type"],
        "evidence": ["host:../outside.py"],
    }
    if defect == "extracted":
        row["status"] = "extracted"
    elif defect == "malformed_evidence":
        row["evidence"] = ["missing-repository-prefix"]
    else:
        row[defect] = values[defect]
    assert any(expected in error for error in inventory.audit(data, actual, host, sdk))


def test_duplicate_records_and_stable_rendering(source_trees):
    """Preserve every decision in the ledger and reject duplicate identities."""
    host, sdk = source_trees
    actual = inventory.collect(host, sdk)
    data = reviewed(actual)
    text = inventory.render(data)
    assert text == inventory.render(copy.deepcopy(data))
    assert "Host.example.Custom" in text and "SDK.base.Plugin" in text
    data["classes"].append(copy.deepcopy(data["classes"][0]))
    assert "Duplicate inventory identities" in inventory.audit(data, actual, host, sdk)


def test_ledger_refresh_requires_reviewed_source(source_trees, tmp_path, monkeypatch):
    """Allow rendering reviewed data, but refuse to conceal newly discovered classes."""
    host, sdk = source_trees
    document = tmp_path / "reviewed.json"
    ledger = tmp_path / "ledger.md"
    data = reviewed(inventory.collect(host, sdk))
    document.write_text(json.dumps(data), encoding="utf-8")
    command = [
        "inventory",
        "--host",
        str(host),
        "--sdk",
        str(sdk),
        "--inventory",
        str(document),
        "--ledger",
        str(ledger),
    ]
    monkeypatch.setattr(sys, "argv", command)
    assert inventory.main() == 1
    assert not ledger.exists()
    monkeypatch.setattr(sys, "argv", [*command, "--write-ledger"])
    assert inventory.main() == 0
    rendered = ledger.read_text(encoding="utf-8")
    write(host / "src/LiuXin_alpha/new.py", "class NewPlugin: pass\n")
    assert inventory.main() == 1
    assert ledger.read_text(encoding="utf-8") == rendered

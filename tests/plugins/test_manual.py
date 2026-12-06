"""Passive topic binding, resource ownership, readable disabled docs and search."""

from dataclasses import replace
from pathlib import PurePosixPath

import pytest
from liuxin_alpha_plugins.registry import RegistrySnapshot
from liuxin_alpha_plugins.registry.resources import PackageResources

from LiuXin_alpha.manual.catalog import (
    CONTRACT,
    MAX_PAGE_BYTES,
    ROOT_POINT,
    ManualCatalog,
)
from tests.plugins.test_extensions import capture, install_manifest


def chapter():
    return {
        "id": "manual-reading",
        "point": ROOT_POINT.id,
        "contract": CONTRACT,
        "data": {"kind": "section", "topic": "reading", "title": "Reading tools"},
        "provides": [{"id": "example.reading.manual", "contract": CONTRACT}],
    }


def page(topic="reading.recommend", *, point="example.reading.manual"):
    return {
        "id": topic,
        "point": point,
        "contract": CONTRACT,
        "data": {
            "kind": "page",
            "topic": topic,
            "title": "Recommendations",
            "summary": "Build a reading list.",
            "keywords": ["fiction"],
            "file": "example:guide.md",
        },
    }


def installed_manual(
    tmp_path,
    monkeypatch,
    specs=None,
    content=b"# Reading\n\nFind a bibliophile's next book.\n",
):
    entry = install_manifest(
        tmp_path, monkeypatch, [chapter(), page()] if specs is None else specs
    )
    path = tmp_path / "example" / "guide.md"
    path.write_bytes(content)
    entry.dist.files.append(PurePosixPath("example/guide.md"))
    # Any import of the resource package must fail, even for the built-in reader.
    (path.parent / "__init__.py").write_text(
        "raise AssertionError('Documentation imported plugin code')\n"
    )
    monkeypatch.syspath_prepend(str(tmp_path))
    return capture(), path


def test_chapter_page_and_search_are_passive_and_use_captured_ownership(
    tmp_path, monkeypatch
):
    from importlib import metadata

    snapshot, path = installed_manual(tmp_path, monkeypatch)
    manual = ManualCatalog(snapshot)
    monkeypatch.setattr(
        metadata, "entry_points", lambda **kw: pytest.fail("rediscovery")
    )
    assert manual.diagnostics == ()
    topic = manual.describe("reading.recommend")
    assert (
        topic.parent == "reading"
        and topic.package == "example-package"
        and topic.version == "1.0"
    )
    assert manual.read(topic.topic) == path.read_text()
    assert [row.topic for row in manual.topics(section="reading")] == [topic.topic]
    assert topic.topic in manual.read("reading")
    assert [row.topic for row in manual.search("BIBLIOPHILE fiction")] == [topic.topic]
    assert manual.search("nonexistent-term") == ()


def test_index_does_not_read_page_bodies_and_disabled_chapter_stays_readable(
    tmp_path, monkeypatch
):
    snapshot, path = installed_manual(tmp_path, monkeypatch)
    snapshot = RegistrySnapshot(
        registrations=tuple(
            replace(row, description=replace(row.description, enabled=False))
            for row in snapshot.registrations
        )
    )
    path.unlink()
    manual = ManualCatalog(snapshot)
    assert manual.describe("reading.recommend").enabled is False
    assert manual.diagnostics == ()
    path.write_text("# Restored documentation\n")
    assert "Restored" in manual.read("reading.recommend")


@pytest.mark.parametrize(
    "file",
    [
        "example:../secret.md",
        "example:/secret.md",
        "example:..\\secret.md",
        "other:guide.md",
        "example:guide.py",
        "https://example.com/doc.md",
    ],
)
def test_page_resources_must_belong_to_declaring_wheel(tmp_path, monkeypatch, file):
    spec = page()
    spec["data"]["file"] = file
    snapshot, _ = installed_manual(tmp_path, monkeypatch, [chapter(), spec])
    manual = ManualCatalog(snapshot)
    assert manual.diagnostics
    assert "Using the manual" in manual.read("manual")
    with pytest.raises(ValueError, match="Unknown manual"):
        manual.describe("reading.recommend")


def test_symlink_cannot_escape_distribution_root(tmp_path):
    root = tmp_path / "distribution"
    root.mkdir()
    outside = tmp_path / "private.md"
    outside.write_text("private")
    (root / "example").mkdir()
    (root / "example" / "guide.md").symlink_to(outside)
    resources = PackageResources(root, frozenset({"example/guide.md"}))
    with pytest.raises(ValueError, match="escapes"):
        resources.read_text("example:guide.md", suffix=".md", max_bytes=100)


@pytest.mark.parametrize("limit", [-1, 0, True])
def test_resource_reads_require_a_positive_size_bound(tmp_path, limit):
    resources = PackageResources(tmp_path, frozenset())
    with pytest.raises(ValueError, match="positive integer"):
        resources.read_text("example:guide.md", suffix=".md", max_bytes=limit)


@pytest.mark.parametrize(
    "content", [b"x" * (MAX_PAGE_BYTES + 1), b"\xff", b"unsafe\x1b[31m", b"unsafe\x00"]
)
def test_bad_bodies_do_not_hide_other_topics_or_break_search(
    tmp_path, monkeypatch, content
):
    snapshot, _ = installed_manual(tmp_path, monkeypatch, content=content)
    manual = ManualCatalog(snapshot)
    with pytest.raises(ValueError, match="cannot be read"):
        manual.read("reading.recommend")
    assert manual.diagnostics
    assert manual.search("rollback")
    assert "Installing" in manual.read("plugins.installation")


@pytest.mark.parametrize(
    "edit",
    [
        {"implementation": "example:run"},
        {"contract": "liuxin.manual.topic.v2"},
        {"point": "missing.point"},
        {
            "data": {
                "kind": "page",
                "topic": "outside",
                "title": "Outside chapter",
                "file": "example:guide.md",
            }
        },
        {
            "data": {
                "kind": "page",
                "topic": "bad topic",
                "title": "Bad",
                "file": "example:guide.md",
            }
        },
        {
            "data": {
                "kind": "page",
                "topic": "reading.recommend",
                "title": "Bad\x1b",
                "file": "example:guide.md",
            }
        },
    ],
)
def test_invalid_topic_contract_is_diagnostic(tmp_path, monkeypatch, edit):
    snapshot, _ = installed_manual(
        tmp_path, monkeypatch, [chapter(), {**page(), **edit}]
    )
    manual = ManualCatalog(snapshot)
    assert manual.diagnostics
    assert len(manual.topics()) == 5  # Four built-ins and the valid chapter.


def test_topic_and_point_conflicts_cannot_replace_bundled_guides(tmp_path, monkeypatch):
    override = page("plugins.installation", point=ROOT_POINT.id)
    stolen = chapter()
    stolen["provides"][0]["id"] = "liuxin.manual.plugins"
    snapshot, _ = installed_manual(tmp_path, monkeypatch, [override, stolen])
    manual = ManualCatalog(snapshot)
    assert len(manual.diagnostics) == 2
    assert manual.describe("plugins.installation").package == "liuxin-alpha"
    assert "Installing" in manual.read("plugins.installation")


def test_ambiguous_plugin_topics_and_children_are_excluded(tmp_path, monkeypatch):
    duplicate = {
        **chapter(),
        "id": "duplicate",
        "provides": [{"id": "other.manual", "contract": CONTRACT}],
    }
    snapshot, _ = installed_manual(
        tmp_path, monkeypatch, [chapter(), duplicate, page()]
    )
    manual = ManualCatalog(snapshot)
    assert len(manual.diagnostics) == 3
    assert len(manual.topics()) == 4


def test_manual_ignores_command_contracts(tmp_path, monkeypatch):
    from tests.surfaces.test_cli_extensions import group

    snapshot, _ = installed_manual(tmp_path, monkeypatch, [group()])
    manual = ManualCatalog(snapshot)
    assert manual.diagnostics == ()
    assert len(manual.topics()) == 4


@pytest.mark.parametrize(
    "query, limit",
    [("", 20), (" ", 20), ("x" * 1001, 20), ("plugins", 0), ("plugins", 1001)],
)
def test_invalid_search_bounds(query, limit):
    with pytest.raises(ValueError, match="Search needs"):
        ManualCatalog().search(query, limit=limit)


def test_resource_is_retained_through_management_projection(tmp_path, monkeypatch):
    from LiuXin_alpha.plugins.management.service import PluginManager

    snapshot, path = installed_manual(tmp_path, monkeypatch)
    manager = PluginManager(tmp_path / "components")
    try:
        manager.list(family="extension")
        manual = ManualCatalog(manager.registry.snapshot())
        assert manual.read("reading.recommend") == path.read_text()
    finally:
        manager.close()

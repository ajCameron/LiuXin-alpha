"""Verify the whole-package dependency-direction ratchet."""

from __future__ import annotations

from pathlib import Path

import pytest

from scripts.check_layer_direction import (
    PLUGIN_HOST_PREFIXES,
    baseline_payload,
    check,
    direction_reason,
    main,
    measurements,
)
from scripts.check_modern_import_cycles import ImportKind, collect_imports


def _write(path: Path, source: str) -> None:
    """Write one UTF-8 fixture module."""

    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(source, encoding="utf-8")


def test_repository_matches_reviewed_layer_baseline() -> None:
    """The checked-in graph has no unreviewed debt or metric drift."""

    assert main([]) == 0


@pytest.mark.parametrize("context", tuple(ImportKind))
@pytest.mark.parametrize(
    "source,target,allowed",
    (
        ("providers.api.models", "catalog.api", False),
        ("providers.registry", "core.runtime", False),
        ("providers.snapshot", "metadata.local_sources.isfdb", False),
        ("providers.api.models", "storage.api", False),
        ("providers.registry", "plugins.application", False),
        ("core.program_services.providers", "providers.registry", True),
        ("plugins.provider_host", "providers.registry", True),
        ("plugins.management.inventory", "storage.utils.backend_registry", True),
        ("plugins.management.policy", "storage.utils.backend_registry", False),
        ("plugins.management.service", "core.runtime", False),
        ("file_formats.plugin_runtime", "plugins.management.service", False),
        ("plugins.loading", "providers.api", False),
        ("caches.cache", "catalog.catalog", False),
        ("caches.read_cache", "caches.metadata.cache", False),
        ("caches.api.cache_api", "caches.metadata", False),
        ("catalog.retrieval", "caches.metadata.service", False),
        ("caches.metadata.cache", "catalog.catalog", True),
        ("caches.metadata.cache", "caches.read_cache", True),
        ("catalog.retrieval", "caches.read_cache", True),
        ("ingest.remote_html", "core.store_registration", False),
        ("ingest.remote_html", "surfaces.cli.store_registration", False),
        ("storage.reconcile.store_db_sync", "core.library_services", False),
        ("storage.reconcile.store_db_sync", "surfaces.cli.store_registration", False),
        ("utils.ptempfiles", "startup_scripts.prefs_folder_manager", False),
        ("utils.ptempfiles", "utils.paths", True),
        ("core.store_registration", "ingest.remote_html", True),
        ("core.store_registration", "storage.reconcile.store_db_sync", True),
        ("surfaces.cli.store_registration", "core.store_registration", True),
    ),
)
def test_composition_stays_above_domain_operations(
    tmp_path: Path, context: ImportKind, source: str, target: str, allowed: bool
) -> None:
    """Enforce the composition boundary for runtime, deferred and type-only imports."""
    target = "LiuXin_alpha." + target
    statement = f"import {target}\n"
    if context == ImportKind.DEFERRED:
        statement = "def load():\n    " + statement
    elif context == ImportKind.TYPE_ONLY:
        statement = (
            "from typing import TYPE_CHECKING\nif TYPE_CHECKING:\n    " + statement
        )
    _write(tmp_path / (target.replace(".", "/") + ".py"), "")
    _write(tmp_path / ("LiuXin_alpha/" + source.replace(".", "/") + ".py"), statement)
    inventory = collect_imports(tmp_path, protected_prefixes=("LiuXin_alpha",))
    edge = next(edge for edge in inventory.edges if edge.target == target)
    assert edge.kind == context
    assert (direction_reason(edge) is None) is allowed


@pytest.mark.parametrize("context", tuple(ImportKind))
@pytest.mark.parametrize(
    "source",
    ("file_formats.owner", "plugins.loading", "plugins.future_module"),
)
@pytest.mark.parametrize("target", PLUGIN_HOST_PREFIXES)
def test_plugin_package_merge_preserves_internal_layer_direction(
    tmp_path: Path, context: ImportKind, source: str, target: str
) -> None:
    """Moving packages must not make host imports legal in neutral code."""
    statement = f"import {target}\n"
    if context == ImportKind.DEFERRED:
        statement = "def load():\n    " + statement
    elif context == ImportKind.TYPE_ONLY:
        statement = (
            "from typing import TYPE_CHECKING\nif TYPE_CHECKING:\n    " + statement
        )
    _write(tmp_path / (target.replace(".", "/") + ".py"), "")
    _write(tmp_path / ("LiuXin_alpha/" + source.replace(".", "/") + ".py"), statement)
    inventory = collect_imports(tmp_path, protected_prefixes=("LiuXin_alpha",))
    edge = next(edge for edge in inventory.edges if edge.target == target)
    assert edge.kind == context
    assert "must not depend on application plugin modules" in direction_reason(edge)


@pytest.mark.parametrize("context", tuple(ImportKind))
@pytest.mark.parametrize("source", ("metadata", "file_formats", "plugins", "providers"))
def test_new_backward_edge_fails_with_context(
    tmp_path: Path, context: ImportKind, source: str
) -> None:
    """Named rules cover import-time, deferred, and type-only edges."""

    statement = "from LiuXin_alpha.databases import row\n"
    if context == ImportKind.DEFERRED:
        statement = "def load():\n    " + statement
    elif context == ImportKind.TYPE_ONLY:
        statement = (
            "from typing import TYPE_CHECKING\nif TYPE_CHECKING:\n    " + statement
        )
    owner = tmp_path / f"LiuXin_alpha/{source}/owner.py"
    _write(owner, "")
    _write(tmp_path / "LiuXin_alpha/databases/row.py", "")
    clean = collect_imports(tmp_path, protected_prefixes=("LiuXin_alpha",))
    baseline = baseline_payload(clean)

    _write(owner, statement)
    changed = collect_imports(tmp_path, protected_prefixes=("LiuXin_alpha",))
    errors = check(changed, baseline)

    assert any("new direction debt" in error for error in errors)
    edge = next(
        edge
        for edge in changed.edges
        if edge.target.startswith("LiuXin_alpha.databases")
    )
    assert edge.kind == context
    assert direction_reason(edge) == f"{source} must not depend on databases"


def test_removed_debt_and_reduced_measurement_require_baseline_refresh(
    tmp_path: Path,
) -> None:
    """Improvements cannot be silently reversed under an older, looser baseline."""

    owner = tmp_path / "LiuXin_alpha/metadata/owner.py"
    _write(owner, "from LiuXin_alpha.databases import row\n")
    _write(tmp_path / "LiuXin_alpha/databases/row.py", "")
    indebted = collect_imports(tmp_path, protected_prefixes=("LiuXin_alpha",))
    baseline = baseline_payload(indebted)

    _write(owner, "")
    reduced = collect_imports(tmp_path, protected_prefixes=("LiuXin_alpha",))
    errors = check(reduced, baseline)

    assert any("stale direction allowance" in error for error in errors)


def test_new_unresolved_dynamic_import_fails_exact_baseline(tmp_path: Path) -> None:
    """A variable dynamic import is visible debt rather than an omitted edge."""

    owner = tmp_path / "LiuXin_alpha/catalog/owner.py"
    _write(owner, "")
    clean = collect_imports(tmp_path, protected_prefixes=("LiuXin_alpha",))
    baseline = baseline_payload(clean)

    _write(owner, "def load(name):\n    return __import__(name)\n")
    changed = collect_imports(tmp_path, protected_prefixes=("LiuXin_alpha",))

    assert any(
        "new unresolved dynamic import" in error for error in check(changed, baseline)
    )


def test_catalog_cache_cycle_is_measured_across_the_whole_graph(
    tmp_path: Path,
) -> None:
    """A Catalog/cache SCC cannot hide outside the stricter protected-module scope."""
    _write(
        tmp_path / "LiuXin_alpha/catalog/owner.py",
        "from LiuXin_alpha.caches import owner\n",
    )
    _write(
        tmp_path / "LiuXin_alpha/caches/owner.py",
        "from LiuXin_alpha.catalog import owner\n",
    )

    inventory = collect_imports(tmp_path, protected_prefixes=("LiuXin_alpha",))

    assert measurements(inventory)["catalog_cache_runtime_component"] == 2
    assert measurements(inventory)["catalog_cache_combined_component"] == 2

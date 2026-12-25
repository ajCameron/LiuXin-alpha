"""Exercise whole-facade selection without inheriting the Python Database."""

from __future__ import annotations

import importlib.metadata
import sqlite3
import sys
from types import ModuleType, SimpleNamespace

import pytest

from LiuXin_alpha.databases import providers
from tests.support.runtime_imports import application_import_root


@pytest.fixture
def registry(monkeypatch):
    monkeypatch.setattr(providers, "_REGISTRATIONS", dict(providers._REGISTRATIONS))
    monkeypatch.setattr(providers, "entry_points", lambda **_: ())
    return providers


@pytest.fixture
def independent(registry, monkeypatch):
    """Use a slotted stand-in for a native object, with its own SQLite handle."""
    opened = []

    class Part(SimpleNamespace):
        """Allow the weak references Core takes to a driver."""

    class IndependentDatabase:
        __slots__ = (
            "metadata",
            "type",
            "storage",
            "maintenance",
            "preferences",
            "conn",
            "closed",
            "uuid",
            "lock",
            "driver",
            "driver_wrapper",
        )

        def __init__(self, **options):
            self.metadata = options["metadata"]
            self.type = options["db_type"]
            self.storage = self.maintenance = None
            self.preferences = options["application_preferences"]
            self.uuid = "independent-library"
            # Core calls and closes a database from threads other than this one.
            self.conn = sqlite3.connect(
                self.metadata["database_path"], check_same_thread=False
            )
            self.lock = None
            self.driver = Part(conn=None, lock=None, get_connection=lambda: None)
            self.driver_wrapper = Part(lock=None)
            self.closed = 0
            opened.append((self, options))

        def close(self):
            self.closed += 1
            self.conn.close()

    module = ModuleType("independent_database_test")
    module.Database = IndependentDatabase
    monkeypatch.setitem(sys.modules, module.__name__, module)
    registry.register_database_provider(
        "independent", factory_module=module.__name__, aliases=("native",)
    )
    return opened, IndependentDatabase


def test_registration_is_lazy_atomic_and_immutable(registry, monkeypatch):
    def unexpected_import(name):
        raise AssertionError(name)

    monkeypatch.setattr(providers.importlib, "import_module", unexpected_import)
    registry.register_database_provider(
        " Native ", factory_module="not_imported", aliases=("rust", "fast")
    )
    registry.register_database_provider(
        "native", factory_module="not_imported", aliases=("fast", "rust")
    )
    assert registry.get_database_provider("RUST").canonical_name == "native"
    with pytest.raises(providers.DatabaseProviderError, match="already registered"):
        registry.register_database_provider(
            "new", factory_module="other", aliases=("unused", "rust")
        )
    assert "new" not in registry._REGISTRATIONS
    assert "unused" not in registry._REGISTRATIONS
    assert registry.get_registered_database_provider_names() == ("native", "python")


@pytest.mark.parametrize("selector", [None, "", " ", 5])
def test_invalid_provider_is_rejected(registry, selector):
    with pytest.raises(providers.DatabaseProviderError):
        registry.open_database(database_provider=selector)


def test_unknown_or_broken_provider_does_not_fall_back(registry, monkeypatch):
    with pytest.raises(providers.DatabaseProviderError, match="Unknown"):
        registry.open_database(database_provider="missing")
    registry.register_database_provider(
        "broken", factory_module="missing_database_factory_123"
    )
    with pytest.raises(ModuleNotFoundError):
        registry.open_database(database_provider="broken")
    module = ModuleType("broken_database_factory")
    error = RuntimeError("constructor failed")

    def fail(**options):
        raise error

    module.open = fail
    monkeypatch.setitem(sys.modules, module.__name__, module)
    registry.register_database_provider(
        "failure", factory_module=module.__name__, factory_attr="open"
    )
    with pytest.raises(RuntimeError) as caught:
        registry.open_database(database_provider="failure")
    assert caught.value is error


def test_installed_factory_is_resolved_without_import_until_selected(
    registry, monkeypatch
):
    ep = importlib.metadata.EntryPoint(
        name="rust",
        value="native_bridge:factory.open",
        group=providers.ENTRY_POINT_GROUP,
    )
    monkeypatch.setattr(providers, "entry_points", lambda **_: (ep,))
    assert registry.get_registered_database_provider_names() == ("python", "rust")
    assert "native_bridge" not in sys.modules
    assert registry.get_database_provider("Rust").factory_attr == "factory.open"
    module = ModuleType("native_bridge")
    result = object()
    module.factory = SimpleNamespace(open=lambda **_: result)
    monkeypatch.setitem(sys.modules, module.__name__, module)
    assert registry.open_database(database_provider="RUST") is result


def test_duplicate_installed_names_rejected(registry, monkeypatch):
    entries = tuple(
        importlib.metadata.EntryPoint(
            name=n, value="unused:open", group=providers.ENTRY_POINT_GROUP
        )
        for n in ("rust", "RUST")
    )
    monkeypatch.setattr(providers, "entry_points", lambda **_: entries)
    with pytest.raises(providers.DatabaseProviderError, match="Multiple installed"):
        registry.get_database_provider("rust")


def test_factory_receives_all_constructor_options_unchanged(registry, monkeypatch):
    options = dict(
        metadata={"database_path": "borrowed"},
        db_type="custom-driver",
        create=True,
        backup=False,
        existing_driver=object(),
        enable_storage_manager=True,
        strict_storage_manager_bootstrap=True,
        storage_startup_on_add=True,
        repair_bootstrap_rows=False,
        enable_maintenance=True,
        application_preferences={"x": 1},
    )
    received = []
    result = object()
    module = ModuleType("recording_database_provider")

    def factory(**kwargs):
        received.append(kwargs)
        return result

    module.open = factory
    monkeypatch.setitem(sys.modules, module.__name__, module)
    registry.register_database_provider(
        "recording", factory_module=module.__name__, factory_attr="open"
    )
    assert registry.open_database(database_provider="recording", **options) is result
    assert received == [options]
    for key, value in options.items():
        assert received[0][key] is value


def test_python_default_preserves_driver_selection(tmp_path):
    from LiuXin_alpha.databases.database import Database

    with providers.open_database(
        metadata={"database_path": str(tmp_path / "default.sqlite")},
        create=True,
        db_type="SQLite",
        enable_maintenance=False,
    ) as database:
        assert type(database) is Database
        assert database.type == "SQLite"
        assert database.driver is not None


def test_library_owns_independent_object_without_mutating_its_provider(
    independent, tmp_path
):
    from LiuXin_alpha.core.library_services import LibraryServices
    from LiuXin_alpha.databases.database import Database

    opened, native_type = independent
    with LibraryServices.open(
        database_path=tmp_path / "native.sqlite",
        database_provider="native",
        enable_storage_manager=False,
        enable_maintenance=False,
    ) as services:
        database = services.database
        assert type(database) is native_type
        assert not isinstance(database, Database)
        assert services.library.database is database
        connection = services.core_services.database_connection
        assert connection["database_provider"] == "native"
        assert connection["db_type"] == "SQLite"
        with LibraryServices.open(
            **connection, enable_storage_manager=False, enable_maintenance=False
        ) as worker:
            assert type(worker.database) is native_type
            assert worker.database is not database
        assert database.closed == 0
    assert [db.closed for db, _ in opened] == [1, 1]


def test_native_virtual_conformance_does_not_require_python_driver_internals(
    independent, tmp_path
):
    from LiuXin_alpha.core.library_services import LibraryServices
    from LiuXin_alpha.databases.api.database_api import DatabaseAPI

    _, native_type = independent
    DatabaseAPI.register(native_type)
    with LibraryServices.open(
        database_path=tmp_path / "native.sqlite",
        database_provider="native",
        enable_storage_manager=False,
        enable_maintenance=False,
    ) as services:
        assert isinstance(services.database, DatabaseAPI)
        assert not hasattr(services.library, "maintenance_runtime")


def test_missing_maintenance_hook_unwinds_owned_database(independent, tmp_path):
    from LiuXin_alpha.core.library_services import LibraryServices

    opened, _ = independent
    with pytest.raises(TypeError, match="cannot attach"):
        LibraryServices.open(
            database_path=tmp_path / "native.sqlite",
            database_provider="native",
            enable_storage_manager=False,
            enable_maintenance=True,
        )
    assert opened[0][0].closed == 1


def test_borrowed_native_database_stays_open_and_retains_explicit_selector(
    independent, tmp_path
):
    from LiuXin_alpha.core.library_services import LibraryServices

    database = providers.open_database(
        metadata={"database_path": str(tmp_path / "native.sqlite")},
        database_provider="native",
    )
    try:
        with LibraryServices.open(
            database=database,
            database_provider="native",
            enable_storage_manager=False,
            enable_maintenance=False,
        ) as services:
            assert (
                services.core_services.database_connection["database_provider"]
                == "native"
            )
        assert database.closed == 0
    finally:
        database.close()


def test_entry_point_survives_a_fresh_process(tmp_path):
    """A worker discovers the installed factory without inherited registration state."""
    import os
    import subprocess
    from pathlib import Path

    distribution = tmp_path / "native_provider-1.0.dist-info"
    distribution.mkdir()
    (distribution / "METADATA").write_text("Name: native-provider\nVersion: 1.0\n")
    (distribution / "entry_points.txt").write_text(
        "[liuxin.database_providers]\nworker-fixture = worker_native_factory:open_database\n"
    )
    (tmp_path / "worker_native_factory.py").write_text(
        "def open_database(**options):\n    return options['db_type']\n"
    )
    source = application_import_root(Path(__file__).resolve().parents[2])
    env = {**os.environ, "PYTHONPATH": os.pathsep.join((str(tmp_path), str(source)))}
    result = subprocess.run(
        [
            sys.executable,
            "-c",
            """
import sys
from LiuXin_alpha.databases.providers import get_registered_database_provider_names, open_database
assert 'worker-fixture' in get_registered_database_provider_names()
assert 'worker_native_factory' not in sys.modules
assert 'LiuXin_alpha.databases.database' not in sys.modules
assert open_database(database_provider='worker-fixture', db_type='other-driver') == 'other-driver'
assert 'LiuXin_alpha.databases.database' not in sys.modules
""",
        ],
        env=env,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert result.returncode == 0, result.stderr


def test_native_public_maintenance_hook_has_owned_lifetime(
    independent, tmp_path, monkeypatch
):
    from LiuXin_alpha.core.library_services import LibraryServices

    opened, native_type = independent
    calls = []

    def configure(self, *, enabled):
        calls.append(("configure", enabled))
        self.maintenance = (
            SimpleNamespace(stop=lambda: calls.append(("stop",))) if enabled else None
        )

    monkeypatch.setattr(native_type, "configure_maintenance", configure, raising=False)
    with LibraryServices.open(
        database_path=tmp_path / "native.sqlite",
        database_provider="native",
        enable_storage_manager=False,
        enable_maintenance=True,
    ):
        assert calls == [("configure", True)]
    assert calls == [("configure", True), ("stop",), ("configure", False)]
    assert opened[0][0].closed == 1


def test_core_durable_worker_factory_keeps_native_provider(independent, tmp_path):
    from LiuXin_alpha.core.factory import create_core

    opened, native_type = independent
    with create_core(
        database_path=tmp_path / "native.sqlite",
        database_provider="native",
        enable_storage_manager=False,
        enable_maintenance=False,
        start_jobs=False,
    ) as core:
        assert type(core.database) is native_type
        assert core.services.database_connection["database_provider"] == "native"
        with core._durable_jobs._open_library() as worker:
            assert type(worker.database) is native_type
            assert worker.database is not core.database
            # Its work must pass the owner's commit boundary by every route.
            assert worker.database.lock.owner is core._catalogue_owner
            assert worker.database.driver.lock is worker.database.lock
            assert worker.database.driver_wrapper.lock is worker.database.lock
            with worker.database.lock:
                pass
            assert (
                worker.core_services.database_connection["database_provider"]
                == "native"
            )
    assert all(database.closed == 1 for database, _ in opened)


def test_native_catalogue_maintenance_hook_receives_domain_plugins(
    independent, tmp_path, monkeypatch
):
    from LiuXin_alpha.core.library_services import LibraryServices

    _, native_type = independent
    attached = object()
    received = []

    def get_runtime(self, plugins=()):
        received.extend(plugin.name for plugin in plugins)
        return attached

    monkeypatch.setattr(
        native_type, "get_maintenance_runtime", get_runtime, raising=False
    )
    with LibraryServices.open(
        database_path=tmp_path / "native.sqlite",
        database_provider="native",
        enable_storage_manager=False,
        enable_maintenance=False,
    ) as services:
        assert services.library.maintenance_runtime is attached
        assert received == ["catalog.work-revision", "catalog.work-summary"]

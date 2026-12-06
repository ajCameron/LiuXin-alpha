"""Invocation services, client-local settings and managed Core connections."""

import argparse
import json
from contextlib import contextmanager
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace

import pytest
from liuxin_alpha_plugins.cli import CONTEXT_API
from liuxin_alpha_plugins.preferences import PreferenceError, PreferenceScope
from liuxin_alpha_plugins.registry import ImplementationReference, PluginRegistry

from LiuXin_alpha.configuration import ConfigurationPaths
from LiuXin_alpha.core.plugin_preferences import PluginPreferencesService
from LiuXin_alpha.plugins.management.service import PluginManager
from LiuXin_alpha.surfaces.cli import common, completion, extensions, parsers
from tests.plugins.test_extensions import capture, install_manifest
from tests.surfaces.test_cli_extensions import command, group


def context_command(name="inspect", *, point="reading.commands"):
    spec = command(name, point=point)
    spec["data"].update(
        context=CONTEXT_API,
        arguments=[],
        preferences={"fields": {"count": {"type": "integer", "default": 2}}},
    )
    return spec


@pytest.fixture
def setup_command(tmp_path, monkeypatch):
    def setup(handler, *, specs=None, root=None, profile=None):
        install_manifest(tmp_path, monkeypatch, specs or [group(), context_command()])
        snapshot = capture()
        loaded = []

        def load():
            loaded.append(True)
            return handler

        snapshot = replace(
            snapshot,
            registrations=tuple(
                replace(
                    row, implementation=ImplementationReference("example:run", load)
                )
                if row.implementation
                else row
                for row in snapshot.registrations
            ),
        )
        root = root or tmp_path / "deployment"
        paths = ConfigurationPaths(root / "preferences", root / "components")
        catalog = extensions.CliExtensions(
            snapshot,
            paths.components,
            configuration_paths=paths,
            system_profile=profile,
        )
        parser = parsers.create_parser(
            register_completion=completion.build_completion_parser, extensions=catalog
        )
        return parser, catalog, loaded

    return setup


def dispatch(parser, *arguments):
    args = parser.parse_args(["reading", "inspect", *arguments])
    return args.handler(args)


def test_help_completion_and_context_construction_remain_lazy(
    setup_command, monkeypatch
):
    retained = []
    parser, catalog, loaded = setup_command(
        lambda args, context: retained.append(context) or 0
    )
    monkeypatch.setattr(
        common, "open_cli_core", lambda *a, **kw: pytest.fail("Opened Core")
    )
    assert not catalog.diagnostics
    with pytest.raises(SystemExit) as result:
        parser.parse_args(["reading", "inspect", "--help"])
    assert result.value.code == 0
    assert "--core-endpoint" in completion._command_tree(parser)["reading", "inspect"]
    args = parser.parse_args(["completion", "bash"])
    assert args.handler(args) == 0
    assert loaded == []
    assert not catalog.configuration_paths.preferences.exists()
    assert not catalog.components.exists()
    assert dispatch(parser) == 0
    assert loaded == [True]
    context = retained[0]
    assert context.api_version == CONTEXT_API
    assert context.distribution == "example-package"
    assert context.distribution_version == "1.0"
    assert context.preferences.get("count") == 2
    assert not context.data_dir.exists() and not context.cache_dir.exists()
    assert not catalog.components.exists()
    with pytest.raises(ValueError, match="closed"):
        context.open_core()
    with pytest.raises(ValueError, match="closed"):
        context.preferences.set("count", 4)


def test_settings_persist_with_refresh_and_are_isolated(setup_command, tmp_path):
    reads, identities, paths = [], [], []

    def handler(args, context):
        reads.append(context.preferences.get("count"))
        identities.append(context.contribution_id)
        paths.append(context.data_dir)
        context.preferences.set("count", 9)
        assert context.preferences.get("count") == reads[-1]
        context.preferences.refresh()
        assert context.preferences.get("count") == 9
        return 0

    parser, _, _ = setup_command(handler)
    dispatch(parser)
    # A fresh host captures the same durable settings.
    parser, _, _ = setup_command(handler)
    dispatch(parser)
    parser, _, _ = setup_command(handler, root=tmp_path / "another")
    dispatch(parser)
    parser, _, _ = setup_command(handler, specs=[group(), context_command("other")])
    args = parser.parse_args(["reading", "other"])
    args.handler(args)
    assert reads == [2, 9, 2, 2]
    assert paths[0] == paths[1] and len(set(paths)) == 3
    assert identities[0] == identities[2] and identities[0] != identities[3]


def test_passive_admin_schema_and_stale_write(setup_command):
    def handler(args, context):
        manager = PluginManager(
            catalog.components,
            registry=PluginRegistry((lambda: catalog.snapshot.registrations,)),
        )
        try:
            service = PluginPreferencesService(manager, {})
            other = service.client(PreferenceScope(context.contribution_id))
            other.set("count", 7)
            with pytest.raises(PreferenceError) as error:
                context.preferences.set("count", 8)
            assert error.value.code == "configuration_conflict"
            context.preferences.refresh()
            assert context.preferences.get("count") == 7
        finally:
            manager.close()
        return 0

    parser, catalog, loaded = setup_command(handler)
    with_manager = PluginManager(
        catalog.components,
        registry=PluginRegistry((lambda: catalog.snapshot.registrations,)),
    )
    try:
        service = PluginPreferencesService(with_manager, {})
        identity = catalog.snapshot.list(family="extension")[0].id
        assert service.describe(PreferenceScope(identity))["values"] == {"count": 2}
        assert loaded == []
    finally:
        with_manager.close()
    assert dispatch(parser) == 0


@pytest.mark.parametrize("failure", [None, RuntimeError, KeyboardInterrupt])
def test_core_is_lazy_frozen_and_closed_on_every_exit(
    setup_command, monkeypatch, failure, tmp_path
):
    opened, closed, retained = [], [], []
    selected_database = str(Path("selected.sqlite").resolve())

    @contextmanager
    def session(args, **options):
        opened.append((args.database, options))
        try:
            yield SimpleNamespace(query=lambda name, payload=None: {"ok": True})
        finally:
            closed.append(args.database)

    monkeypatch.setattr(common, "open_cli_core", session)

    def handler(args, context):
        assert not opened
        args.database = "changed.sqlite"
        monkeypatch.setenv("LIUXIN_PROFILE", "changed")
        monkeypatch.chdir(tmp_path)
        for _ in range(2):
            client = context.open_core()
            retained.append(client)
            assert client.query("health")["ok"]
        if failure:
            raise failure("command failed")
        return 5

    parser, _, _ = setup_command(handler)
    if failure:
        with pytest.raises(failure, match="command failed"):
            dispatch(parser, "--database", "selected.sqlite")
    else:
        assert dispatch(parser, "--database", "selected.sqlite") == 5
    assert [path for path, _ in opened] == [selected_database] * 2
    assert closed == [selected_database] * 2
    assert all(
        options
        == {
            "enable_storage_manager": False,
            "enable_maintenance": False,
            "create": False,
        }
        for _, options in opened
    )
    with pytest.raises(ValueError, match="closed"):
        retained[0].query("health")


def test_missing_core_selection_only_fails_when_used(setup_command, monkeypatch):
    def handler(args, context):
        monkeypatch.setenv("LIUXIN_PROFILE", "too-late")
        with pytest.raises(ValueError, match="Select a database"):
            context.open_core()
        context.preferences.set("count", 6)
        return 0

    parser, _, _ = setup_command(handler)
    assert dispatch(parser) == 0


def test_profile_capture_survives_manifest_and_environment_changes(
    tmp_path, monkeypatch
):
    from LiuXin_alpha.core.settings import SYSTEM_MANIFEST_FORMAT
    from LiuXin_alpha.surfaces.cli.context import _connection_arguments

    manifest = tmp_path / "profile.json"
    values = {
        "version": 1,
        "format": SYSTEM_MANIFEST_FORMAT,
        "database": "original.sqlite",
        "config_directory": str(tmp_path / "components"),
        "preferences_directory": str(tmp_path / "preferences"),
    }
    manifest.write_text(json.dumps(values))
    monkeypatch.setattr(extensions, "discover_extensions", lambda: ())
    catalog = extensions.capture_extensions(profile=str(manifest))
    manifest.write_text(json.dumps({**values, "database": "replacement.sqlite"}))
    monkeypatch.setenv("LIUXIN_PREFS_DIR", str(tmp_path / "wrong"))
    args = _connection_arguments(
        argparse.Namespace(profile=str(manifest)),
        catalog.configuration_paths,
        catalog.system_profile,
    )
    assert args.database == str(tmp_path / "original.sqlite")
    assert args.configuration_paths.preferences == tmp_path / "preferences"


@pytest.mark.parametrize(
    "changes",
    [
        {"context": "liuxin.cli.context.v2"},
        {"context": None},
        {"preferences": {"contribution": "extension:someone-else"}},
        {"preferences": {"application_keys": [42]}},
        {"preferences": {"version": True}},
        {"preferences": {"fields": {"count": {"type": "integer", "default": "bad"}}}},
        {"arguments": [{"names": ["--database"]}]},
        {"arguments": [{"names": ["--custom", "--core-endpoint"]}]},
        {"arguments": [{"names": ["core-token-file"]}]},
    ],
)
def test_invalid_context_is_rejected_passively(setup_command, changes):
    spec = context_command()
    spec["data"].update(changes)
    parser, catalog, loaded = setup_command(lambda *args: None, specs=[group(), spec])
    assert catalog.diagnostics
    assert loaded == []
    assert "inspect" not in completion._command_tree(parser).get(("reading",), {})


def test_groups_and_legacy_handlers_cannot_declare_preferences(setup_command):
    legacy = command("legacy", point=extensions.ROOT_POINT.id)
    legacy["data"]["preferences"] = {"fields": {}}
    owner = group()
    owner["data"]["context"] = CONTEXT_API
    _, catalog, loaded = setup_command(lambda *args: None, specs=[owner, legacy])
    assert len(catalog.diagnostics) == 2
    assert loaded == []


def test_empty_schema_legacy_coexistence_and_policy_recheck(setup_command):
    contexts = []
    spec = context_command()
    del spec["data"]["preferences"]
    legacy = command("legacy", point=extensions.ROOT_POINT.id)

    def handler(args, *context):
        contexts.extend(context)
        return 0

    parser, catalog, loaded = setup_command(handler, specs=[group(), spec, legacy])
    legacy_args = parser.parse_args(["legacy", "topic"])
    assert legacy_args.handler(legacy_args) == 0
    assert not contexts
    dispatch(parser)
    assert contexts[0].preferences.snapshot().values == {}
    manager = PluginManager(
        catalog.components,
        registry=PluginRegistry((lambda: catalog.snapshot.registrations,)),
    )
    try:
        manager.change(
            "disable", {"id": "extension:example-package%2Freading"}, "disable"
        )
        with pytest.raises(ValueError, match="disabled"):
            dispatch(parser)
        assert len(loaded) == 2
    finally:
        manager.close()


def test_real_local_core_and_missing_database(setup_command, tmp_path):
    from LiuXin_alpha.core import create_core

    def handler(args, context):
        health = context.open_core().query("health", {})
        assert health["shutdown"] is False
        context.preferences.set("count", 11)
        return 0

    parser, catalog, _ = setup_command(handler)
    database = tmp_path / "catalog.sqlite"
    with create_core(
        database_path=database,
        configuration_paths=catalog.configuration_paths,
        create=True,
        backup=False,
        enable_storage_manager=False,
        enable_maintenance=False,
    ):
        pass
    assert dispatch(parser, "--database", str(database)) == 0
    missing = tmp_path / "absent.sqlite"
    with pytest.raises(Exception, match="(?i)(exist|found|open)"):
        dispatch(parser, "--database", str(missing))
    assert not missing.exists()


def test_remote_core_keeps_preferences_local_and_preserves_authority(
    setup_command, tmp_path
):
    from liuxin_alpha_plugins.preferences.schema import PreferenceDeclaration

    from LiuXin_alpha.core import CoreHttpDaemon, create_core
    from LiuXin_alpha.core.authorization import CoreTransportPolicy
    from LiuXin_alpha.core.proxies.remote import RemoteProxyError

    contexts = []

    def handler(args, context):
        contexts.append(context)
        core = context.open_core()
        assert core.query("health", {})["shutdown"] is False
        with pytest.raises(RemoteProxyError):
            core.query(
                "preferences.describe",
                PreferenceScope(context.contribution_id).payload(),
            )
        context.preferences.set("count", 7)
        context.preferences.refresh()
        assert context.preferences.get("count") == 7
        return 0

    parser, catalog, _ = setup_command(handler)
    identity = "extension:example-package%2Finspect"
    server_manager = PluginManager(tmp_path / "server", registry=PluginRegistry())
    with create_core(
        library=SimpleNamespace(database=object()),
        preferences={},
        plugin_manager=server_manager,
        plugin_preference_declarations=(
            PreferenceDeclaration(
                identity, {"count": {"type": "integer", "default": 41}}
            ),
        ),
    ) as server:
        daemon = CoreHttpDaemon(
            server,
            policy=CoreTransportPolicy(frozenset({"read"}), "context-test-token"),
        )
        try:
            daemon.start()
            host, port = daemon.server_address
            endpoint = f"http://{host}:{port}"
            token = tmp_path / "token"
            token.write_text("wrong-token")
            token.chmod(0o600)
            with pytest.raises(RemoteProxyError):
                dispatch(
                    parser, "--core-endpoint", endpoint, "--core-token-file", str(token)
                )
            token.write_text("context-test-token")
            assert (
                dispatch(
                    parser, "--core-endpoint", endpoint, "--core-token-file", str(token)
                )
                == 0
            )
            assert server.plugin_preferences.describe(PreferenceScope(identity))[
                "values"
            ] == {"count": 41}
            assert contexts[-1].data_dir.is_relative_to(catalog.components)
        finally:
            daemon.stop()


def test_selected_settings_profile_is_pinned_and_application_keys_are_explicit(
    setup_command,
):
    spec = context_command()
    spec["data"]["preferences"]["application_keys"] = ["language"]
    seen = []

    def handler(args, context):
        seen.append(
            (context.preferences.scope.profile, context.preferences.get("count"))
        )
        assert set(context.preferences.application) <= {"language"}
        if len(seen) == 1:
            context.preferences.create_profile("night", {"count": 8})
            context.preferences.select_profile("night", expected_revision=None)
            context.preferences.refresh()
            assert context.preferences.scope.profile == "default"
            assert context.preferences.get("count") == 2
        return 0

    parser, _, _ = setup_command(handler, specs=[group(), spec])
    dispatch(parser)
    dispatch(parser)
    assert seen == [("default", 2), ("night", 8)]


def test_context_cannot_bypass_policy_by_omitting_components(setup_command):
    parser, catalog, loaded = setup_command(lambda args, context: 0)
    manager = PluginManager(
        catalog.components,
        registry=PluginRegistry((lambda: catalog.snapshot.registrations,)),
    )
    try:
        manager.change(
            "disable", {"id": "extension:example-package%2Freading"}, "disable"
        )
        without_components = extensions.CliExtensions(
            catalog.snapshot, configuration_paths=catalog.configuration_paths
        )
        parser = parsers.create_parser(
            register_completion=completion.build_completion_parser,
            extensions=without_components,
        )
        with pytest.raises(ValueError, match="disabled"):
            dispatch(parser)
        assert loaded == []
        with pytest.raises(ValueError, match="same component scope"):
            extensions.CliExtensions(
                catalog.snapshot,
                catalog.components / "different",
                configuration_paths=catalog.configuration_paths,
            )
    finally:
        manager.close()

"""One canonical source history shared by Core preferences and administration."""

import contextlib
from types import SimpleNamespace

import pytest
from LiuXin_alpha_plugins.preferences import PluginPreferencesClient, PreferenceScope

from LiuXin_alpha.core.errors import CoreError
from LiuXin_alpha.core.factory import create_core


def runtime(manager):
    return create_core(
        library=SimpleNamespace(database=object()),
        preferences={},
        plugin_manager=manager,
    )


def test_source_profiles_and_existing_management_share_owner(manager):
    with runtime(manager) as core:
        scope = PreferenceScope("provider:example", "books")
        client = PluginPreferencesClient(core, scope)
        assert client.get("root") is None
        with pytest.raises(CoreError):
            client.for_operation({"root": "/different-identity"})
        first = client.update({"root": "/books"})
        client.refresh()
        assert manager.sources.get("books").revision == first["revision"]
        assert manager.configuration("source:books")["options"]["root"] == "/books"
        client.create_profile("night", {"root": "/night"})
        client.select_profile("night", expected_revision=None)
        assert manager.sources.get("books").options["root"] == "/night"
        # Existing configuration commands replace the currently selected profile.
        previous = manager.sources.get("books").revision
        core.command(
            "plugins.configure",
            {
                "id": "source:books",
                "plugin": "example",
                "options": {"root": "/administration"},
                "expected_revision": previous,
            },
            command_id="admin-change",
        )
        assert PluginPreferencesClient(core, scope).get("root") == "/administration"
        client.refresh()
        assert client.scope.profile == "default" and client.get("root") == "/books"
        captured = core.plugin_preferences.capture_provider(
            manager.sources.get("books")
        )
        assert captured["target"]["profile"] == "night"
        assert captured["values"]["root"] == "/administration"
        # Generic preference tables never contain copies of provider options.
        import sqlite3

        with (
            contextlib.closing(sqlite3.connect(manager.policy.path)) as connection,
            connection,
        ):
            assert not connection.execute(
                "SELECT 1 FROM sqlite_master WHERE name='preference_profiles'"
            ).fetchone()
        assert (
            manager.sources.get("books", first["revision"]).options["root"] == "/books"
        )


@pytest.mark.parametrize("after_publish", [False, True])
def test_interrupted_profile_publication_is_recoverable(
    manager, monkeypatch, after_publish
):
    from LiuXin_alpha.plugins.management import preference_profiles as provider_profiles

    with runtime(manager) as core:
        client = PluginPreferencesClient(
            core, PreferenceScope("provider:example", "books")
        )
        original = provider_profiles.atomic_json

        def fail(path, value):
            if after_publish:
                original(path, value)
            raise OSError("simulated power failure")

        monkeypatch.setattr(provider_profiles, "atomic_json", fail)
        with pytest.raises(CoreError):
            client.update({"root": "/books"}, command_id="interrupted")
        assert manager.policy.outcome("interrupted")["state"] == "pending"
        monkeypatch.setattr(provider_profiles, "atomic_json", original)
        result = client.update({"root": "/books"}, command_id="interrupted")
        assert result["state"] == "succeeded"
        client.refresh()
        client.set("root", "/later", command_id="later")
        # Replay exact original input (the client still captures original revision).
        original_payload = {
            "scope": "plugin",
            "contribution": "provider:example",
            "instance": "books",
            "profile": "default",
            "expected_revision": None,
            "values": {"root": "/books"},
            "schema_revision": client.snapshot().document()["schema_revision"],
            "application_revision": client.snapshot().document()[
                "application_revision"
            ],
        }
        assert core.command(
            "preferences.update", original_payload, command_id="interrupted"
        )["replayed"]
        assert manager.sources.get("books").options["root"] == "/later"


def test_interrupted_command_cannot_overwrite_independent_source_writer(
    manager, monkeypatch
):
    from LiuXin_alpha.plugins.management import preference_profiles as provider_profiles

    with runtime(manager) as core:
        client = PluginPreferencesClient(
            core, PreferenceScope("provider:example", "books")
        )
        original = provider_profiles.atomic_json

        def fail(*args):
            raise OSError("failure before publication")

        monkeypatch.setattr(provider_profiles, "atomic_json", fail)
        with pytest.raises(CoreError):
            client.update({"root": "/first"}, command_id="interrupted")
        monkeypatch.setattr(provider_profiles, "atomic_json", original)
        manager.sources.configure(
            "books", "example", {"root": "/independent"}, expected_revision=None
        )
        with pytest.raises(CoreError) as exc:
            client.update({"root": "/first"}, command_id="interrupted")
        assert exc.value.code == "configuration_conflict"
        assert manager.sources.get("books").options["root"] == "/independent"
        assert manager.policy.outcome("interrupted")["state"] == "failed"


def test_stale_client_detects_direct_source_update(manager):
    with runtime(manager) as core:
        client = PluginPreferencesClient(
            core, PreferenceScope("provider:example", "books")
        )
        client.update({"root": "/first"})
        client.refresh()
        manager.sources.configure(
            "books",
            "example",
            {"root": "/second"},
            expected_revision=client.snapshot().revision,
        )
        with pytest.raises(CoreError):
            client.set("root", "/stale")
        assert manager.sources.get("books").options["root"] == "/second"


def test_lost_profile_index_cannot_fall_back_to_legacy_selection(manager):
    with runtime(manager) as core:
        bound = PluginPreferencesClient(
            core, PreferenceScope("provider:example", "books")
        )
        # Retain a pre-profile pointer to prove it cannot silently become active.
        manager.sources.configure("books", "example", {"root": "/legacy"})
        bound.refresh()
        bound.create_profile("selected", {"root": "/selected"})
        bound.select_profile("selected", expected_revision=None)
        (manager.sources.directory / "books" / "profiles.json").unlink()
        with pytest.raises(CoreError):
            bound.refresh()
        with pytest.raises(ValueError):
            manager.sources.get("books")
        assert manager.describe("source:books").available is False

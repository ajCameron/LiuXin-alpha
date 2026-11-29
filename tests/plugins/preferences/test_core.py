"""Settings behavior through Core, with no catalogue or plugin startup."""

from types import SimpleNamespace

import pytest

from LiuXin_alpha.core.errors import CoreError
from LiuXin_alpha.core.factory import create_core
from LiuXin_alpha.plugins.management.service import PluginManager
from LiuXin_alpha.plugins.preferences import (
    CapturedPluginPreferences,
    PluginPreferencesClient,
    PreferenceError,
    PreferenceScope,
)
from LiuXin_alpha.plugins.preferences.schema import PreferenceDeclaration


def declaration():
    return PreferenceDeclaration(
        "extension:example",
        {
            "count": {
                "type": "integer",
                "default": 5,
                "minimum": 1,
                "maximum": 20,
                "operation_override": True,
            },
            "labels": {"type": "array", "default": [], "items": {"type": "string"}},
            "language": {
                "type": "string",
                "default": "en",
                "application_default": "language",
            },
            "api_key_env": {"type": "string"},
        },
        application_keys=("language",),
    )


def runtime(path, application=None):
    return create_core(
        library=SimpleNamespace(database=object()),
        preferences={"language": "fr", "private": "not shared"}
        if application is None
        else application,
        plugin_manager=PluginManager(path),
        plugin_preference_declarations=(declaration(),),
    )


def client(core, instance="one", profile=None):
    return PluginPreferencesClient(
        core, PreferenceScope("extension:example", instance, profile)
    )


def exercise(core):
    bound = client(core)
    assert bound.get("count") == 5
    assert bound.application == {"language": "fr"}
    captured = CapturedPluginPreferences(bound.snapshot())
    original = bound.snapshot().document()
    receipt = bound.update({"count": 9, "labels": ["a"]}, command_id="first")
    assert receipt["durable"] and receipt["state"] == "succeeded"
    assert bound.get("count") == 5  # Explicitly captured view until refresh.
    bound.refresh()
    assert bound.get("count") == 9
    labels = bound.get("labels")
    labels.append("other")
    assert bound.get("labels") == ["a"]
    assert captured.get("count") == 5
    with pytest.raises(PreferenceError):
        captured.set("count", 8)
    bound.create_profile("night", {"count": 3}, command_id="night")
    bound.select_profile("night", expected_revision=None, command_id="select-night")
    assert client(core).get("count") == 3
    bound.refresh()
    assert bound.scope.profile == "default" and bound.get("count") == 9
    assert client(core, "two").get("count") == 5
    old = client(core, profile="default")
    bound.set("count", 10, command_id="second")
    with pytest.raises(CoreError) as exc:
        old.set("count", 11)
    assert exc.value.code == "configuration_conflict"
    # A historical receipt cannot revert a later update.
    result = core.command(
        "preferences.update",
        {
            **PreferenceScope("extension:example", "one", "default").payload(),
            "expected_revision": None,
            "schema_revision": original["schema_revision"],
            "application_revision": original["application_revision"],
            "values": {"count": 9, "labels": ["a"]},
        },
        command_id="first",
    )
    assert result["replayed"]
    bound.refresh()
    assert bound.get("count") == 10
    bound.reset(["count"])
    bound.refresh()
    assert bound.get("count") == 5
    return bound


def test_scopes_profiles_receipts_and_copies(tmp_path):
    with runtime(tmp_path / "a") as core:
        exercise(core)
        with runtime(tmp_path / "b") as other:
            assert client(other).scope.profile == "default"
            assert client(other).get("labels") == []
        assert (
            core.query("commands.outcome", {"command_id": "first"})["result"]["state"]
            == "succeeded"
        )


def test_schema_validation_and_namespace_cannot_be_smuggled(tmp_path):
    with runtime(tmp_path) as core:
        bound = client(core)
        for values in (
            {"count": True},
            {"count": 0},
            {"labels": [3]},
            {"scope": "other"},
            {"password": "secret-must-not-echo"},
            {"api_key_env": "actual-secret!"},
        ):
            with pytest.raises(CoreError) as exc:
                bound.update(values)
            assert "secret-must-not-echo" not in str(exc.value)
        assert bound.refresh().revision is None
        assert not core.plugin_manager.policy.outcome("no-such-command")


def test_retirement_preserves_worker_snapshot_and_no_default_fallback(tmp_path):
    with runtime(tmp_path) as core:
        bound = client(core)
        bound.create_profile("temp", {"count": 8})
        temp = bound.with_profile("temp")
        captured = CapturedPluginPreferences(temp.snapshot())
        temp.delete_profile()
        assert captured.get("count") == 8
        with pytest.raises(CoreError):
            temp.refresh()
        with pytest.raises(CoreError):
            bound.delete_profile()
        with pytest.raises(CoreError):
            bound.create_profile("temp", {})


def test_passive_default_read(tmp_path):
    with runtime(tmp_path / "absent") as core:
        assert client(core).get("language") == "fr"
        assert not (tmp_path / "absent").exists()


def test_historical_replay_does_not_depend_on_current_schema(tmp_path):
    from LiuXin_alpha.core.plugin_preferences import PluginPreferencesService

    manager = PluginManager(tmp_path)
    original = PluginPreferencesService(manager, {}, (declaration(),))
    bound = PluginPreferencesClient(
        original, PreferenceScope("extension:example", "one")
    )
    first = bound.set("count", 9, command_id="before-upgrade")
    # The contribution is no longer declared; its completed receipt remains valid.
    replacement = PluginPreferencesService(manager, {})
    bound._transport = replacement
    replay = bound.set("count", 9, command_id="before-upgrade")
    assert replay == {**first, "replayed": True}


def test_bound_client_refuses_scope_redirection_and_reports_capture_capability(
    tmp_path,
):
    with runtime(tmp_path) as core:
        bound = client(core)
        document = bound.snapshot().document()
        captured = CapturedPluginPreferences(document)
        assert captured.snapshot().document()["durable_writes"] is False

        class WrongHost:
            def query(self, *args):
                return {
                    **document,
                    "target": {**document["target"], "instance": "different"},
                }

        with pytest.raises(PreferenceError):
            PluginPreferencesClient(WrongHost(), bound.scope)
        bound._transport = WrongHost()
        with pytest.raises(PreferenceError):
            bound.refresh()
        assert bound.scope.instance == "one"


def test_plugin_preference_routes_honor_core_name_normalization(tmp_path):
    with runtime(tmp_path) as core:
        bound = client(core)
        scope = bound.scope.payload()
        result = core.command(
            " Preferences.Set ",
            {**scope, "key": "count", "value": 8, "expected_revision": None},
        )
        assert core.query(" Preferences.Get ", {**scope, "key": "count"})["value"] == 8
        core.command(
            " Preferences.Delete ",
            {**scope, "key": "count", "expected_revision": result["revision"]},
        )
        assert core.query(" Preferences.Describe ", scope)["values"]["count"] == 5


def test_operation_overrides_are_validated_captured_and_never_persisted(tmp_path):
    with runtime(tmp_path) as core:
        bound = client(core)
        operation = bound.for_operation({"count": 13})
        assert operation.get("count") == 13 and not operation.durable_writes
        assert operation.snapshot().document()["operation_overrides"] == {"count": 13}
        assert bound.get("count") == client(core).get("count") == 5
        assert not core.plugin_manager.policy.path.exists()
        with pytest.raises(PreferenceError):
            operation.set("count", 9)
        with pytest.raises(CoreError):
            bound.for_operation({"count": True})
        bound.set("count", 6)
        with pytest.raises(CoreError):
            bound.for_operation({"count": 14})
        assert operation.get("count") == 13

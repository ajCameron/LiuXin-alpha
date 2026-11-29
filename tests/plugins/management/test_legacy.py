"""Management retains the existing legacy owner and notices intervening edits."""

import pytest

from LiuXin_alpha.plugins.management.models import PluginManagementError


@pytest.fixture
def legacy(manager, monkeypatch):
    from LiuXin_alpha.plugins import configuration
    from LiuXin_alpha.utils.config.config_base import Config, ConfigProxy

    owner = Config("customize", base_path=str(manager.directory))
    for name, default in (
        ("plugins", {}),
        ("plugin_customization", {}),
        ("enabled_plugins", set()),
        ("disabled_plugins", set()),
    ):
        owner.add_opt(name, default=default)
    monkeypatch.setattr(configuration, "config", ConfigProxy(owner))
    monkeypatch.setattr(configuration, "_configuration_stamp", None)
    return owner


IDENTITY = "application:Amazon.com"


def test_legacy_configuration_redaction_cas_and_historical_replay(manager, legacy):
    current = manager.configuration(IDENTITY)
    assert current["customization"] == ""
    payload = {
        "id": IDENTITY,
        "expected_revision": current["revision"],
        "customization": "  secret customization  ",
    }
    receipt = manager.change("configure", payload, "customize")
    assert legacy.parse().plugin_customization == {"Amazon.com": "secret customization"}
    displayed = manager.configuration(IDENTITY)
    assert displayed["customization"] == "<redacted>"
    assert displayed["revision"] == receipt["revision"]

    legacy.set("plugin_customization", {"Amazon.com": "external", "other": "keep"})
    replay = manager.change("configure", payload, "customize")
    assert replay == {**receipt, "replayed": True}
    assert legacy.parse().plugin_customization["Amazon.com"] == "external"
    with pytest.raises(PluginManagementError, match="revision changed"):
        manager.change("configure", payload, "stale")

    payload["expected_revision"] = manager.configuration(IDENTITY)["revision"]
    manager.change("configure", payload, "updated")
    assert legacy.parse().plugin_customization["other"] == "keep"


def test_legacy_edit_between_prepare_and_apply_is_rejected(
    manager, legacy, monkeypatch
):
    original_apply = manager._apply

    def intervening_edit(connection, intent):
        legacy.set("plugin_customization", {"Amazon.com": "external"})
        return original_apply(connection, intent)

    monkeypatch.setattr(manager, "_apply", intervening_edit)
    payload = {
        "id": IDENTITY,
        "expected_revision": manager.configuration(IDENTITY)["revision"],
        "customization": "proposed",
    }
    with pytest.raises(PluginManagementError, match="Customization changed"):
        manager.change("configure", payload, "racing")
    assert legacy.parse().plugin_customization["Amazon.com"] == "external"
    assert manager.policy.outcome("racing")["state"] == "failed"


def test_legacy_enable_disable_preserves_unrelated_external_edits(manager, legacy):
    manager.change("disable", {"id": IDENTITY}, "disable")
    assert "Amazon.com" in legacy.parse().disabled_plugins
    assert not manager.describe(IDENTITY).enabled
    legacy.set("disabled_plugins", {"Amazon.com", "other"})
    receipt = manager.change("enable", {"id": IDENTITY}, "enable")
    assert receipt["reopen_required"]
    settings = legacy.parse()
    assert settings.disabled_plugins == {"other"}
    assert settings.enabled_plugins == {"Amazon.com"}
    manager.change("disable", {"id": IDENTITY}, "disable")
    assert manager.describe(IDENTITY).enabled

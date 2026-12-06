"""The old and new namespaces share contracts and process-local observations."""

import importlib
from contextlib import contextmanager

import pytest


@pytest.mark.parametrize(
    "old,new,names",
    [
        ("plugins.cli", "cli", ("CliCommandContext", "CommandCoreClient")),
        (
            "plugins.preferences",
            "preferences",
            ("PreferenceScope", "PreferenceError", "PluginPreferencesClient"),
        ),
        (
            "plugins.registry",
            "registry",
            ("PluginRegistry", "PluginRegistration", "PluginRegistryError"),
        ),
        (
            "providers.api",
            "providers.api",
            ("ProviderAPI", "ProviderRecordRef", "ProviderUnavailable"),
        ),
        (
            "plugins.provider_host",
            "providers.plugin",
            ("ProviderPlugin", "ProviderFactory"),
        ),
        (
            "utils.config.secret_references",
            "secret_references",
            ("validate_secret_references",),
        ),
    ],
)
def test_old_imports_are_the_same_objects(old, new, names):
    legacy = importlib.import_module("LiuXin_alpha." + old)
    sdk = importlib.import_module("liuxin_alpha_plugins." + new)
    for name in names:
        assert getattr(legacy, name) is getattr(sdk, name)


def test_observations_share_one_store():
    from liuxin_alpha_plugins import availability as sdk

    from LiuXin_alpha.plugins import availability as legacy

    legacy.observe("compat:old", "discovery", "found")
    sdk.observe("compat:new", "initialization", "ready")
    assert legacy.observations() == sdk.observations()
    assert {row.identity for row in sdk.observations()} >= {"compat:old", "compat:new"}


def test_sdk_specification_is_accepted_by_legacy_host():
    from liuxin_alpha_plugins.providers.plugin import ProviderPlugin

    from LiuXin_alpha.plugins.provider_host import load_provider_plugin
    from LiuXin_alpha.plugins.registry import (
        ImplementationReference,
        PluginDescription,
        PluginRegistration,
        PluginRegistry,
    )

    @contextmanager
    def factory(*args):
        raise AssertionError("Passive loading must not open the provider")
        yield

    spec = ProviderPlugin("example", factory)
    registration = PluginRegistration(
        PluginDescription("provider:example", "example", "provider"),
        ImplementationReference("example:plugin", lambda: spec),
    )
    snapshot = PluginRegistry((lambda: (registration,),)).refresh()
    assert load_provider_plugin("example", snapshot=snapshot) is spec

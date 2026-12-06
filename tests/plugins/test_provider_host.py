"""Check install discovery, explicit selection and provider lifetime rollback."""

from contextlib import contextmanager
from importlib import metadata
from types import SimpleNamespace

import pytest
from liuxin_alpha_plugins.providers.api import ProviderUnavailable
from liuxin_alpha_plugins.providers.snapshot import SnapshotProvider

from LiuXin_alpha.plugins import provider_host as host


def entry(name, load):
    return SimpleNamespace(
        name=name, value="example.plugin:plugin", load=load, dist=None
    )


def fixture_plugin(events):
    @contextmanager
    def factory(provider_id, options):
        events.append(("open", provider_id))
        try:
            if options.get("fail"):
                raise RuntimeError("secret-token")
            yield SnapshotProvider(
                provider_id=provider_id, snapshot_id="v1", records=[]
            )
        finally:
            events.append(("close", provider_id))

    return host.ProviderPlugin("example", factory)


def test_discovery_and_disabled_configuration_never_import(monkeypatch):
    def forbidden():
        pytest.fail("Unselected plugin imported")

    monkeypatch.setattr(
        metadata,
        "entry_points",
        lambda **kw: (
            []
            if kw.get("group") != "liuxin.providers"
            else [entry("example", forbidden)]
        ),
    )
    assert host.installed_provider_plugins()[0].name == "example"
    with host.open_provider_plugins(
        [host.ProviderConfiguration("example", "disabled", enabled=False)]
    ) as providers:
        assert providers == ()


def test_two_instances_share_factory_but_have_separate_lifetimes(monkeypatch):
    events = []
    spec = fixture_plugin(events)

    def load():
        events.append("load")
        return spec

    monkeypatch.setattr(
        metadata,
        "entry_points",
        lambda **kw: (
            [] if kw.get("group") != "liuxin.providers" else [entry("example", load)]
        ),
    )
    with host.open_provider_plugins(
        [
            host.ProviderConfiguration("example", "one"),
            host.ProviderConfiguration("example", "two"),
        ]
    ) as providers:
        assert [p.description.provider_id for p in providers] == ["one", "two"]
        assert events == ["load", ("open", "one"), ("open", "two")]
    assert events[-2:] == [("close", "two"), ("close", "one")]


def test_partial_startup_is_rolled_back_without_leaking_credentials(monkeypatch):
    events = []
    monkeypatch.setattr(
        metadata,
        "entry_points",
        lambda **kw: (
            []
            if kw.get("group") != "liuxin.providers"
            else [entry("example", lambda: fixture_plugin(events))]
        ),
    )
    with pytest.raises(
        ProviderUnavailable, match="^Configured Provider plugin could not be opened.$"
    ):
        with host.open_provider_plugins(
            [
                host.ProviderConfiguration("example", "one"),
                host.ProviderConfiguration("example", "two", {"fail": True}),
            ]
        ):
            pytest.fail("Failed composition exposed")
    assert events[-2:] == [("close", "two"), ("close", "one")]


@pytest.mark.parametrize("count", [0, 2])
def test_missing_or_ambiguous_contribution_fails_before_import(monkeypatch, count):
    monkeypatch.setattr(
        metadata,
        "entry_points",
        lambda **kw: (
            []
            if kw.get("group") != "liuxin.providers"
            else [entry("example", lambda: pytest.fail("loaded"))] * count
        ),
    )
    with pytest.raises(ValueError, match="exactly one"):
        with host.open_provider_plugins([host.ProviderConfiguration("example", "one")]):
            pass


def test_zip_uses_same_contract_and_does_not_silently_shadow_wheel(monkeypatch):
    events = []
    spec = fixture_plugin(events)
    zip_plugin = SimpleNamespace(provider_plugins=lambda: (spec,))
    monkeypatch.setattr(metadata, "entry_points", lambda **kw: [])
    with host.open_provider_plugins(
        [host.ProviderConfiguration("example", "one")], zip_plugins=[zip_plugin]
    ) as providers:
        assert len(providers) == 1
    monkeypatch.setattr(
        metadata,
        "entry_points",
        lambda **kw: (
            []
            if kw.get("group") != "liuxin.providers"
            else [entry("example", lambda: spec)]
        ),
    )
    with pytest.raises(ValueError, match="exactly one"):
        with host.open_provider_plugins(
            [host.ProviderConfiguration("example", "one")], zip_plugins=[zip_plugin]
        ):
            pass


def test_duplicate_instance_ids_are_rejected_before_discovery(monkeypatch):
    monkeypatch.setattr(metadata, "entry_points", lambda **kw: pytest.fail("discovery"))
    with pytest.raises(ValueError, match="Duplicate"):
        with host.open_provider_plugins(
            [host.ProviderConfiguration("example", "one")] * 2
        ):
            pass


@pytest.mark.parametrize(
    "result", [object(), host.ProviderPlugin("wrong-name", lambda *_: None)]
)
def test_invalid_entry_points_are_rejected(monkeypatch, result):
    monkeypatch.setattr(
        metadata,
        "entry_points",
        lambda **kw: (
            []
            if kw.get("group") != "liuxin.providers"
            else [entry("example", lambda: result)]
        ),
    )
    with pytest.raises(ProviderUnavailable):
        with host.open_provider_plugins([host.ProviderConfiguration("example", "one")]):
            pass


def test_provider_context_closes_after_core_construction_failure(monkeypatch):
    events = []
    monkeypatch.setattr(
        metadata,
        "entry_points",
        lambda **kw: (
            []
            if kw.get("group") != "liuxin.providers"
            else [entry("example", lambda: fixture_plugin(events))]
        ),
    )
    with pytest.raises(RuntimeError, match="core failed"):
        with host.open_provider_plugins([host.ProviderConfiguration("example", "one")]):
            raise RuntimeError("core failed")
    assert events[-1] == ("close", "one")

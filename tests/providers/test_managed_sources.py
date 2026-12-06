"""Immutable configurations, credential references and refresh crash receipts."""

from contextlib import contextmanager

import pytest
from liuxin_alpha_plugins.providers.api import (
    BaseProvider,
    ProviderDescription,
    ProviderRecordRef,
    ProviderUnavailable,
    SourceRecord,
)
from liuxin_alpha_plugins.providers.index import IndexedProvider, build_index
from liuxin_alpha_plugins.providers.plugin import ProviderPlugin

from LiuXin_alpha.plugins.provider_sources import ProviderSources


@pytest.mark.parametrize(
    "options",
    [
        {"password": "secret"},
        {"api_key": "secret"},
        {"nested": [{"access_token": "secret"}]},
        {"url": "https://user:pass@example.test/"},
        {"url": "HTTPS://user:pass@example.test/"},
        {"url": " \tHTTPS://example.test/?token=secret"},
        {"url": "//user:pass@example.test/"},
        {"url": "https://example.test/?token=secret"},
        {"password_env": "NOT VALID"},
    ],
)
def test_credentials_must_be_environment_references(tmp_path, options):
    with pytest.raises(ValueError):
        ProviderSources(tmp_path).configure("source", "test", options)
    assert not list(tmp_path.rglob("*.json"))


def test_factory_gets_credentials_but_files_do_not(tmp_path, monkeypatch):
    seen = []

    @contextmanager
    def factory(pid, options):
        seen.append(options)

        class Source(BaseProvider):
            description = ProviderDescription(pid, "test", "Test")

        yield Source()

    monkeypatch.setattr(
        "LiuXin_alpha.plugins.provider_sources.load_provider_plugin",
        lambda name: ProviderPlugin("test", factory),
    )
    sources = ProviderSources(tmp_path)
    first = sources.configure("source", "test", {"api_key_env": "TEST_PROVIDER_KEY"})
    with pytest.raises(ProviderUnavailable, match="credential"):
        with sources.open("source"):
            pass
    monkeypatch.setenv("TEST_PROVIDER_KEY", "literal-secret")
    with sources.open("source", first.revision):
        assert seen[-1]["api_key"] == "literal-secret"
    assert all("literal-secret" not in p.read_text() for p in tmp_path.rglob("*.json"))
    second = sources.configure("source", "test", {})
    assert sources.get("source").revision == second.revision
    assert sources.get("source", first.revision).options == {
        "api_key_env": "TEST_PROVIDER_KEY"
    }


def test_refresh_keeps_pinned_snapshots_and_replays_without_rebuilding(
    tmp_path, monkeypatch
):
    calls = []

    @contextmanager
    def factory(pid, options):
        p = IndexedProvider(pid, options["catalogue"])
        try:
            yield p
        finally:
            p.close()

    def refresh(pid, options, destination, check):
        calls.append(destination)
        return build_index(
            destination,
            [(SourceRecord(ProviderRecordRef(pid, "book", str(len(calls)))), ())],
            kind="test",
        )

    monkeypatch.setattr(
        "LiuXin_alpha.plugins.provider_sources.load_provider_plugin",
        lambda name: ProviderPlugin("test", factory, refresh=refresh),
    )
    sources = ProviderSources(tmp_path)
    config = sources.configure("source", "test", {})
    first = sources.refresh("source", operation_id="first")
    with sources.open("source", config.revision, first["snapshot"]) as old:
        second = sources.refresh("source", operation_id="second")
        assert old.enumerate_records().items[0].ref.external_id == "1"
        assert sources.refresh("source", operation_id="second") == second
        assert len(calls) == 2
    with sources.open("source") as current:
        assert current.enumerate_records().items[0].ref.external_id == "2"
    assert len(list((tmp_path / "source" / "snapshots").rglob("*.sqlite"))) == 2
    sources.refresh("source", operation_id="first")
    assert sources.get("source").snapshot == "second"


def test_cancelled_refresh_preserves_previous_snapshot(tmp_path, monkeypatch):
    from LiuXin_alpha.plugins.provider_builtins import local_files

    root = tmp_path / "source"
    root.mkdir()
    (root / "book.txt").write_text("One\n\nBook.")
    sources = ProviderSources(tmp_path / "state")
    sources.configure("books", "local-files", {"root": str(root)})
    monkeypatch.setattr(
        "LiuXin_alpha.plugins.provider_sources.load_provider_plugin",
        lambda name: local_files,
    )
    original = sources.refresh("books", operation_id="first")
    calls = []

    def cancel():
        calls.append(True)
        if len(calls) == 3:
            raise RuntimeError("cancelled")

    with pytest.raises(RuntimeError, match="cancelled"):
        sources.refresh("books", operation_id="second", check=cancel)
    assert sources.get("books").snapshot == original["snapshot"]
    assert (
        len(list((tmp_path / "state" / "books" / "snapshots").rglob("*.sqlite"))) == 1
    )


def test_opds_search_template_is_a_safe_configured_option(tmp_path):
    sources = ProviderSources(tmp_path)
    config = sources.configure(
        "feed",
        "opds",
        {
            "url": "https://feed.test/",
            "search_url": "https://feed.test/search?q={searchTerms}",
            "password_env": "FEED_PASSWORD",
        },
    )
    assert "{searchTerms}" in config.options["search_url"]
    with pytest.raises(ValueError):
        sources.configure(
            "feed",
            "opds",
            {"search_url": "https://feed.test/search?q={searchTerms}&key=secret"},
        )


def test_refresh_recovers_receipt_saved_before_activation(tmp_path, monkeypatch):
    from LiuXin_alpha.plugins import provider_sources
    from LiuXin_alpha.plugins.provider_builtins import local_files

    root = tmp_path / "source"
    root.mkdir()
    (root / "book.txt").write_text("One\n\nBook.")
    sources = ProviderSources(tmp_path / "state")
    sources.configure("books", "local-files", {"root": str(root)})
    monkeypatch.setattr(provider_sources, "load_provider_plugin", lambda _: local_files)
    first = sources.refresh("books", operation_id="first")
    real_write = provider_sources.atomic_json

    def lost_activation(path, value):
        if path.name == "active.json":
            raise OSError("simulated loss before activation")
        real_write(path, value)

    monkeypatch.setattr(provider_sources, "atomic_json", lost_activation)
    with pytest.raises(OSError, match="activation"):
        sources.refresh("books", operation_id="second")
    assert sources.get("books").snapshot == first["snapshot"]
    assert (
        len(list((tmp_path / "state" / "books" / "snapshots").rglob("*.sqlite"))) == 2
    )
    # Remove the input: successful replay must use the finished snapshot/receipt.
    (root / "book.txt").unlink()
    monkeypatch.setattr(provider_sources, "atomic_json", real_write)
    second = sources.refresh("books", operation_id="second")
    assert sources.get("books").snapshot == second["snapshot"]
    with sources.open("books") as source:
        assert len(source.enumerate_records().items) == 1


def test_refresh_receipt_is_bound_to_captured_settings(tmp_path, monkeypatch):
    from LiuXin_alpha.plugins.provider_builtins import local_files
    from LiuXin_alpha.plugins.provider_host import standalone_preferences

    root = tmp_path / "books"
    root.mkdir()
    (root / "book.txt").write_text("One\n\nText.")
    sources = ProviderSources(tmp_path / "managed")
    config = sources.configure("books", "local-files", {"root": str(root)})
    saved = (
        standalone_preferences(
            "local-files", "books", config.options, revision=config.revision
        )
        .snapshot()
        .document()
    )
    monkeypatch.setattr(
        "LiuXin_alpha.plugins.provider_sources.load_provider_plugin",
        lambda name: local_files,
    )
    receipt = sources.refresh("books", preferences=saved, operation_id="captured")
    assert (
        sources.refresh("books", preferences=saved, operation_id="captured") == receipt
    )
    with pytest.raises(ProviderUnavailable):
        sources.refresh(
            "books",
            preferences={**saved, "application": {"language": "de"}},
            operation_id="captured",
        )

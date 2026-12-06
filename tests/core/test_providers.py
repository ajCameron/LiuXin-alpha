"""Exercise Provider browsing through real Core composition and HTTP dispatch."""

from dataclasses import asdict
from types import SimpleNamespace

import pytest
from liuxin_alpha_plugins.providers.api import (
    BaseProvider,
    ExternalAssetDescriptor,
    ExternalIdentifier,
    MetadataClaim,
    PartialDate,
    ProviderAssetRef,
    ProviderDescription,
    ProviderRecordRef,
    SourceRecord,
)
from liuxin_alpha_plugins.providers.snapshot import SnapshotProvider

from LiuXin_alpha.core import CoreHttpDaemon, CoreRuntime, RemoteCoreClient
from LiuXin_alpha.core.authorization import CoreTransportPolicy
from LiuXin_alpha.core.errors import CoreError
from LiuXin_alpha.core.factory import create_core
from LiuXin_alpha.core.proxies.remote import RemoteProxyError


def provider():
    records = [
        SourceRecord(
            ProviderRecordRef("local-books", "title", f" {i} "),
            (
                MetadataClaim("title", f"Novel {i}"),
                MetadataClaim("date", PartialDate(2026, 11)),
            ),
            (ExternalIdentifier("isbn", "one"),),
        )
        for i in range(5)
    ]
    assets = [
        ExternalAssetDescriptor(
            ProviderAssetRef("local-books", "asset"), records[0].ref
        )
    ]
    return SnapshotProvider(
        provider_id="local-books", snapshot_id="2026-11", records=records, assets=assets
    )


def runtime_with(*providers):
    # Any accidental canonical access fails: this graph exposes no read/write API.
    return create_core(
        library=SimpleNamespace(database=object()), providers=providers, preferences={}
    )


def test_factory_and_direct_runtime_install_passive_empty_registry():
    for runtime in (
        runtime_with(),
        CoreRuntime(library=SimpleNamespace(database=object()), preferences={}),
    ):
        try:
            assert runtime.query("providers.list") == {"providers": []}
        finally:
            runtime.shutdown()


def test_factory_browses_provider_with_a_real_catalogue_without_importing(db):
    """The LibraryServices composition path also retains the supplied instances."""
    before = db.get_record_count("works")
    runtime = create_core(
        database=db,
        providers=(provider(),),
        enable_maintenance=False,
        enable_storage_manager=False,
    )
    try:
        exercise(runtime)
        assert db.get_record_count("works") == before
    finally:
        runtime.shutdown()
    # The factory graph owns its wrappers, but the supplied database is borrowed.
    assert db.get_record_count("works") == before


def exercise(client):
    """The same requests and shapes work locally and over HTTP."""
    descriptions = client.query("providers.list")["providers"]
    assert descriptions[0]["provider_id"] == "local-books"
    assert (
        client.query("providers.describe", {"provider_id": "local-books"})
        == descriptions[0]
    )
    first = client.query(
        "providers.search", {"provider_id": "local-books", "query": "Novel", "limit": 2}
    )
    assert first["status"] == "more"
    assert first["items"][0]["claims"][1]["value"] == {
        "year": 2026,
        "month": 11,
        "day": None,
    }
    rest = client.query(
        "providers.search",
        {
            "provider_id": "local-books",
            "query": "Novel",
            "cursor": first["next_cursor"],
        },
    )
    assert rest["status"] == "complete"
    assert len(first["items"] + rest["items"]) == 5
    for row in first["items"] + rest["items"]:
        assert client.query("providers.get_record", {"ref": row["ref"]}) == row
    assert (
        len(
            client.query(
                "providers.lookup",
                {
                    "provider_id": "local-books",
                    "identifier": {"namespace": "isbn", "value": "one"},
                },
            )["items"]
        )
        == 5
    )
    assert (
        len(
            client.query("providers.enumerate", {"provider_id": "local-books"})["items"]
        )
        == 5
    )
    assert (
        len(
            client.query("providers.assets", {"ref": first["items"][0]["ref"]})["items"]
        )
        == 1
    )


def test_end_to_end_local_and_http_without_database_or_storage_access():
    runtime = runtime_with(provider())
    daemon = CoreHttpDaemon(
        runtime, policy=CoreTransportPolicy.trusted("providers-test")
    )
    try:
        exercise(runtime)
        daemon.start()
        host, port = daemon.server_address
        client = RemoteCoreClient(
            endpoint=f"http://{host}:{port}", bearer_token="providers-test"
        )
        exercise(client)
    finally:
        daemon.stop()
        runtime.shutdown()


@pytest.mark.parametrize(
    "name,payload",
    [
        (
            "providers.search",
            {"provider_id": "local-books", "query": "Novel", "limit": True},
        ),
        (
            "providers.search",
            {"provider_id": "local-books", "query": "Novel", "limit": 0},
        ),
        (
            "providers.get_record",
            {"ref": {"provider_id": "local-books", "external_id": " 0 "}},
        ),
        (
            "providers.get_record",
            {
                "ref": {
                    "provider_id": "local-books",
                    "kind": "title",
                    "external_id": " 0 ",
                    "extra": 1,
                }
            },
        ),
        (
            "providers.enumerate",
            {"provider_id": "local-books", "cursor": {"token": "1"}},
        ),
        (
            "providers.lookup",
            {
                "provider_id": "local-books",
                "identifier": {"namespace": "isbn", "value": 1},
            },
        ),
    ],
)
def test_invalid_payloads_have_stable_errors(name, payload):
    runtime = runtime_with(provider())
    try:
        with pytest.raises(CoreError) as failure:
            runtime.query(name, payload)
        assert failure.value.code == "invalid_payload"
    finally:
        runtime.shutdown()


def test_error_codes_survive_dispatch():
    runtime = runtime_with(provider())
    try:
        with pytest.raises(CoreError) as failure:
            runtime.query(
                "providers.get_record",
                {"ref": asdict(ProviderRecordRef("local-books", "title", "missing"))},
            )
        assert failure.value.code == "provider_record_not_found"
        with pytest.raises(CoreError) as failure:
            runtime.query("providers.describe", {"provider_id": "missing"})
        assert failure.value.code == "provider_not_found"
    finally:
        runtime.shutdown()


def test_route_normalization_does_not_rewrite_source_values():
    """Core normalizes route names while keeping the request envelope unchanged."""
    runtime = runtime_with(provider())
    try:
        assert runtime.query(" PROVIDERS.LIST ") == runtime.query("providers.list")
        ref = asdict(ProviderRecordRef("local-books", "title", " 0 "))
        assert runtime.query(" PROVIDERS.GET_RECORD ", {"ref": ref})["ref"] == ref
    finally:
        runtime.shutdown()


def test_anonymous_http_cannot_trigger_provider_io():
    class Counting(BaseProvider):
        description = ProviderDescription("counter", "test", "Test")
        calls = 0

        def get_record(self, ref):
            self.calls += 1
            return SourceRecord(ref)

    instance = Counting()
    runtime = runtime_with(instance)
    daemon = CoreHttpDaemon(runtime)
    try:
        daemon.start()
        host, port = daemon.server_address
        client = RemoteCoreClient(endpoint=f"http://{host}:{port}")
        with pytest.raises(RemoteProxyError):
            client.query(
                "providers.get_record",
                {"ref": asdict(ProviderRecordRef("counter", "title", "1"))},
            )
        assert instance.calls == 0
    finally:
        daemon.stop()
        runtime.shutdown()


def test_borrowed_provider_lifetime_and_passive_listing():
    class Borrowed(BaseProvider):
        reads = 0
        closes = 0
        descriptions = 0

        @property
        def description(self):
            self.descriptions += 1
            return ProviderDescription("borrowed", "test", "Test")

        def get_record(self, ref):
            self.reads += 1
            return SourceRecord(ref)

        def close(self):
            self.closes += 1

    instance = Borrowed()
    runtime = runtime_with(instance)
    runtime.query("providers.list")
    runtime.query("providers.describe", {"provider_id": "borrowed"})
    runtime.shutdown()
    assert (instance.descriptions, instance.reads, instance.closes) == (1, 0, 0)

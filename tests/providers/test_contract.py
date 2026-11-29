"""Regress source fidelity, instance identity and bounded pagination failures."""

from dataclasses import replace

import pytest

from LiuXin_alpha.providers.api import (
    BaseProvider,
    ExternalAssetDescriptor,
    ExternalDigest,
    ExternalIdentifier,
    ExternalLocation,
    MetadataClaim,
    PartialDate,
    ProviderAssetRef,
    ProviderCapabilities,
    ProviderContractError,
    ProviderCursor,
    ProviderCursorError,
    ProviderDescription,
    ProviderNotFound,
    ProviderPage,
    ProviderRecordNotFound,
    ProviderRecordRef,
    ProviderUnavailable,
    ProviderUnsupported,
    RecordRelation,
    SourceRecord,
)
from LiuXin_alpha.providers.paging import request_scope
from LiuXin_alpha.providers.registry import ProviderRegistry
from LiuXin_alpha.providers.snapshot import SnapshotProvider


def source(provider_id="books", snapshot="edition-1", count=31):
    """Use one publication with many distinct titles sharing its identifier."""
    publication = ProviderRecordRef(provider_id, "publication", "200")
    records = [SourceRecord(publication, (MetadataClaim("title", "Anthology"),))]
    for index in range(count):
        records.append(
            SourceRecord(
                ProviderRecordRef(provider_id, "title", str(index)),
                (
                    MetadataClaim("title", f"Needle {index}"),
                    MetadataClaim("date", PartialDate(1965, 8)),
                ),
                (ExternalIdentifier("isbn", "shared"),),
                (RecordRelation("published-in", publication),),
            )
        )
    return SnapshotProvider(
        provider_id=provider_id, snapshot_id=snapshot, records=records
    )


@pytest.mark.parametrize("limit", [1, 7, 20, 100, 1000])
@pytest.mark.parametrize("operation", ["search", "lookup", "enumerate_records"])
def test_every_result_round_trips_without_collapsing_publication_members(
    limit, operation
):
    registry = ProviderRegistry([source()])
    args = {
        "search": ("Needle",),
        "lookup": (ExternalIdentifier("isbn", "shared"),),
        "enumerate_records": (),
    }[operation]
    cursor = None
    records = []
    while True:
        page = getattr(registry, operation)("books", *args, cursor=cursor, limit=limit)
        assert len(page.items) <= limit
        for record in page.items:
            assert registry.get_record(record.ref) == record
        records.extend(page.items)
        if page.status == "complete":
            assert page.next_cursor is None
            break
        assert page.status == "more"
        assert page.next_cursor != cursor
        cursor = page.next_cursor
    assert len(records) == (32 if operation == "enumerate_records" else 31)
    assert len({record.ref for record in records}) == len(records)
    assert {
        record.claims[1].value for record in records if record.ref.kind == "title"
    } == {PartialDate(1965, 8)}


def test_configured_instances_of_one_kind_remain_independent():
    registry = ProviderRegistry([source("one"), source("two")])
    assert [d.provider_id for d in registry.descriptions()] == ["one", "two"]
    assert {d.kind for d in registry.descriptions()} == {"snapshot"}
    assert (
        registry.get_record(ProviderRecordRef("two", "title", "0")).ref.provider_id
        == "two"
    )
    with pytest.raises(ValueError, match="Duplicate"):
        ProviderRegistry([source(), source()])
    with pytest.raises(ProviderNotFound):
        registry.describe("missing")


def test_opaque_values_and_digest_case_survive_all_read_paths():
    ref = ProviderRecordRef("books", "title", " key ")
    identifier = ExternalIdentifier("foreign", " Value ")
    record = SourceRecord(ref, (MetadataClaim("title", " title "),), (identifier,))
    asset = ExternalAssetDescriptor(
        ProviderAssetRef("books", " asset "),
        ref,
        digests=(ExternalDigest("sha256", "AbCd==", "base64"),),
        locations=(ExternalLocation("custom", " location "),),
    )
    registry = ProviderRegistry(
        [
            SnapshotProvider(
                provider_id="books",
                snapshot_id=" snapshot ",
                records=[record],
                assets=[asset],
            )
        ]
    )
    assert registry.lookup("books", identifier).items == (record,)
    assert registry.lookup("books", ExternalIdentifier("foreign", "Value")).items == ()
    assert registry.get_record(ref) == record
    assert registry.assets(ref).items == (asset,)
    cursor = ProviderCursor("books", "snapshot", "search", " scope ", " token ")
    assert cursor.scope == " scope " and cursor.token == " token "


@pytest.mark.parametrize(
    "changes",
    [
        {"provider_id": "other"},
        {"snapshot_id": "edition-2"},
        {"operation": "enumerate_records"},
        {"scope": "wrong"},
        {"token": "-1"},
        {"token": "0"},
        {"token": "999"},
        {"token": " 1 "},
        {"token": "١"},
        {"token": "9" * 5000},
    ],
)
def test_misbound_and_malformed_cursors_fail(changes):
    registry = ProviderRegistry([source()])
    cursor = registry.search("books", "Needle", limit=1).next_cursor
    with pytest.raises(ProviderCursorError):
        registry.search("books", "Needle", cursor=replace(cursor, **changes))


def test_continuation_cannot_switch_query_or_snapshot_but_can_change_page_size():
    first = ProviderRegistry([source()])
    cursor = first.search("books", "Needle", limit=1).next_cursor
    with pytest.raises(ProviderCursorError):
        first.search("books", "Needle 2", cursor=cursor)
    second = ProviderRegistry([source(snapshot="edition-2")])
    with pytest.raises(ProviderCursorError):
        second.search("books", "Needle", cursor=cursor)
    assert len(first.search("books", "Needle", cursor=cursor, limit=5).items) == 5


@pytest.mark.parametrize("limit", [0, -1, 1001, True, 1.0, "10", None])
def test_invalid_limits_fail_before_adapter_execution(limit):
    class NeverCalled(BaseProvider):
        description = ProviderDescription(
            "books", "test", "Test", ProviderCapabilities(search=True)
        )

        def search(self, *args, **kwargs):
            pytest.fail("Invalid page size reached the adapter")

    with pytest.raises(ValueError):
        ProviderRegistry([NeverCalled()]).search("books", "anything", limit=limit)


def test_optional_capabilities_and_unknown_records_have_typed_errors():
    registry = ProviderRegistry([BaseOnly()])
    with pytest.raises(ProviderUnsupported):
        registry.search("books", "x")
    with pytest.raises(ProviderRecordNotFound):
        registry.get_record(ProviderRecordRef("books", "title", "missing"))


class BaseOnly(BaseProvider):
    description = ProviderDescription("books", "test", "Test")

    def get_record(self, ref):
        raise ProviderRecordNotFound("No such source record.")


def test_unexpected_adapter_errors_do_not_leak_connection_secrets():
    class Broken(BaseOnly):
        def get_record(self, ref):
            raise OSError("password=do-not-publish")

    with pytest.raises(ProviderUnavailable) as failure:
        ProviderRegistry([Broken()]).get_record(
            ProviderRecordRef("books", "title", "1")
        )
    assert "do-not-publish" not in str(failure.value)
    assert isinstance(failure.value.__cause__, OSError)


@pytest.mark.parametrize(
    "fault", ["wrong-ref", "oversized", "wrong-type", "wrong-snapshot", "wrong-cursor"]
)
def test_adapter_contract_violations_fail_at_host_boundary(fault):
    original = source()

    class Broken(BaseOnly):
        description = original.description

        def get_record(self, ref):
            return original.get_record(ProviderRecordRef("books", "title", "1"))

        def search(self, query, *, limit, cursor):
            page = original.search(query, limit=limit)
            if fault == "oversized":
                return original.search(query, limit=limit + 1)
            if fault == "wrong-type":
                return replace(
                    page,
                    items=(
                        ExternalAssetDescriptor(
                            ProviderAssetRef("books", "a"), page.items[0].ref
                        ),
                    ),
                )
            if fault == "wrong-snapshot":
                return replace(
                    page,
                    snapshot_id="wrong",
                    next_cursor=replace(page.next_cursor, snapshot_id="wrong"),
                )
            return replace(page, next_cursor=replace(page.next_cursor, scope="wrong"))

    registry = ProviderRegistry([Broken()])
    with pytest.raises(ProviderContractError):
        if fault == "wrong-ref":
            registry.get_record(ProviderRecordRef("books", "title", "0"))
        else:
            registry.search("books", "Needle", limit=1)


def test_explicit_truncation_is_preserved_instead_of_claiming_completion():
    class Limited(BaseOnly):
        description = ProviderDescription(
            "books", "test", "Test", ProviderCapabilities(search=True)
        )

        def search(self, query, **kwargs):
            return ProviderPage("books", (), "truncated")

    assert ProviderRegistry([Limited()]).search("books", "x").status == "truncated"


def test_models_detach_mutable_sequences_and_reject_ambiguous_pages():
    claims = [MetadataClaim("title", "Before")]
    record = SourceRecord(ProviderRecordRef("books", "title", "1"), claims)
    claims.clear()
    assert record.claims[0].value == "Before"
    with pytest.raises(ValueError, match="duplicate"):
        ProviderPage("books", (record, record), "complete")
    with pytest.raises(ValueError, match="cursor"):
        ProviderPage("books", (record,), "more")
    with pytest.raises(ValueError, match="Duplicate"):
        SnapshotProvider(provider_id="books", snapshot_id="1", records=[record, record])


@pytest.mark.parametrize(
    "parts",
    [
        (1965, None, 2),
        (1965, 2, 30),
        (1965, 0, None),
        (True, None, None),
        (1965, True, None),
    ],
)
def test_invalid_partial_dates_are_rejected(parts):
    with pytest.raises(ValueError):
        PartialDate(*parts)


def test_empty_snapshot_is_exhausted_without_a_cursor():
    provider = SnapshotProvider(provider_id="empty", snapshot_id="1", records=[])
    assert provider.enumerate_records() == ProviderPage(
        "empty", (), "complete", "1", total_hint=0
    )


def test_asset_pages_and_record_kind_collisions():
    title = SourceRecord(ProviderRecordRef("books", "title", "1"))
    pub = SourceRecord(ProviderRecordRef("books", "publication", "1"))
    assets = [
        ExternalAssetDescriptor(ProviderAssetRef("books", str(i)), title.ref)
        for i in range(5)
    ]
    registry = ProviderRegistry(
        [
            SnapshotProvider(
                provider_id="books",
                snapshot_id="1",
                records=[title, pub],
                assets=assets,
            )
        ]
    )
    first = registry.assets(title.ref, limit=2)
    second = registry.assets(title.ref, cursor=first.next_cursor, limit=3)
    assert first.items + second.items == tuple(assets)
    assert second.status == "complete"
    assert registry.get_record(title.ref) != registry.get_record(pub.ref)
    with pytest.raises(ProviderCursorError):
        registry.assets(pub.ref, cursor=first.next_cursor)


def test_returned_cursor_must_advance():
    record = SourceRecord(ProviderRecordRef("books", "title", "1"))
    cursor = ProviderCursor("books", "1", "search", request_scope("x"), "unchanged")

    class Stuck(BaseOnly):
        description = ProviderDescription(
            "books", "test", "Test", ProviderCapabilities(search=True)
        )

        def search(self, *args, **kwargs):
            return ProviderPage("books", (record,), "more", "1", cursor)

    with pytest.raises(ProviderContractError, match="non-advancing"):
        ProviderRegistry([Stuck()]).search("books", "x", cursor=cursor)

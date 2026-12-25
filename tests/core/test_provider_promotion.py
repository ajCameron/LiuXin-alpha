"""Promote Provider records into Works and Expressions through real Core composition."""

from __future__ import annotations

import threading
from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor
from types import SimpleNamespace
from typing import Any

import pytest
from LiuXin_alpha_plugins.providers.api import (
    ExternalIdentifier,
    MetadataClaim,
    PartialDate,
    ProviderRecordRef,
    SourceRecord,
)
from LiuXin_alpha_plugins.providers.snapshot import SnapshotProvider

from LiuXin_alpha.core.errors import CoreError
from LiuXin_alpha.core.factory import create_core
from LiuXin_alpha.databases import entity_sources

REF = {"provider_id": "shelf", "kind": "ebook", "external_id": "84"}
UNTITLED = {"provider_id": "shelf", "kind": "ebook", "external_id": "untitled"}
PROMETHEUS = "<p>A modern Prometheus.</p>"


def _provider() -> SnapshotProvider:
    records = [
        SourceRecord(
            ProviderRecordRef(**REF),
            (
                MetadataClaim("title", "Frankenstein"),
                MetadataClaim("title", "Frankenstein; or, The Modern Prometheus"),
                MetadataClaim("author", "Mary Shelley"),
                MetadataClaim("author", "Percy Shelley"),
                MetadataClaim("language", "zz"),
                MetadataClaim("language", "en"),
                MetadataClaim("description", PROMETHEUS),
                MetadataClaim("subject", "Horror tales"),
                MetadataClaim("publication-date", PartialDate(1818, 1)),
            ),
            (ExternalIdentifier("gutenberg", "84"),),
            revision="r1",
        ),
        SourceRecord(ProviderRecordRef(**UNTITLED), (MetadataClaim("author", "Anon"),)),
    ]
    return SnapshotProvider(provider_id="shelf", snapshot_id="s1", records=records)


@pytest.fixture
def runtime(db: Any) -> Iterator[Any]:
    core = create_core(
        database=db,
        providers=(_provider(),),
        enable_maintenance=False,
        enable_storage_manager=False,
    )
    try:
        yield core
    finally:
        core.shutdown()


def _rows(db: Any, sql: str, parameters: tuple[object, ...] = ()) -> list[Any]:
    with db.macros.read_transaction() as connection:
        cursor = connection.execute(sql, parameters)
        try:
            return [
                tuple(row.values()) if isinstance(row, dict) else tuple(row)
                for row in cursor.fetchall()
            ]
        finally:
            cursor.close()


def _schema(db: Any) -> str | None:
    return getattr(db.driver, "schema", None)


def test_preview_writes_nothing_and_says_what_would_be_created(
    runtime: Any, db: Any
) -> None:
    runtime.services.metadata.agents.create_person({"name": "Mary Shelley"})
    works = db.get_record_count("works")

    preview = runtime.query("providers.promote.preview", {"ref": REF})

    assert preview["outcome"] == "new"
    assert preview["revision"] == "r1"
    assert preview["work_id"] is None
    assert [item["decision"] for item in preview["authors"]] == ["reuse", "new"]
    assert preview["language"]["value"] == "en"
    assert preview["language"]["decision"] == "reuse"
    assert "unknown_language" in preview["flags"]
    assert preview["not_stored"] == [
        "subject: Horror tales",
        "publication-date: 1818-01",
        "title: Frankenstein; or, The Modern Prometheus",
        "identifier: gutenberg 84",
        "language: zz is not seeded",
    ]
    assert db.get_record_count("works") == works
    with db.macros.read_transaction() as connection:
        assert not entity_sources.present(connection, _schema(db))


def test_promote_creates_once_and_a_repeat_returns_the_same_work(
    runtime: Any, db: Any
) -> None:
    metadata = runtime.services.metadata
    shelley = int(metadata.agents.create_person({"name": "Mary Shelley"}).result)
    works = db.get_record_count("works")

    created = runtime.command(
        "providers.promote", {"ref": REF, "expected_revision": "r1"}
    )

    assert created["outcome"] == "created"
    assert created["created"] == {"agents": 1}
    work_id, expression_id = created["work_id"], created["expression_id"]
    assert db.get_record_count("works") == works + 1
    catalog = runtime.services.catalog
    assert catalog.works.get(work_id)["work_title"] == "Frankenstein"
    (expression,) = catalog.repositories.expressions.list_for_work(work_id)
    assert expression["expression_id"] == expression_id
    language = catalog.languages.exact("en").entity_id
    assert catalog.expressions.get(expression_id)["expression_language_id"] == language
    credits = _rows(
        db,
        "SELECT agent_work_link_agent_id FROM agent_work_links"
        " WHERE agent_work_link_work_id = ? ORDER BY agent_work_link_priority DESC",
        (work_id,),
    )
    assert credits[0] == (shelley,) and len(credits) == 2
    comments = metadata.comments.list_for_wemi(level="work", entity_id=work_id)
    assert PROMETHEUS in repr([dict(item.fields) for item in comments])
    assert [
        (item["entity_type"], item["entity_id"], item["revision"])
        for item in created["sources"]
    ] == [("work", work_id, "r1"), ("expression", expression_id, "r1")]

    again = runtime.command("providers.promote", {"ref": REF})
    preview = runtime.query("providers.promote.preview", {"ref": REF})

    for repeat in (again, preview):
        assert repeat["outcome"] == "existing"
        assert (repeat["work_id"], repeat["expression_id"]) == (work_id, expression_id)
    assert db.get_record_count("works") == works + 1


def test_a_deleted_work_is_promoted_afresh(runtime: Any, db: Any) -> None:
    first = runtime.command("providers.promote", {"ref": REF})
    runtime.services.metadata.works.delete(first["work_id"])

    preview = runtime.query("providers.promote.preview", {"ref": REF})
    second = runtime.command("providers.promote", {"ref": REF})

    assert preview["outcome"] == "new"
    assert second["outcome"] == "created"
    # SQLite may give the new Work the deleted one's id; its old link is gone.
    with db.macros.read_transaction() as connection:
        links = entity_sources.for_record(
            connection, "shelf", "ebook", "84", _schema(db)
        )
    works = runtime.services.catalog.works
    linked = [link.entity_id for link in links if link.entity_type == "work"]
    assert [item for item in linked if works.get(item) is not None] == [
        second["work_id"]
    ]
    assert linked.count(second["work_id"]) == 1


def test_a_plausible_existing_work_is_flagged_not_merged(runtime: Any, db: Any) -> None:
    metadata = runtime.services.metadata
    existing = int(metadata.works.create({"title": "Frankenstein"}).result)

    preview = runtime.query("providers.promote.preview", {"ref": REF})
    created = runtime.command("providers.promote", {"ref": REF})

    assert "possible_duplicate_in_catalogue" in preview["flags"]
    assert existing in (
        preview["work_check"].get("work_id"),
        *preview["work_check"].get("alternatives", ()),
    )
    assert created["outcome"] == "created"
    assert created["work_id"] != existing


@pytest.mark.parametrize(
    "payload, code",
    [
        ({"ref": REF, "expected_revision": "r0"}, "provider_record_changed"),
        ({"ref": REF, "expected_revision": ""}, "invalid_payload"),
        ({"ref": UNTITLED}, "promotion_rejected"),
        ({"ref": {**REF, "external_id": "85"}}, "provider_record_not_found"),
        ({"ref": {"provider_id": "shelf", "kind": "ebook"}}, "invalid_payload"),
    ],
)
def test_refusals_write_nothing(
    runtime: Any, db: Any, payload: dict[str, Any], code: str
) -> None:
    works = db.get_record_count("works")

    with pytest.raises(CoreError) as failure:
        runtime.command("providers.promote", payload)

    assert failure.value.code == code
    assert db.get_record_count("works") == works
    with db.macros.read_transaction() as connection:
        assert not entity_sources.present(connection, _schema(db))


@pytest.mark.parametrize(
    "operation", ["providers.promote", "providers.promote.preview"]
)
def test_a_slow_source_does_not_hold_up_other_clients(
    runtime: Any, monkeypatch: pytest.MonkeyPatch, operation: str
) -> None:
    reading, answer = threading.Event(), threading.Event()
    original = runtime.providers.get_record

    def slow(ref: ProviderRecordRef) -> SourceRecord:
        reading.set()
        assert answer.wait(30)
        return original(ref)

    monkeypatch.setattr(
        type(runtime), "providers", property(lambda _: SimpleNamespace(get_record=slow))
    )
    call = runtime.command if operation == "providers.promote" else runtime.query
    with ThreadPoolExecutor(2) as pool:
        promotion = pool.submit(call, operation, {"ref": REF})
        try:
            assert reading.wait(30)
            assert runtime._provider_locks["shelf"].locked()
            search = pool.submit(runtime.query, "metadata.search", {})
            assert search.result(30)["total_count"] is not None
            assert not promotion.done()
        finally:
            answer.set()
        assert promotion.result(30)["outcome"] in {"created", "new"}


def test_shutdown_during_the_source_read_writes_nothing(
    runtime: Any, db: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    from LiuXin_alpha.core.errors import CoreShutdownError

    works = db.get_record_count("works")
    original = runtime.providers.get_record

    def closing(ref: ProviderRecordRef) -> SourceRecord:
        def refuse(_name: str) -> None:
            raise CoreShutdownError("Core is shut down.")

        monkeypatch.setattr(runtime._lifecycle, "check_admission", refuse)
        return original(ref)

    monkeypatch.setattr(
        type(runtime),
        "providers",
        property(lambda _: SimpleNamespace(get_record=closing)),
    )
    with pytest.raises(CoreError) as failure:
        runtime.command("providers.promote", {"ref": REF})
    assert failure.value.code == "core_shutdown"
    monkeypatch.undo()
    assert db.get_record_count("works") == works

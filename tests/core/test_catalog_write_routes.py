"""Keep table-oriented application writes inside Catalog's semantic boundary."""

from __future__ import annotations

import pytest

from LiuXin_alpha.catalog.catalog import Catalog
from LiuXin_alpha.core.errors import CoreHandlerError
from LiuXin_alpha.core.runtime import CoreRuntime
from LiuXin_alpha.library.library import Library


def test_administrative_identifier_crud_uses_catalog_validation(db) -> None:
    """Generic forms cannot insert or partially update an invalid curated pair."""
    catalog = Catalog(db)
    runtime = CoreRuntime(library=Library(database=db), catalog=catalog)
    try:
        assert (
            catalog.repositories.for_table("entity_identifiers") is catalog.identifiers
        )
        assert catalog.repositories.for_table("works") is catalog.works
        assert catalog.repositories.for_table("titles") is None
        assert catalog.repositories.for_table("stores") is None
        work_id = catalog.works.create({"title": "Administrative write parity"})
        values = {
            "entity_identifier_entity_type": "work",
            "entity_identifier_entity_id": work_id,
            "entity_identifier_scheme": "DOI",
            "entity_identifier_value": "https://doi.org/10.1000/write-parity",
        }
        result = runtime.command(
            "admin.row.create", {"table": "entity_identifiers", "values": values}
        )
        record = result["record"]
        row_id = record["row_id"]
        assert record["values"]["entity_identifier_scheme"] == "doi"
        assert (
            record["values"]["entity_identifier_value"]
            == values["entity_identifier_value"]
        )
        assert record["values"] == dict(catalog.identifiers.require(row_id))

        before = tuple(catalog.identifiers.list(limit=10000))
        with pytest.raises(CoreHandlerError):
            runtime.command(
                "admin.row.create",
                {
                    "table": "entity_identifiers",
                    "values": {
                        **values,
                        "entity_identifier_scheme": "isbn",
                        "entity_identifier_value": "invalid-checksum",
                    },
                },
            )
        with pytest.raises(CoreHandlerError):
            runtime.command(
                "admin.row.update",
                {
                    "table": "entity_identifiers",
                    "row_id": row_id,
                    "updates": {"entity_identifier_scheme": "isbn"},
                },
            )
        assert tuple(catalog.identifiers.list(limit=10000)) == before

        updated = runtime.command(
            "admin.row.update",
            {
                "table": "entity_identifiers",
                "row_id": row_id,
                "updates": {
                    "entity_identifier_value": "https://doi.org/10.1000/updated-parity"
                },
            },
        )
        assert (
            updated["record"]["values"]["entity_identifier_value"]
            == "https://doi.org/10.1000/updated-parity"
        )
        deleted = runtime.command(
            "admin.row.delete", {"table": "entity_identifiers", "row_id": row_id}
        )
        assert deleted["deleted"] == updated["record"]["values"]
        assert catalog.identifiers.get(row_id) is None
    finally:
        runtime.shutdown()


def test_many_works_can_share_a_tag(db) -> None:
    """The schema numbers Works within each Tag, so each new Work needs a free number."""
    runtime = CoreRuntime(library=Library(database=db), catalog=Catalog(db))
    try:
        works = [runtime.catalog.works.create({"title": f"Work {n}"}) for n in range(3)]
        for tag in ("Shared", "Other", "Shared"):
            for work in works:
                runtime.command(
                    "catalog.field.write-one",
                    {
                        "src_table": "works",
                        "dst_column": "tag",
                        "src_id": work,
                        "dst_value": tag,
                    },
                )
                linked = runtime.query(
                    "metadata.memberships.tags.list", {"work_id": work}
                )
                assert [m["member"]["fields"]["name"] for m in linked["memberships"]] == [
                    tag
                ]
    finally:
        runtime.shutdown()


def test_a_missing_record_has_its_own_error_code(db) -> None:
    """Another client may have deleted it, which is not a fault in Core."""
    runtime = CoreRuntime(library=Library(database=db), catalog=Catalog(db))
    try:
        for command, payload in (
            ("metadata.update", {"entity_id": 99, "data": {"title": "Gone"}}),
            ("metadata.memberships.tags.add", {"work_id": 99, "text": "Gone"}),
            ("metadata.tree.delete_subtree", {"kind": "genres", "entity_id": 99}),
            (
                "catalog.field.write-one",
                {
                    "src_table": "works",
                    "dst_column": "tag",
                    "src_id": 99,
                    "dst_value": "Gone",
                },
            ),
        ):
            with pytest.raises(CoreHandlerError) as refused:
                runtime.command(command, payload)
            assert refused.value.code == "row_not_found"
        with pytest.raises(CoreHandlerError) as refused:
            runtime.query("metadata.read_for_edit", {"entity_id": 99})
        assert refused.value.code == "row_not_found"
    finally:
        runtime.shutdown()


def test_a_late_edit_never_lands_on_a_newer_record(db) -> None:
    """A deleted book's number went to the next book, and then so did its edits."""
    catalog = Catalog(db)
    runtime = CoreRuntime(library=Library(database=db), catalog=catalog)
    try:
        deleted = catalog.works.create({"title": "Emma"})
        catalog.works.delete(deleted)
        newer = catalog.works.create({"title": "Persuasion"})

        with pytest.raises(CoreHandlerError) as refused:
            runtime.command(
                "admin.row.update",
                {
                    "table": "works",
                    "row_id": deleted,
                    "updates": {"work_title": "Emma, corrected"},
                },
            )

        assert refused.value.code == "row_not_found"
        assert catalog.works.require(newer)["work_title"] == "Persuasion"
    finally:
        runtime.shutdown()

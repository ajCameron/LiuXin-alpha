"""
An import job links books to the authors and Tags that exist when each book is added.

Example:
    python -m pytest -q tests/ingest/test_import_sees_renames.py
"""

from __future__ import annotations

from typing import Any

import pytest

from LiuXin_alpha.core import worker_gateway
from tests.databases.caches.test_metadata_api import (
    metadata_template as metadata_template,
)
from tests.ingest.test_import_covers import opened as opened
from tests.support.embedded_metadata_books import epub_bytes


def test_names_changed_during_an_import_are_found_and_not_made_again(
    opened: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The name indexes were caught up only inside a book's transaction, where they can't be."""
    with opened() as library:
        core = library.core
        shelf = library.store("Shelf", writable=False)
        library.shelve(
            "Shelf",
            {
                "1": epub_bytes("One", ["Early Name"], tags=["Early"]),
                "2": epub_bytes("Two", ["Early Name"], tags=["Early"]),
                "3": epub_bytes("Three", ["Ann Author"], tags=["Gothic"]),
            },
        )
        decode, renamed = worker_gateway._decode, []

        def rename_before_the_last_book(payload: Any) -> Any:
            if core.query("metadata.search", {})["total_count"] < 2:
                return decode(payload)
            for kind, new in (("agents", "Ann Author"), ("tags", "Gothic")):
                known = core.query("metadata.shared.list", {"kind": kind})["records"]
                early = [r for r in known if r["fields"]["name"].startswith("Early")]
                if early:
                    renamed.append(kind)
                    core.command(
                        "metadata.shared.update",
                        {
                            "kind": kind,
                            "entity_id": early[0]["entity_id"],
                            "data": {"name": new},
                        },
                    )
            return decode(payload)

        monkeypatch.setattr(worker_gateway, "_decode", rename_before_the_last_book)
        summary = library.add_books(shelf)["summary"]

        assert renamed == ["agents", "tags"]
        assert summary["outcomes"] == {"created": 3}, "not lost because the Tag exists"
        for kind, name in (("agents", "Ann Author"), ("tags", "Gothic")):
            records = core.query("metadata.shared.list", {"kind": kind})["records"]
            assert [r["fields"]["name"] for r in records].count(name) == 1, kind

"""Optional category text matching happens before paging and counting."""

from types import SimpleNamespace

import pytest

from LiuXin_alpha.core.program_services import browse
from LiuXin_alpha.core.queries import CoreQuery


@pytest.mark.parametrize("category", ["authors", "all", "newest"])
def test_category_text_filters_before_count_and_offset(monkeypatch, category):
    rows = [
        {"work_id": 1, "name": "Straße"},
        {"work_id": 2, "name": "Other"},
        {"work_id": 3, "name": "STRASSE Two"},
    ]
    monkeypatch.setattr(browse, "all_rows", lambda *args: rows.copy())
    monkeypatch.setattr(browse, "primary_text", lambda table, row: row["name"])
    monkeypatch.setattr(browse, "_work_summaries", lambda runtime, records: records)
    monkeypatch.setattr(browse, "_category_tables", lambda *args: ["persons"])
    monkeypatch.setattr(browse, "table_id_column", lambda *args: "work_id")
    monkeypatch.setattr(browse, "_category_related_rows", lambda *args: [])
    monkeypatch.setattr(
        browse, "_require_complete_category_read", lambda *args: None
    )
    monkeypatch.setattr(
        browse,
        "rows_query",
        lambda *args: {"records": [{"values": row} for row in rows]},
    )
    runtime = SimpleNamespace(services=SimpleNamespace(read_source=SimpleNamespace()))
    result = browse.browse_category_items(
        runtime,
        CoreQuery(
            "browse.category.items",
            {
                "category": category,
                "text": "strasse",
                "offset": 1,
                "limit": 1,
            },
        ),
    )
    assert result["total_count"] == 2
    assert len(result["records"]) == 1
    assert result["complete"] is True
    unfiltered = browse.browse_category_items(
        runtime, CoreQuery("browse.category.items", {"category": category})
    )
    assert unfiltered["total_count"] == 3

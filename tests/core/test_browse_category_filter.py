"""Optional category text matching happens before paging and counting."""

from types import SimpleNamespace

import pytest

from LiuXin_alpha.core import browse_api
from LiuXin_alpha.core.queries import CoreQuery


@pytest.mark.parametrize("category", ["authors", "all", "newest"])
def test_category_text_filters_before_count_and_offset(monkeypatch, category):
    rows = [
        {"work_id": 1, "name": "Straße"},
        {"work_id": 2, "name": "Other"},
        {"work_id": 3, "name": "STRASSE Two"},
    ]
    monkeypatch.setattr(browse_api, "_all_rows", lambda *args: rows.copy())
    monkeypatch.setattr(browse_api, "_primary_text", lambda table, row: row["name"])
    monkeypatch.setattr(browse_api, "_work_summaries", lambda runtime, records: records)
    monkeypatch.setattr(browse_api, "_category_tables", lambda *args: ["persons"])
    monkeypatch.setattr(browse_api, "_id_column", lambda *args: "work_id")
    monkeypatch.setattr(browse_api, "_category_related_rows", lambda *args: [])
    monkeypatch.setattr(
        browse_api, "_require_complete_category_read", lambda *args: None
    )
    monkeypatch.setattr(
        browse_api.CoreApplicationAPI,
        "rows_query",
        lambda *args: {"records": [{"values": row} for row in rows]},
    )
    runtime = SimpleNamespace(services=SimpleNamespace(read_source=SimpleNamespace()))
    result = browse_api.CoreBrowseAPI.category_items(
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
    unfiltered = browse_api.CoreBrowseAPI.category_items(
        runtime, CoreQuery("browse.category.items", {"category": category})
    )
    assert unfiltered["total_count"] == 3

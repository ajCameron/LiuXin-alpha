"""Choose which columns identify a record, without importing the browser or its commands."""

from __future__ import annotations

from collections.abc import Iterable, Sequence

from .browser_components.models import RowRecord

PREFERRED_ROW_FIELDS = {
    "works": ("work_title", "work_canonical_title", "work_sort_title"),
    "stores": ("store_name", "store_kind", "store_root_uri"),
    "labels": ("label_text", "label", "label_text_norm"),
    "tags": ("tag", "tag_phash", "label_text", "label"),
    "notes": ("note", "note_text", "note_body"),
    "folders": ("folder_name", "folder_relpath"),
    "files": ("file_name", "file_original_name", "file_storage_key"),
    "creators": (
        "creator",
        "creator_name",
        "agent_canonical_name",
        "agent_name",
    ),
    "agents": ("agent_canonical_name", "agent_name", "agent_sort_name"),
    "series": ("series_name", "series_title", "series_sort_title"),
    "genres": ("genre", "genre_text", "genre_name"),
    "subjects": ("subject", "subject_text", "subject_name"),
    "languages": ("language", "language_name", "language_code"),
    "expressions": (
        "expression_label",
        "expression_title_override",
        "expression_type",
    ),
    "manifestations": (
        "manifestation_label",
        "manifestation_title",
        "manifestation_type",
    ),
    "items": ("item_source_name", "item_inventory_code", "item_location"),
}


def list_search_columns(table: str, columns: Sequence[str]) -> list[str]:
    """Select human-readable identity fields, excluding storage/type metadata."""
    return [
        column
        for column in PREFERRED_ROW_FIELDS.get(table, ())
        if column in columns and not column.endswith(("_type", "_kind", "_root_uri"))
    ]


def compact_row_columns(
    table: str, columns: Sequence[str], id_column: str | None
) -> list[str]:
    """Choose identity, a meaningful label, and type/status for narrow record lists."""
    preferred = [
        column for column in PREFERRED_ROW_FIELDS.get(table, ()) if column in columns
    ]
    if not preferred:
        return list(columns)
    selected = [id_column] if id_column is not None and id_column in columns else []
    selected.extend(preferred[:1])
    selected.extend(
        column for column in columns if column.endswith(("_type", "_kind", "_status"))
    )
    return list(dict.fromkeys(selected))


def row_cells(
    rows: Iterable[RowRecord], columns: Sequence[str]
) -> list[list[object | None]]:
    """Pick columns from each record, leaving None where a record lacks one."""
    return [[row[column] if column in row else None for column in columns] for row in rows]

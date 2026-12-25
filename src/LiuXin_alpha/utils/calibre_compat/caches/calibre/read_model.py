"""Load the legacy cache from current FRBR metadata without creating legacy tables.

A cache book is an Expression, matching Catalog's versioned Calibre policy.
Custom columns retain their real native attachment and owner IDs.
"""

from __future__ import annotations

from collections import defaultdict
from datetime import UTC, datetime

from LiuXin_alpha.utils.date import UNDEFINED_DATE, parse_date


def frbr_books(db):
    """Use Catalog's versioned Expression-centred policy for every cached book."""
    from LiuXin_alpha.catalog.catalog import Catalog
    from LiuXin_alpha.metadata.calibre_conversion import CalibreBookRef

    catalog = Catalog(db)
    books = {}
    for (book_id,) in db.driver_wrapper.execute(
        "SELECT expression_id FROM expressions ORDER BY expression_id"
    ):
        row = catalog.calibre.project(CalibreBookRef(book_id))
        row["uuid"] = row.get("uuid") or f"expression:{book_id}"
        books[book_id] = row
    return books


def _relations(table, values):
    """Populate both directions with stable-in-snapshot value IDs and native shapes."""
    table.id_map = {}
    table.book_col_map = table._book_col_map_factory()
    table.col_book_map = table._col_book_map_factory()
    from LiuXin_alpha.utils.calibre_compat.caches.base.base_tables import MANY_ONE

    ids = {}
    for book, items in values.items():
        if items is None:
            continue
        if not isinstance(items, (tuple, list, set, frozenset)):
            items = (items,)
        linked = []
        for value in items:
            if value not in ids:
                ids[value] = len(ids) + 1
                table.id_map[ids[value]] = value
            item = ids[value]
            linked.append(item)
            reverse = table.col_book_map.setdefault(item, [])
            if hasattr(reverse, "add"):
                reverse.add(book)
            elif book not in reverse:
                reverse.append(book)
        if (
            table.table_type == MANY_ONE
            and table.metadata["datatype"] != "series"
            and table.name not in ("publisher", "comments")
        ):
            table.book_col_map[book] = linked[0] if linked else None
        else:
            table.book_col_map[book] = linked
    table.seen_item_ids = set(table.id_map)
    table.seen_book_ids = set(values)
    table.seen_books = set(values)
    table.data_loaded = True


def populate(cache, books):
    """Fill the established table objects from a complete projected book snapshot."""
    from LiuXin_alpha.utils.calibre_compat.caches.base.base_tables import ONE_ONE
    from LiuXin_alpha.utils.calibre_compat.caches.calibre.tables.one_one_tables import (
        CalibreCompositeTable,
    )

    for name, table in cache.tables.items():
        table.is_projection = True
        if isinstance(table, CalibreCompositeTable):
            table.read(cache.backend)
            continue
        if table.custom:
            label = name.removeprefix("#")
            suffix = ""
            if label not in cache.backend.custom_column_label_map:
                label = label.removesuffix("_index")
                suffix = "_index"
            data = cache.backend.custom_column_label_map[label]
            key = "#" + data["in_table"] + "." + data["label"] + suffix
            values = {book: row.get(key, row.get(name)) for book, row in books.items()}
        else:
            values = {book: row.get(name) for book, row in books.items()}
        if name in ("timestamp", "pubdate", "last_modified"):
            values = {
                book: datetime.fromtimestamp(value / 1000, UTC)
                if isinstance(value, int)
                else value
                for book, value in values.items()
            }
            values = {
                book: parse_date(value, as_utc=True)
                if isinstance(value, str) and value
                else value or UNDEFINED_DATE
                for book, value in values.items()
            }
        if table.table_type == ONE_ONE:
            table.book_col_map = values
            table.col_book_map = {value: book for book, value in values.items()}
            table.seen_book_ids = set(books)
        elif name == "identifiers":
            table.book_col_map = {
                book: {key: {item} for key, item in (value or {}).items()}
                for book, value in values.items()
            }
            table.col_book_map = defaultdict(set)
            for book, identifiers in table.book_col_map.items():
                for scheme in identifiers:
                    table.col_book_map[scheme].add(book)
        elif name == "formats":
            table.book_col_map = {
                book: tuple(value or ()) for book, value in values.items()
            }
            table.book_fmts_map = dict(table.book_col_map)
            table.col_book_map = defaultdict(set)
            for book, formats in table.book_col_map.items():
                for fmt in formats:
                    table.col_book_map[fmt].add(book)
            table.book_file_map = defaultdict(dict)
            table.book_file_loc_map = defaultdict(dict)
            table.fname_map = defaultdict(dict)
            table.size_map = defaultdict(dict)
        else:
            _relations(table, values)
        if name == "uuid":
            table.uuid_to_id_map = {value: book for book, value in values.items()}
        if name == "authors":
            table.asort_map = dict(table.id_map)
            table.alink_map = {item: "" for item in table.id_map}


def write_custom_field(cache, name, values):
    """Commit one Expression custom-field batch through the native service."""
    from LiuXin_alpha.databases.custom_columns.native_service import CustomFieldService
    from LiuXin_alpha.databases.custom_columns.native_types import FieldPatch, OwnerRef

    data = cache.backend.custom_column_label_map[name.removeprefix("#")]
    if data["in_table"] != "expressions":
        raise ValueError("Use the native custom-field API for another attachment")
    service = CustomFieldService(cache.backend)
    service.apply_patch(
        [
            FieldPatch(OwnerRef("expressions", book), data["num"], value)
            for book, value in values.items()
        ]
    )

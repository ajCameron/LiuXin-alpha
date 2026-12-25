"""Read a real Calibre library through its own schema-aware reader.

The backend owns a read-only connection. It never opens external metadata.db
through the FRBR driver or adds LiuXin tables to an existing Calibre library.
"""

from __future__ import annotations

from pathlib import Path
from threading import RLock

from LiuXin_alpha.utils.calibre_compat.calibre_database_emulation.readers import (
    CalibreReader,
)
from LiuXin_alpha.utils.calibre_compat.metadata.field_metadata import FieldMetadata


class CachePreferences(dict):
    """In-memory compatibility preferences; no writes to the source library."""

    def set(self, key, value):
        self[key] = value


class CalibreLibraryBackend:
    """Own the resources used by a read-only CalibreCache over metadata.db."""

    def __init__(self, library_root):
        self.root = Path(library_root)
        self.reader = CalibreReader.from_root(self.root, read_only=True)
        self.reader.schema_info(best_effort=False)
        self.conn = self.reader.db.connect()
        try:
            self._initialize()
        except BaseException:
            self.conn.close()
            raise

    def _initialize(self):
        """Initialize metadata, closing the owned connection if setup fails."""
        self.lock = RLock()
        self.driver_wrapper = self.conn
        self.tables = {}
        self.all_tables = {
            row[0]
            for row in self.conn.execute(
                "SELECT name FROM sqlite_master WHERE type='table'"
            )
        }
        self.fsm = None
        self.field_metadata = FieldMetadata()
        self.default_prefs = {
            "bools_are_tristate": False,
            "update_all_last_mod_dates_on_start": False,
            "metadata_backup_interval": 0,
        }
        self.prefs = CachePreferences(self.default_prefs)
        self.pref_progress_callback = None
        self.restore_all_prefs = False
        self.library_id = self.conn.execute(
            "SELECT uuid FROM library_id LIMIT 1"
        ).fetchone()[0]

    def initialize_prefs(
        self, default_prefs=None, restore_all_prefs=False, progress_callback=None
    ):
        """Apply missing defaults without persisting a source-library preference."""
        for key, value in (default_prefs or {}).items():
            self.prefs.setdefault(key, value)

    def initialize_cache_columns(self):
        """Expose existing Calibre custom columns without deleting or creating storage."""
        self.custom_column_label_map = {}
        self.custom_column_num_map = {}
        self.custom_column_num_to_label_map = {}
        self.custom_columns_deleted = False
        for definition in self.reader.custom_columns(best_effort=False):
            if definition.mark_for_delete:
                continue
            data = dict(definition.to_dict(), in_table="books")
            data["multiple_seps"] = (
                {"cache_to_list": "|", "ui_to_list": ",", "list_to_ui": ", "}
                if definition.is_multiple
                else {}
            )
            self.custom_column_label_map[definition.label] = data
            self.custom_column_num_map[definition.num] = data
            self.custom_column_num_to_label_map[definition.num] = definition.label
            self.field_metadata.add_custom_field(
                label=definition.label,
                table=definition.value_table,
                column="value",
                datatype=definition.datatype,
                colnum=definition.num,
                name=definition.name,
                display=dict(definition.display),
                is_multiple=data["multiple_seps"],
                is_category=bool(definition.normalized),
                is_editable=False,
                is_csp=False,
                in_table="books",
            )

    def read_cache_books(self):
        """Combine normalized relations and raw scalar columns, preserving source IDs."""
        rows = {
            row["id"]: dict(row) for row in self.conn.execute("SELECT * FROM books")
        }
        for payload in self.reader.iter_book_payloads(
            filesystem_reconcile=False, best_effort=False
        ):
            row = rows[payload.calibre_book_id]
            row.update(
                authors=payload.authors,
                tags=payload.tags,
                languages=payload.languages,
                identifiers=dict(payload.identifiers),
                comments=payload.comments_html,
                series=payload.series.name if payload.series else None,
                series_index=payload.series.index if payload.series else 1.0,
                formats=tuple(item.fmt for item in payload.formats),
                size=max((item.size_bytes or 0 for item in payload.formats), default=0),
                cover=bool(row.get("has_cover")),
            )
            row.update(payload.custom_values)
        for table, column, field in (
            ("publishers", "name", "publisher"),
            ("ratings", "rating", "rating"),
        ):
            link = f"books_{table}_link"
            if {table, link} <= self.all_tables:
                for book, value in self.conn.execute(
                    f"SELECT l.book, v.{column} FROM {link} AS l "
                    f"JOIN {table} AS v ON v.id=l.{field} ORDER BY l.id"
                ):
                    rows[book][field] = value
        return rows

    def close(self):
        """Close the backend-owned connection; cache objects do not own it."""
        self.conn.close()

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.close()

"""
Insert dictionaries and reserve writable rows through the driver.

The host supplies a driver plus schema and search helpers. Reserving a blank row
inserts persistent data; it is not a detached row factory.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from LiuXin_alpha_plugins.api.database.errors import DatabaseIntegrityError

from LiuXin_alpha.errors import InputIntegrityError
from LiuXin_alpha.utils.python_tools import get_unique_id

if TYPE_CHECKING:
    # Todo: Not sure this name is consistent - make it so
    pass


from LiuXin_alpha.databases.driver_wrapper._base import DriverWrapperBase
from LiuXin_alpha.databases.driver_wrapper.diagnostics import observed


class DriverWrapperAddMixin(DriverWrapperBase):
    """
    Insert dictionaries and reserve writable rows through the driver.

    The host supplies a driver plus schema and search helpers. Reserving a blank row
    inserts persistent data; it is not a detached row factory.

    Example:
        >>> wrapper.get_blank_row("works")  # doctest: +SKIP
    """

    # Todo: Should be able to upsert row
    @observed("add_row", count="unknown")
    def add_row(self, row_dict: dict[str, Any]) -> int:
        """
        Insert a copied row mapping, deriving configured normalized identity values.

        The shared SQL/SQLite writer sanitizes NUL text in custom-column values, commits
        only on success and always closes its connection. PostgreSQL retains its primary
        connection. Backend exceptions propagate through this interface.

        Example:
            A work_title value of "None" remains ordinary text after insertion.

        :param row_dict: Column/value mapping, optionally including a table hint; not
            mutated.
        :return: The inserted row ID.
        """
        # Returns the SQLite rowid / INTEGER PRIMARY KEY value if available.
        return self.driver.direct_add_simple_row_dict(row_dict)

    @observed("add_multiple_rows", count="unknown")
    def add_multiple_rows(self, row_dict_list: list[dict[str, Any]]) -> None:
        """
        Insert a batch atomically, binding values by named column.

        The shared SQL/SQLite writer requires one table, matching column sets and no
        non-null explicit IDs. Input dictionaries may have different key orders and are
        not mutated. Normalization and custom-column NUL handling match single inserts.
        A failure rolls back the whole batch and closes its owned connection. PostgreSQL
        also rolls back the full batch while retaining its primary connection.

        Example:
            A uniqueness violation on the second row leaves neither row inserted.

        :param row_dict_list: Iterable of row mappings; shared SQL requires homogeneous
            rows.
        :return: None; the driver result is discarded.
        """
        self.driver.direct_add_multiple_simple_row_dicts(row_dict_list)

    @observed("get_blank_row", count="one")
    def get_blank_row(self, table: str) -> dict[str, Any]:
        """
        Insert a minimally populated row and read it back by a unique scratch token.

        Stringifies table and rejects views with InputIntegrityError. Requires a scratch
        column. For books, reserves a titles row first and reuses its ID; for
        asset_replicas, seeds a nonempty blank/<token> storage key. Zero or multiple
        scratch matches raise DatabaseIntegrityError after insertion. Clears the scratch
        value only in the returned mapping: the stored token remains until a later
        update. Backend defaults and constraints still apply, and earlier writes are not
        rolled back here.

        Example:
            >>> wrapper.get_blank_row("works")  # doctest: +SKIP


        :param table: Table name in the current schema.
        :return: Inserted row dictionary with its ID and an empty scratch value.
        """
        table = str(table)

        # Clearer error for schemas that expose compatibility surfaces as *views*.
        # Views are read-only in SQLite unless backed by INSTEAD OF triggers.
        rel_type = self.get_relation_type(table)
        if rel_type == "view":
            err_str = f"get_blank_row cannot create a writable row for '{table}' because it is a view (read-only).\n"
            err_str += "Pick an underlying base table instead (or add INSTEAD OF triggers if you truly want writable views).\n"
            raise InputIntegrityError(err_str)

        # using this as a key to find the row after it has been added to the table
        new_row_id = get_unique_id()

        table_scratch_column = self.get_scratch_column(table)

        # Special-case: `books.book_id` is also a FOREIGN KEY to `titles.title_id`.
        # Creating a blank `books` row therefore requires a matching `titles` row first.
        if table == "books":
            title_row = self.get_blank_row("titles")
            title_id_col = self.get_id_column("titles")
            book_id_col = self.get_id_column("books")

            new_row = {
                book_id_col: title_row[title_id_col],
                table_scratch_column: new_row_id,
            }
            self.add_row(new_row)

            rows = self.search(table, table_scratch_column, new_row_id)

            if len(rows) == 0:
                err_str = (
                    "Error - get_blank_row failed to create new blank row. Aborting.\n"
                )
                raise DatabaseIntegrityError(err_str)
            elif len(rows) > 1:
                err_str = (
                    "Error - get_blank_row found multiple rows with the same UUID.\n"
                )
                err_str += repr(rows)
                raise DatabaseIntegrityError(err_str)

            row = rows[0]

            # blanking the table scratch column. Should be applied if the row is synced back into the database.
            row[table_scratch_column] = ""
            return row

        # a row identified by a unique row id in the scratch column should now exist in the table
        new_row = dict()
        new_row[table_scratch_column] = new_row_id
        if table == "asset_replicas":
            # `asset_replicas` enforces a non-empty relative storage key at INSERT time.
            # Seed a placeholder that callers can overwrite before syncing the row back.
            new_row["asset_replica_storage_key"] = f"blank/{new_row_id}"
        self.add_row(new_row)
        # this required removing the not-null constraints - this might cause trouble later

        rows = self.search(table, table_scratch_column, new_row_id)

        if len(rows) == 0:
            err_str = (
                "Error - get_blank_row failed to create new blank row. Aborting.\n"
            )
            raise DatabaseIntegrityError(err_str)
        elif len(rows) > 1:
            err_str = "Error - get_blank_row found multiple rows with the same UUID.\n"
            err_str += repr(rows)
            raise DatabaseIntegrityError(err_str)

        row = rows[0]

        # blanking the table scratch column. Should be applied if the row is synced back into the database.
        row[table_scratch_column] = ""
        return row

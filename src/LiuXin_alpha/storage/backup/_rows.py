"""Read and write backup rows inside whichever transaction the caller has open.

``Row`` objects write through connections of their own, so inside a transaction on SQLite
they wait for a lock their own thread holds. The database's macros join the transaction.
Simple databases without macros keep the ``Row`` interface.
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

from LiuXin_alpha.databases.row import Row


class BackupRows:
    """
    Give the backup repository and registry one way to reach their tables.

    Example:
        >>> rows = BackupRows(database)  # doctest: +SKIP
        >>> rows.search("stores", "store_uuid", str(store_uuid))  # doctest: +SKIP


    :param db: Database, or a simple stand-in with the ``Row`` interface.
    """

    def __init__(self, db: Any) -> None:
        self.db = db
        macros = getattr(db, "macros", None)
        self._macros = macros if hasattr(macros, "insert_row") else None

    def search(self, table: str, column: str, value: Any) -> list[Any]:
        """
        Read the rows whose column equals a value.

        Example:
            >>> rows.search("backup_workflow_state", "backup_workflow_state_workflow_id", 3)  # doctest: +SKIP


        :param table: Table to read.
        :param column: Column to compare.
        :param value: Value to match.
        :return: Matching rows.
        """
        if self._macros is None:
            return list(self.db.search(table, column, value))
        return list(self._macros.get_rows(table, where={column: value}))

    def get(self, table: str, row_id: int) -> Any | None:
        """
        Read one row by its ID.

        Example:
            >>> rows.get("backup_workflows", 3)  # doctest: +SKIP


        :param table: Table to read.
        :param row_id: Row to find.
        :return: The row, or None.
        """
        if self._macros is None:
            return self.db.get_row_from_id(table, int(row_id))
        return self._macros.get_rows_by_ids(table, [int(row_id)]).get(int(row_id))

    def insert(self, table: str, values: Mapping[str, Any]) -> int:
        """
        Add a row and return its ID.

        Example:
            >>> rows.insert("backup_workflows", {"backup_workflow_name": "nightly"})  # doctest: +SKIP


        :param table: Table to add to.
        :param values: Column values.
        :return: The new row's ID.
        """
        if self._macros is None:
            row = Row.from_idless_row_dict(self.db, row_dict=dict(values), table=table)
            return int(row[self.db.driver_wrapper.get_id_column(table)])
        return int(self._macros.insert_row(table, dict(values)))

    def update(self, table: str, row: Any, values: Mapping[str, Any]) -> None:
        """
        Change some columns of a row this object read.

        Example:
            >>> rows.update("backup_workflows", row, {"backup_workflow_last_error": None})  # doctest: +SKIP


        :param table: Table which holds it.
        :param row: Row to change.
        :param values: New values.
        """
        if self._macros is not None:
            id_column = self.db.driver_wrapper.get_id_column(table)
            self._macros.update_row(table, int(row[id_column]), dict(values))
        elif hasattr(row, "allowed_columns"):
            for key, value in values.items():
                if key in row.allowed_columns:
                    row[key] = value
            row.sync()
        else:
            self.db.driver_wrapper.update_row({**row, **values})

    def delete(self, table: str, row: Any) -> None:
        """
        Remove a row this object read.

        Example:
            >>> rows.delete("backup_workflows", row)  # doctest: +SKIP


        :param table: Table which holds it.
        :param row: Row to remove.
        """
        if self._macros is None:
            self.db.delete(row)
            return
        id_column = self.db.driver_wrapper.get_id_column(table)
        self._macros.delete_row(table, int(row[id_column]))

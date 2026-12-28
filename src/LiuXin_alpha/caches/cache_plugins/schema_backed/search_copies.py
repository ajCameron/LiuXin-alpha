"""
Keep just what searches look at: some columns of a table, and where each link leads.

A search reads every title, tag and comment, but a row has thirty columns and is mostly
other things. Copying only what is searched takes a tenth of the time and memory. The
copies are made by the first search which needs them, and repaired as rows change.

Example:
    >>> titles = ColumnCopies()
    >>> titles.add("work_title", [7], ["Emma"])
    >>> titles.columns["work_title"]
    {7: 'Emma'}
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from typing import Any

# A link's source ID, destination ID and type.
Link = tuple[int, int, Any]


class ColumnCopies:
    """
    Hold some columns of one table, each as its values by row ID.

    Example:
        >>> ColumnCopies().columns
        {}
    """

    def __init__(self) -> None:
        """
        Start with no columns.

        Example:
            >>> ColumnCopies().missing(["work_title"])
            ['work_title']
        """
        self.columns: dict[str, dict[int, Any]] = {}

    def missing(self, columns: Iterable[str]) -> list[str]:
        """
        Name the columns which aren't copied yet.

        Example:
            >>> copies = ColumnCopies()
            >>> copies.add("work_title", [], [])
            >>> copies.missing(["work_title", "work_type", "work_type"])
            ['work_type']


        :param columns: Columns that a search needs.
        :return: Those still to be read, once each.
        """
        return [name for name in dict.fromkeys(columns) if name not in self.columns]

    def add(self, column: str, ids: Iterable[int], values: Iterable[Any]) -> None:
        """
        Copy one column, leaving out empty values.

        Example:
            >>> copies = ColumnCopies()
            >>> copies.add("work_type", [1, 2], [None, "novel"])
            >>> copies.columns
            {'work_type': {2: 'novel'}}


        :param column: Column name.
        :param ids: Every row's ID.
        :param values: The column's value in each of those rows.
        :return: None.
        """
        self.columns[column] = {
            row_id: value
            for row_id, value in zip(ids, values, strict=True)
            if value is not None
        }

    def repair(self, row_id: int, row: Mapping[str, Any] | None) -> None:
        """
        Copy one row again after a change.

        Example:
            >>> copies = ColumnCopies()
            >>> copies.add("a", [1], ["x"])
            >>> copies.repair(1, {"n": 1, "a": "y"})
            >>> copies.repair(2, None)
            >>> copies.columns
            {'a': {1: 'y'}}


        :param row_id: The row's ID.
        :param row: Its values now, or None if it is gone.
        :return: None.
        """
        for name, values in self.columns.items():
            value = None if row is None else row.get(name)
            if value is None:
                values.pop(row_id, None)
            else:
                values[row_id] = value


class LinkCopies:
    """
    Hold where each link of one view leads, found from its destination.

    Example:
        >>> links = LinkCopies()
        >>> links.put(1, (7, 4, "genre"))
        >>> links.back
        {4: [(7, 4, 'genre')]}
    """

    def __init__(self) -> None:
        """
        Start with no links.

        Example:
            >>> LinkCopies().back
            {}
        """
        self.back: dict[int, list[Link]] = {}
        self._links: dict[int, Link] = {}

    def fill(
        self,
        ids: Iterable[int],
        sources: Iterable[Any],
        destinations: Iterable[Any],
        kinds: Iterable[Any],
    ) -> None:
        """
        Copy every link at once, leaving out any which lacks an end.

        Example:
            >>> links = LinkCopies()
            >>> links.fill([1, 2], [7, 8], [4, None], ["genre", None])
            >>> links.back
            {4: [(7, 4, 'genre')]}


        :param ids: Each link's own row ID.
        :param sources: Its source ID.
        :param destinations: Its destination ID.
        :param kinds: Its type, or None.
        :return: None.
        """
        self._links = {
            row_id: (int(link[0]), int(link[1]), link[2])
            for row_id, link in zip(
                ids, zip(sources, destinations, kinds, strict=True), strict=True
            )
            if link[0] is not None and link[1] is not None
        }
        self.back = {}
        for link in self._links.values():
            among = self.back.get(link[1])
            if among is None:
                self.back[link[1]] = [link]
            else:
                among.append(link)

    def put(self, row_id: int, link: Link | None) -> None:
        """
        Set, move or remove one link.

        Example:
            >>> links = LinkCopies()
            >>> links.put(1, (7, 4, None))
            >>> links.put(1, (7, 5, None))
            >>> links.back
            {5: [(7, 5, None)]}
            >>> links.put(1, None)
            >>> links.back
            {}


        :param row_id: The link's own row ID.
        :param link: Its source ID, destination ID and type; None if it is gone.
        :return: None.
        """
        old = self._links.pop(row_id, None)
        if old is not None:
            among = self.back[old[1]]
            among.remove(old)
            if not among:
                del self.back[old[1]]
        if link is not None:
            self._links[row_id] = link
            self.back.setdefault(link[1], []).append(link)


__all__ = ["ColumnCopies", "Link", "LinkCopies"]

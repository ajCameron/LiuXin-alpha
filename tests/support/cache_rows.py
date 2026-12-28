"""
Have a cache read every row at once, as every cache once did when it opened.

Tests of how a copy in memory is kept right need there to be one.

Example:
    >>> hold_every_row(cache)  # doctest: +SKIP
"""

from __future__ import annotations

from typing import Any


def hold_every_row(cache: Any) -> Any:
    """
    Read every table and link view of a cache which leaves them in the database.

    Example:
        >>> cache = hold_every_row(create_cache(db))  # doctest: +SKIP


    :param cache: A loaded cache, of any backend.
    :return: The same cache.
    """
    storage = cache.storage
    for table in (*storage.main_tables.values(), *storage.link_tables.values()):
        hold = getattr(table, "hold_rows", None)
        if callable(hold):
            hold()
    return cache

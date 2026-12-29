"""
Say how many backup copies a library wants of each file.

This is for files without a backup policy of their own. It is a library setting, so everything
which judges, reports or plans backups for one library goes by the same number.

Example:
    >>> wanted_copies(None), wanted_copies("0"), wanted_copies(2)
    (1, 0, 2)
"""

from __future__ import annotations

import json
from typing import Any

BACKUP_COPIES_SETTING = "backup_copies"
DEFAULT_BACKUP_COPIES = 1
MOST_BACKUP_COPIES = 100


def wanted_copies(value: object) -> int:
    """
    Read a value of the setting, going by the default if it is none.

    Example:
        >>> wanted_copies("off"), wanted_copies(" 3 "), wanted_copies("many")
        (0, 3, 1)


    :param value: What the setting holds, or None if it is not set.
    :return: Number of backup copies, from 0 to 100.
    """
    copies = parsed_copies(value)
    return DEFAULT_BACKUP_COPIES if copies is None else copies


def parsed_copies(value: object) -> int | None:
    """
    Read a number of copies, written as a number or as off.

    Example:
        >>> parsed_copies("OFF"), parsed_copies(101), parsed_copies(True)
        (0, None, None)


    :param value: The value.
    :return: The number, or None if it is not one from 0 to 100.
    """
    if isinstance(value, bool) or not isinstance(value, int | str):
        return None
    text = str(value).strip()
    if text.casefold() == "off":
        return 0
    if not (text.isascii() and text.isdigit() and len(text) <= 3):
        return None
    return int(text) if int(text) <= MOST_BACKUP_COPIES else None


def library_backup_copies(macros: Any) -> int:
    """
    Read a library's setting as it is now.

    Example:
        >>> library_backup_copies(database.macros)  # doctest: +SKIP
        1


    :param macros: The library's portable SQL macros, or None without a catalogue.
    :return: Number of backup copies which a file without its own policy needs.
    """
    if macros is None:
        return DEFAULT_BACKUP_COPIES
    rows = macros.get_rows(
        "preferences", where={"preference_key": BACKUP_COPIES_SETTING}
    )
    for row in rows:
        try:
            return wanted_copies(json.loads(row["preference_value"]))
        except TypeError, ValueError:
            break
    return DEFAULT_BACKUP_COPIES


__all__ = [
    "BACKUP_COPIES_SETTING",
    "DEFAULT_BACKUP_COPIES",
    "library_backup_copies",
    "parsed_copies",
    "wanted_copies",
]

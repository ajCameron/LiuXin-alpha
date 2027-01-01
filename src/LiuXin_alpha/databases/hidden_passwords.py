"""
Keep a database's password out of whatever is shown, logged or saved.

A PostgreSQL library may be opened by an address which holds a password. Only connecting
needs it. Everything else should get the address from here.

Example:
    >>> without_passwords("postgresql://reader:example@localhost/library")
    'postgresql://reader:***@localhost/library'
"""

from __future__ import annotations

import hashlib
from collections.abc import Mapping
from copy import deepcopy
from typing import Any
from urllib.parse import unquote, urlsplit

HIDDEN = "***"

# What says how to reach a library, in the options of a job.
_CONNECTION_OPTIONS = ("database_path", "database_metadata")


def is_server_address(address: str) -> bool:
    """
    Tell a PostgreSQL address from a file. Either may be given where a library is opened.

    Example:
        >>> is_server_address("postgresql://localhost/library"), is_server_address("library.sqlite")
        (True, False)


    :param address: What a library is opened by.
    :return: True for an address, also for one which makes no sense otherwise.
    """
    return address.strip().casefold().startswith(("postgres:", "postgresql:"))


def without_passwords(value: Any) -> Any:
    """
    Copy an address, or connection options which hold some, with each password hidden.

    Example:
        >>> without_passwords({"database_path": "library.sqlite", "password": "example"})
        {'database_path': 'library.sqlite', 'password': '***'}


    :param value: Text, a mapping of options, or anything else, which is returned as it is.
    :return: The same without passwords. An address which has none stays exactly the same.
    """
    if isinstance(value, Mapping):
        return {
            key: HIDDEN
            if item and "password" in str(key).casefold()
            else without_passwords(item)
            for key, item in value.items()
        }
    if not isinstance(value, str) or not is_server_address(value):
        return value
    from LiuXin_alpha.databases.database_driver_plugins.PostgreSQL.config import (
        redact_postgres_url,
    )

    shown = redact_postgres_url(value)
    return shown if HIDDEN in unquote(shown) or shown.startswith("<") else value


def hide_connection(options: Mapping[str, Any]) -> dict[str, Any]:
    """
    Copy a job's options without the password of the library it works on.

    Example:
        >>> hide_connection({"database_path": "postgresql://a:b@c/d", "title": "a:b"})
        {'database_path': 'postgresql://a:***@c/d', 'title': 'a:b'}


    :param options: The options a job is started with.
    :return: What may be saved. ``fill_in_connection`` is the way back.
    """
    return {
        name: without_passwords(value) if name in _CONNECTION_OPTIONS else value
        for name, value in options.items()
    }


def fill_in_connection(
    options: Mapping[str, Any], connection: Mapping[str, Any] | None
) -> dict[str, Any]:
    """
    Put back the passwords of the library which is open.

    If the password has changed since the options were saved, the new one is used.

    Example:
        >>> library = {"database_path": "postgresql://a:new@c/d"}
        >>> fill_in_connection({"database_path": "postgresql://a:***@c/d"}, library)
        {'database_path': 'postgresql://a:new@c/d'}


    :param options: Saved options, with passwords or without.
    :param connection: How the open library was reached, if that is known.
    :return: A copy in which every address that belongs to that library is complete.
    """
    filled = dict(options)
    for name in _CONNECTION_OPTIONS:
        if connection is None or name not in filled or name not in connection:
            continue
        if without_passwords(filled[name]) == without_passwords(connection[name]):
            filled[name] = deepcopy(connection[name])
    return filled


def name_for_address(address: str) -> str | None:
    """
    Name the library at an address, for a folder of its own.

    Who connects doesn't matter, and isn't given away.

    Example:
        >>> name_for_address("postgresql://a:b@c/d") == name_for_address("postgresql://c/d")
        True
        >>> name_for_address("library.sqlite") is None
        True


    :param address: A PostgreSQL address, or a file.
    :return: Sixteen letters and digits, or None for a file.
    """
    if not is_server_address(address):
        return None
    parts = urlsplit(address)
    place = f"{parts.hostname or ''}:{parts.port or 5432}{parts.path}"
    return hashlib.sha256(place.encode()).hexdigest()[:16]

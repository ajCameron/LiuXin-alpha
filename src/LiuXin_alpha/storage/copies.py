"""Check a copy by reading it, for jobs which put files in Stores themselves."""

from __future__ import annotations

from typing import Any

from LiuXin_alpha.storage.api import StorageError, StoreNotFound


def inspect_copy(store: Any, key: str, *, size: int, sha256: str) -> dict[str, Any]:
    """
    Read what a Store has at an address, and compare it with what should be there.

    Example:
        >>> inspect_copy(store, "ab/cd.epub", size=9, sha256=digest)["state"]  # doctest: +SKIP
        'verified'


    :param store: The Store.
    :param key: The address in it.
    :param size: How many bytes there should be.
    :param sha256: Their checksum.
    :return: Plain facts for the catalogue's owner: ``copy_key``, ``size``, ``sha256``,
        ``state`` (a ``ReplicaState``) and ``problem``.
    """
    found: dict[str, Any] = {"copy_key": key, "size": None, "sha256": None}
    location = store.location(key)
    try:
        found["size"] = store.stat(location).size
        found["sha256"] = store.compute_digest(location, "sha256").value
    except StoreNotFound as error:
        return found | {"state": "missing", "problem": str(error) or "missing"}
    except StorageError as error:
        problem = str(error) or type(error).__name__
        return found | {"state": "unavailable", "problem": problem}
    if (found["size"], found["sha256"]) == (size, sha256):
        return found | {"state": "verified", "problem": None}
    return found | {"state": "corrupt", "problem": "copy differs from its source"}


__all__ = ["inspect_copy"]

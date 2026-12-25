"""Interpret persisted Store rows for clients choosing where to put new files."""

from __future__ import annotations

from collections.abc import Iterable
from typing import Any


def active_store_destinations(rows: Iterable[Any]) -> list[dict[str, str]]:
    """
    Keep configured Stores which may receive active replicas.

    Read-only Stores, Stores without the active mode, and Stores marked offline are
    left out. This reads configuration alone, so it works without a storage manager;
    it does not probe whether a Store is reachable.

    :param rows: Store rows, in the order they should be offered.
    :return: UUID, name and root URI text for each usable Store.
    """
    from LiuXin_alpha.storage.api import ReplicaMode
    from LiuXin_alpha.storage.utils.store_configuration import (
        store_configuration_from_row,
    )

    destinations = []
    for row in rows:
        configuration = store_configuration_from_row(row)
        if (
            configuration.read_only
            or ReplicaMode.ACTIVE not in configuration.supported_replica_modes
            or str(row["store_online_status"]).lower() == "offline"
        ):
            continue
        destinations.append(
            {
                "store_uuid": str(configuration.store_uuid),
                "store_name": configuration.store_name,
                "store_root_uri": configuration.store_root_uri,
            }
        )
    return destinations

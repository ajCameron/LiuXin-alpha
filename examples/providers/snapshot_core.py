"""Browse explicit foreign records through Core without touching a catalogue.

Run with ``PYTHONPATH=src python examples/providers/snapshot_core.py``.
Real applications pass their Library facade instead of the database stand-in.
"""

import json
from types import SimpleNamespace

from liuxin_alpha_plugins.providers.api import (
    MetadataClaim,
    ProviderRecordRef,
    SourceRecord,
)
from liuxin_alpha_plugins.providers.snapshot import SnapshotProvider

from LiuXin_alpha.core.factory import create_core


def main() -> None:
    """Print a source record through the normal transport-stable query boundary."""
    source = SnapshotProvider(
        provider_id="example-index",
        snapshot_id="example-v1",
        records=(
            SourceRecord(
                ProviderRecordRef("example-index", "title", "42"),
                (MetadataClaim("title", "An external title"),),
            ),
        ),
    )
    core = create_core(
        library=SimpleNamespace(database=object()), providers=(source,), preferences={}
    )
    try:
        print(
            json.dumps(
                core.query(
                    "providers.search",
                    {
                        "provider_id": "example-index",
                        "query": "title",
                        "limit": 20,
                    },
                ),
                indent=2,
            )
        )
    finally:
        core.shutdown()


if __name__ == "__main__":
    main()

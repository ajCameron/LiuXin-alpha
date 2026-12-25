"""Keep reproducible benchmark scratch out of future repository snapshots."""

from __future__ import annotations

from pathlib import Path

from tests.support.source_snapshot import tracked_files


def test_generated_scratch_is_not_tracked() -> None:
    """Ignore rules alone cannot prevent already tracked caches from returning."""
    root = Path(__file__).resolve().parents[2]
    tracked = sorted(
        name
        for name in tracked_files(root)
        if name == ".tmp" or name.startswith(".tmp/")
    )
    assert not tracked, f"Generated benchmark scratch is tracked: {tracked}"

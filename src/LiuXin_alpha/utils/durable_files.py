"""Make finished files survive a loss of power, on every system."""

from __future__ import annotations

import os
from pathlib import Path


def sync_file(path: str | os.PathLike[str]) -> None:
    """Flush a finished file to the disk before anything relies on it.

    Windows refuses to flush a file which was opened only for reading. Opening it for
    writing as well changes nothing in it. Elsewhere reading is enough, and a finished
    file may already be read-only.
    """
    with Path(path).open("rb+" if os.name == "nt" else "rb") as stream:
        os.fsync(stream.fileno())

"""Select application imports for checkout and installed-archive subprocess tests."""

from __future__ import annotations

import os
import sysconfig
from pathlib import Path


def application_import_root(repository: Path) -> Path:
    """Use checkout sources only in development; archives exercise installed code.

    Example:
        ``application_import_root(Path(__file__).resolve().parents[2])`` supplies
        a subprocess PYTHONPATH without importing the application in its parent.

    :param repository: Root containing the suite's source fixtures.
    :return: Checkout src directory or this interpreter's installed package directory.
    """
    if (repository / ".git").exists() and os.environ.get(
        "LIUXIN_INSTALLED_ECOSYSTEM"
    ) != "1":
        return repository / "src"
    return Path(sysconfig.get_paths()["purelib"])

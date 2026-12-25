"""Read source-file provenance in either a checkout or its published sdist."""

import json
import re
import subprocess
from pathlib import Path


def tracked_files(root: Path) -> set[str]:
    """Return the committed snapshot's file inventory without inventing Git state."""
    if (root / ".git").exists():
        result = subprocess.run(
            ["git", "ls-files", "-z"],
            cwd=root,
            check=True,
            capture_output=True,
            text=True,
        )
        return set(result.stdout.split("\0")) - {""}
    record = json.loads((root / "source-provenance.json").read_text())
    if not re.fullmatch(r"[a-f0-9]{40}", record.get("source_commit", "")):
        raise ValueError("Published source requires an immutable source commit")
    files = record["tracked_files"]
    if not isinstance(files, list) or any(
        not isinstance(name, str)
        or Path(name).is_absolute()
        or ".." in Path(name).parts
        or "\\" in name
        for name in files
    ):
        raise ValueError("Invalid published source file inventory")
    return set(files)

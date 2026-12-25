"""Record the exact committed source and fixture revisions before building an sdist."""

import json
import subprocess
from pathlib import Path


def git(root: Path, *args: str) -> str:
    return subprocess.check_output(["git", *args], cwd=root, text=True).strip()


def main():
    root = Path(__file__).resolve().parents[1]
    if git(root, "status", "--porcelain"):
        raise SystemExit("Commit source and data-submodule changes before packaging")
    data = root / "LiuXin_alpha_data"
    if (
        not (data / "md_test_books").is_dir()
        or not (data / "calibre_libraries").is_dir()
    ):
        raise SystemExit(
            "Initialize the pinned LiuXin_alpha_data submodule before packaging"
        )
    if git(data, "status", "--porcelain"):
        raise SystemExit("Fixture data has uncommitted changes")
    fixture_commit = git(data, "rev-parse", "HEAD")
    if git(root, "ls-tree", "HEAD", "LiuXin_alpha_data") != (
        f"160000 commit {fixture_commit}\tLiuXin_alpha_data"
    ):
        raise SystemExit("Commit the exact fixture submodule revision before packaging")
    record = {
        "schema_version": 1,
        "source_commit": git(root, "rev-parse", "HEAD"),
        "tracked_files": sorted(set(git(root, "ls-files", "-z").split("\0")) - {""}),
        "fixture_revisions": {"LiuXin_alpha_data": fixture_commit},
    }
    (root / "source-provenance.json").write_text(json.dumps(record, indent=2) + "\n")


if __name__ == "__main__":
    main()

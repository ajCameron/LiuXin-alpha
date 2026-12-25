"""Exercise release archives without falling back to a surrounding Git checkout."""

import json
import subprocess

import pytest

from tests.support.source_snapshot import tracked_files


def test_archive_uses_its_own_snapshot_inside_another_checkout(tmp_path):
    subprocess.run(["git", "init", "-q", str(tmp_path)], check=True)
    archive = tmp_path / "archive"
    archive.mkdir()
    (archive / "source-provenance.json").write_text(
        json.dumps(
            {
                "source_commit": "a" * 40,
                "tracked_files": ["src/module.py", "docs/README.md"],
            }
        )
    )
    assert tracked_files(archive) == {"src/module.py", "docs/README.md"}


@pytest.mark.parametrize(
    "record",
    [
        {"source_commit": "main", "tracked_files": []},
        {"source_commit": "a" * 40, "tracked_files": ["../outside.py"]},
    ],
)
def test_invalid_archive_provenance_fails(tmp_path, record):
    (tmp_path / "source-provenance.json").write_text(json.dumps(record))
    with pytest.raises(ValueError):
        tracked_files(tmp_path)


def test_archive_without_provenance_fails(tmp_path):
    with pytest.raises(FileNotFoundError):
        tracked_files(tmp_path)

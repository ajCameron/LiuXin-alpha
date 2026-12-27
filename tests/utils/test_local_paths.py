"""Check that paths and ``file:`` URIs are told apart, on this system and on Windows."""

import os
from datetime import UTC, datetime
from pathlib import Path

import pytest

from LiuXin_alpha.utils import date, local_paths


@pytest.mark.parametrize("name", ["plain", "with space", "é 文 %41 # ?"])
def test_a_file_uri_names_the_path_it_was_made_from(tmp_path, name):
    path = tmp_path / name
    uri = path.as_uri()
    assert local_paths.location_scheme(uri) == "file"
    assert local_paths.location_scheme(str(path)) == ""
    quoted = uri.removeprefix("file://")
    assert Path(local_paths.file_uri_path(quoted)) == path


@pytest.mark.skipif(os.name != "posix", reason="only POSIX names may hold any byte")
def test_a_posix_name_keeps_bytes_which_are_not_text(tmp_path):
    path = Path(os.fsdecode(os.fsencode(tmp_path) + b"/\xff"))
    quoted = path.as_uri().removeprefix("file://")
    assert Path(local_paths.file_uri_path(quoted)) == path


def test_a_windows_drive_is_not_a_scheme(monkeypatch):
    monkeypatch.setattr(local_paths.os, "name", "nt")
    assert local_paths.location_scheme("C:\\books") == ""
    assert local_paths.location_scheme("c:/books") == ""
    assert local_paths.location_scheme("s3://bucket/books") == "s3"
    assert local_paths.location_scheme("file:///C:/books") == "file"
    assert local_paths.file_uri_path("/C:/my%20books") == "C:\\my books"


@pytest.mark.parametrize("error", [ValueError, OSError, OverflowError])
def test_a_date_outside_the_clocks_range_survives(monkeypatch, error):
    """Windows knows no local time before 1970, which once lost older books their dates."""

    def refuse(*_):
        raise error("out of range")

    monkeypatch.setattr(date.time, "localtime", refuse)
    old = datetime(1818, 1, 1, tzinfo=UTC)
    assert date.as_local_time(old).astimezone(UTC) == old

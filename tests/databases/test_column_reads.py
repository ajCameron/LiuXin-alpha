"""
Read chosen columns, and find text with an unexpected ending, as every row's check would.

Example:
    python -m pytest -q tests/databases/test_column_reads.py
"""

from __future__ import annotations

import pytest

from LiuXin_alpha.databases.column_reads import ids_not_ending_with, read_columns


def check_column_reads(macros):
    """Check both reads on any backend, against rows whose answers are plain to see."""
    series = [
        macros.insert_row("series", {"series": name}) for name in ("One", "Two", "Three")
    ]
    named = ("series", "series_id")
    assert read_columns(macros, "series", named, where={"series": "Two"}) == [
        ("Two", series[1])
    ]
    assert read_columns(macros, "series", ("series",), where={"series": "None"}) == []
    work = macros.insert_row("works", {"work_title": "Emma"})
    other = macros.insert_row("works", {"work_title": "Emma's"})
    macros.insert_row("works", {"work_title": ""})
    unnamed = macros.insert_row("works", {"work_title": None})
    short = macros.insert_row("works", {"work_title": "a"})

    def odd(ending):
        return ids_not_ending_with(macros, "works", "work_id", "work_title", ending)

    assert odd("ma") == [other, short]
    assert odd("'s") == [work, short]
    assert odd("a") == [other]
    assert (unnamed,) in read_columns(
        macros, "works", ("work_id",), where={"work_title": None}
    )


def check_joined_reads(macros):
    """Check that a joined table's columns follow, and are None where it has no row."""
    asset = macros.insert_row("digital_assets", {"digital_asset_size_bytes": 7})
    for key, owner in (("a", asset), ("b", None)):
        macros.insert_row(
            "asset_replicas",
            {"asset_replica_storage_key": key, "asset_replica_digital_asset_id": owner},
        )
    assert read_columns(
        macros,
        "asset_replicas",
        ("asset_replica_storage_key",),
        joined=(
            "digital_assets",
            "asset_replica_digital_asset_id",
            ("digital_asset_size_bytes",),
        ),
    ) == [("a", 7), ("b", None)]


def test_reads_name_columns_and_endings(db):
    check_column_reads(db.macros)


def test_joined_columns_follow_the_row_which_names_them(db):
    check_joined_reads(db.macros)


def test_reads_see_the_callers_transaction(db):
    with db.macros.transaction():
        work = db.macros.insert_row("works", {"work_title": "Emma"})
        assert read_columns(
            db.macros, "works", ("work_id",), where={"work_title": "Emma"}
        ) == [(work,)]


def test_unknown_columns_are_refused(db):
    for table, columns in (("works", ("work_title; --",)), ("works", ("series",))):
        with pytest.raises(Exception, match="column"):
            read_columns(db.macros, table, columns)

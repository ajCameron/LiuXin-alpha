"""Convert whole tables as rows are converted one at a time, for every type of column."""

from itertools import product

import pytest

from LiuXin_alpha.databases.database_driver_plugins.SQL.databasedriver.value_casting_mixin import (
    ValueCastingMixin,
)

TYPES = (
    "",
    "INTEGER",
    "TEXT",
    "REAL",
    "NUMERIC",
    "BLOB",
    "BOOLEAN",
    "DATETIME",
    "PYSET",
    "PYLIST",
    "PYDICT",
)
VALUES = (None, 1, 0, -2.5, 3.0, "12", "3.5", "text", "", b"12", b"\xff", True, "[1, 2]")


def _outcome(convert):
    """Give a conversion's value and exact type, or the type of its error."""
    try:
        value = convert()
    except Exception as error:
        return type(error)
    return repr(value), type(value)


@pytest.mark.parametrize("kind", TYPES)
def test_whole_tables_convert_as_single_rows_do(kind):
    caster = ValueCastingMixin()
    caster._declared_types_cache = {"sample": {"kept": "INTEGER", "value": kind}}
    names = ("kept", "value")

    def one(row):
        return caster._row_to_dict(table="sample", headings=names, row=row)["value"]

    for first, second in product(VALUES, repeat=2):
        rows = [(1, first), (2, second)]
        singly = _outcome(lambda: [one(row) for row in rows])
        assert singly == _outcome(
            lambda: [
                row["value"]
                for row in caster._rows_to_dicts(
                    table="sample", headings=names, rows=rows
                )
            ]
        )
        assert singly == _outcome(
            lambda: list(
                caster._converted_columns(table="sample", headings=names, rows=rows)[1]
            )
        )
    assert caster._converted_columns(table="sample", headings=names, rows=[]) == [
        (),
        (),
    ]

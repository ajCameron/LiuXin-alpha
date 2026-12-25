"""Paging state, sorted selections, lossless exports and related previews."""

import csv
import io
import json
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from LiuXin_alpha.databases.database import Database
from LiuXin_alpha.databases.row import Row
from LiuXin_alpha.surfaces.terminal.browser import TextDatabaseBrowser
from LiuXin_alpha.surfaces.terminal.commands.list_rows import ListCommand, page_list
from LiuXin_alpha.surfaces.terminal.commands.list_support import (
    export_page,
    parse_options,
    render_related,
)


@pytest.mark.parametrize(
    "args",
    [
        ["--sort"],
        ["--columns", "name,"],
        ["--unknown"],
        ["--export"],
        ["--sort", "name", "--sort", "id"],
    ],
)
def test_invalid_options(args):
    with pytest.raises(ValueError):
        parse_options(args)


def test_search_value_is_not_parsed_as_an_option():
    assert parse_options(["--search", "--details", "--sort", "name"])[1] == [
        "--search",
        "--details",
    ]


@pytest.mark.parametrize("suffix", ["csv", "json"])
def test_export_preserves_unicode_quotes_and_newlines_and_never_overwrites(
    tmp_path, suffix
):
    path = tmp_path / f"records.{suffix}"
    rows = [{"name": '雪, "quoted"\nline', "number": 7, "empty": None}]
    export_page(path, rows, list(rows[0]), complete=True)
    if suffix == "json":
        assert json.loads(path.read_text()) == rows
    else:
        with path.open(newline="") as stream:
            assert list(csv.DictReader(stream))[0] == {
                "name": rows[0]["name"],
                "number": "7",
                "empty": "",
            }
    original = path.read_bytes()
    with pytest.raises(FileExistsError):
        export_page(path, [], list(rows[0]), complete=True)
    assert path.read_bytes() == original
    with pytest.raises(ValueError, match="incomplete"):
        export_page(tmp_path / "partial.json", rows, list(rows[0]), complete=False)
    assert not (tmp_path / "partial.json").exists()


def test_failed_query_preserves_list_position_and_formatting():
    host = Mock(page_size=2)
    host.resolve_table.return_value = "agents"
    host.get_table_columns.return_value = [
        "agent_id",
        "agent_canonical_name",
        "agent_type",
    ]
    host.get_table_id_column.return_value = "agent_id"
    host.model.query_rows.return_value = SimpleNamespace(
        records=[{"agent_id": 9}], total_count=8, complete=True
    )
    ListCommand().execute(
        host,
        ["agents", "--sort", "-name", "--columns", "id,name", "--details", "Clarke"],
    )
    state = host._list_window
    host.model.query_rows.side_effect = RuntimeError("offline")
    with pytest.raises(RuntimeError):
        page_list(host, [], 1)
    assert host._list_window is state
    host.model.query_rows.side_effect = None
    page_list(host, ["3"], 1)
    assert host._list_window.offset == 2
    assert host._list_window.limit == 3
    assert host._list_window.term == "Clarke"
    assert host._list_window.sort == (
        {"field": "agent_canonical_name", "ascending": False},
        "agent_id",
    )
    assert host._list_window.columns == ("agent_id", "agent_canonical_name")
    assert host._list_window.detailed
    for args in (["0"], ["1001"], ["2", "3"]):
        with pytest.raises(ValueError):
            page_list(host, args, 1)


def test_related_preview_bounds_and_failure_are_explicit():
    host = Mock()
    host.model.related_tables.return_value = ["works"]
    host.model.query_rows.side_effect = [
        SimpleNamespace(records=[{"work_id": 4}], total_count=12, complete=True),
        SimpleNamespace(records=[{"role": "author"}], total_count=12, complete=False),
    ]
    host.model.link_capabilities.return_value = {
        "link_table": "work_agent_links",
        "type_column": "role",
    }
    host.db.driver_wrapper.get_link_column.return_value = "agent_id"
    render_related(host, "agents", {"agent_id": 1}, "agent_id")
    assert all(
        call.kwargs["limit"] == 3 for call in host.model.query_rows.call_args_list
    )
    assert host.model.query_rows.call_args_list[0].kwargs["relation"] == {
        "table": "agents",
        "ids": [1],
    }
    assert "Related works: 12; showing 1" in [
        c.args[0] for c in host.emit.call_args_list
    ]
    assert "Role preview is incomplete." in [
        c.args[0] for c in host.emit.call_args_list
    ]
    host.model.query_rows.side_effect = RuntimeError("offline")
    render_related(host, "agents", {"agent_id": 1}, "agent_id")
    assert "unavailable: offline" in host.emit.call_args.args[0]


def test_real_sorted_paging_export_and_relations(tmp_path):
    with Database(
        metadata={"database_path": str(tmp_path / "features.sqlite")},
        create=True,
        backup=False,
        storage_startup_on_add=False,
    ) as database:
        agents = [
            Row.from_idless_row_dict(
                database,
                table="agents",
                row_dict={"agent_type": "person", "agent_canonical_name": name},
            )
            for name in ("Zeta Writer", "Alpha Writer", "Middle Writer", "Other")
        ]
        work = Row.from_idless_row_dict(
            database, table="works", row_dict={"work_title": "A linked book"}
        )
        database.interlink_rows(primary_row=work, secondary_row=agents[1], type="aut")
        output = io.StringIO()
        browser = TextDatabaseBrowser(database, output=output)

        def run(line):
            output.seek(0)
            output.truncate()
            browser.execute_line(line)
            return output.getvalue()

        first = run("list agents Writer 1:1 --sort name --columns id,name")
        assert "Alpha Writer" in first and "Zeta Writer" not in first
        assert "next for more" in first
        assert "Middle Writer" in run("next")
        assert "Zeta Writer" in run("next")
        assert "previous list position retained" in run("next")
        assert browser._list_window.offset == 2
        assert "Middle Writer" in run("prev")
        assert "Alpha Writer" in run("prev")
        assert "first page" in run("prev")
        path = tmp_path / "selected.json"
        run(f"list agents Writer 1:2 --sort -name --columns name --export {path}")
        assert json.loads(path.read_text()) == [
            {"agent_canonical_name": "Zeta Writer"},
            {"agent_canonical_name": "Middle Writer"},
        ]
        run("next")  # export is not repeated by paging
        assert "Alpha Writer" in output.getvalue()
        related = run("list agents Alpha --related")
        assert "A linked book" in related
        assert "aut" in related
        assert "unavailable" not in related
        run("browse agents 1")
        assert browser._list_window is None
        run("next")
        assert browser.window.offset == 1
        run("list agents Writer 1:1")
        run("use works")
        assert browser._list_window is None

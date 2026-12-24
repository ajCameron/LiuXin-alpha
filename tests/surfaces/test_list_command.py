"""List search/range parsing, query boundaries and real catalog integration."""

import io
from types import SimpleNamespace
from unittest.mock import Mock, create_autospec

import pytest

from LiuXin_alpha.core import CoreClientAPI
from LiuXin_alpha.databases.database import Database
from LiuXin_alpha.databases.row import Row
from LiuXin_alpha.surfaces.terminal.browser import TextDatabaseBrowser
from LiuXin_alpha.surfaces.terminal.browser_components.rows import list_search_columns
from LiuXin_alpha.surfaces.terminal.commands.list_rows import ListCommand, _selection


@pytest.mark.parametrize(
    "args,expected",
    [
        ([], ("", 20, 0)),
        (["Clarke"], ("Clarke", 20, 0)),
        (["10:100"], ("", 91, 9)),
        (["Clarke", "1:20"], ("Clarke", 20, 0)),
        (["Arthur C. Clarke", "2:2"], ("Arthur C. Clarke", 1, 1)),
        (["--search", "1984"], ("1984", 20, 0)),
        (["--search", "Title: subtitle", "2:4"], ("Title: subtitle", 3, 1)),
        (["10", "100"], ("", 10, 100)),
        (["0", "-1"], ("", 1, 0)),
    ],
)
def test_selection(args, expected):
    assert _selection(args, 20) == expected


@pytest.mark.parametrize(
    "args",
    [
        ["0:10"],
        ["10:2"],
        ["1:"],
        [":10"],
        ["-1:10"],
        ["1:1001"],
        ["1001"],
        ["Clarke", "bad"],
        ["10", "bad"],
        ["Arthur", "C", "Clarke"],
        ["10", "0", "extra"],
        [""],
        [" "],
        ["--search"],
        ["--search", ""],
        ["--search", "Clarke", "1:2", "extra"],
    ],
)
def test_invalid_selection(args):
    with pytest.raises(ValueError):
        _selection(args, 20)


def test_query_uses_name_fields_order_and_result_positions():
    host = Mock(page_size=20)
    host.resolve_table.return_value = "agents"
    host.get_table_columns.return_value = [
        "agent_id",
        "agent_canonical_name",
        "agent_sort_name",
        "agent_note",
    ]
    host.get_table_id_column.return_value = "agent_id"
    host.model.query_rows.return_value = SimpleNamespace(
        records=[{"agent_id": 500, "agent_canonical_name": "Clarke"}],
        total_count=100,
        complete=True,
    )
    ListCommand().execute(host, ["agent", "Clarke", "10:10"])
    host.model.query_rows.assert_called_once_with(
        "agents",
        text="Clarke",
        text_fields=["agent_canonical_name", "agent_sort_name"],
        sort=("agent_id",),
        offset=9,
        limit=1,
    )
    assert "rows 10..10 of 100" in host.emit.call_args_list[0].args[0]
    host.table_slice.assert_not_called()


def test_empty_and_incomplete_results_are_explicit():
    host = Mock(page_size=20)
    host.resolve_table.return_value = "agents"
    host.get_table_columns.return_value = ["agent_id", "agent_canonical_name"]
    host.get_table_id_column.return_value = "agent_id"
    host.model.query_rows.return_value = SimpleNamespace(
        records=[], total_count=3, complete=False
    )
    ListCommand().execute(host, ["agents", "10:20"])
    messages = [call.args[0] for call in host.emit.call_args_list]
    assert "rows 0..0 of at least 3 (partial)" in messages[0]
    assert "(no rows)" in messages
    assert "incomplete" in messages[-1]
    host.format_rows_as_table.assert_not_called()


@pytest.mark.parametrize(
    "table,columns,expected",
    [
        (
            "works",
            ["work_id", "work_title", "work_canonical_title"],
            ["work_title", "work_canonical_title"],
        ),
        (
            "files",
            ["file_id", "file_name", "file_original_name"],
            ["file_name", "file_original_name"],
        ),
        (
            "stores",
            ["store_id", "store_name", "store_kind", "store_root_uri"],
            ["store_name"],
        ),
        ("tags", ["tag_id", "tag", "tag_phash"], ["tag", "tag_phash"]),
        ("custom", ["custom_id", "custom_value"], []),
    ],
)
def test_search_fields(table, columns, expected):
    assert list_search_columns(table, columns) == expected


def test_help_and_completion(monkeypatch):
    output = io.StringIO()
    browser = TextDatabaseBrowser(
        create_autospec(CoreClientAPI, instance=True), output=output
    )
    monkeypatch.setattr(
        browser, "_table_token_completion_candidates", lambda token: ["agents"]
    )
    assert "agents" in browser.command_completion_candidates("list ag").candidates
    assert (
        "--search" in browser.command_completion_candidates("list agents --").candidates
    )
    assert (
        "--details"
        in browser.command_completion_candidates("list agents --").candidates
    )
    browser.execute_line("help list")
    assert "list agents 'Clarke' 1:20" in output.getvalue()
    assert "not ID values" in output.getvalue()
    assert browser._commands["head"] is browser._commands["top"]
    assert browser._commands["list"] is not browser._commands["top"]


def test_missing_table_and_unsupported_search_are_actionable():
    host = Mock(page_size=20)
    with pytest.raises(ValueError, match="Usage: list"):
        ListCommand().execute(host, [])
    host.resolve_table.return_value = "custom"
    host.get_table_columns.return_value = ["custom_id", "custom_value"]
    with pytest.raises(ValueError, match="use search custom"):
        ListCommand().execute(host, ["custom", "Clarke"])
    host.model.query_rows.assert_not_called()


def test_real_catalog_search_and_ranges(tmp_path):
    with Database(
        metadata={"database_path": str(tmp_path / "list.sqlite")},
        create=True,
        backup=False,
        storage_startup_on_add=False,
    ) as database:
        for name in (
            "Arthur C. Clarke",
            "Unrelated Writer",
            "Susanna CLARKE",
            "Straße Author",
        ):
            Row.from_idless_row_dict(
                database,
                row_dict={"agent_type": "person", "agent_canonical_name": name},
                table="agents",
            )
        output = io.StringIO()
        browser = TextDatabaseBrowser(database, output=output)
        browser.execute_line("list agents 'clarke' 2:2")
        assert "Susanna CLARKE" in output.getvalue()
        assert "Arthur C. Clarke" not in output.getvalue()
        assert "rows 2..2 of 2" in output.getvalue()
        output.seek(0)
        output.truncate()
        browser.execute_line("list agents 'STRASSE'")
        assert "Straße Author" in output.getvalue()
        output.seek(0)
        output.truncate()
        browser.execute_line("list agents 'clarke' 10:20")
        assert "rows 0..0 of 2" in output.getvalue()
        assert "(no rows)" in output.getvalue()
        output.seek(0)
        output.truncate()
        browser.execute_line("list agents 'Clarke Arthur'")
        assert "Arthur C. Clarke" in output.getvalue()
        assert "Susanna CLARKE" not in output.getvalue()
        Row.from_idless_row_dict(
            database, row_dict={"work_title": "1984"}, table="works"
        )
        output.seek(0)
        output.truncate()
        browser.execute_line("list works --search '1984'")
        assert "rows 1..1 of 1" in output.getvalue()
        assert "1984" in output.getvalue()
        output.seek(0)
        output.truncate()
        browser.execute_line("list agents --details 'Clarke Arthur' 1:1")
        rendered = output.getvalue()
        assert "Result 1 | agents:" in rendered
        assert "Arthur C. Clarke" in rendered
        assert "Susanna CLARKE" not in rendered
        assert "canonical_name" in rendered
        assert "person" in rendered
        output.seek(0)
        output.truncate()
        browser.execute_line("list agents --details 'No such writer'")
        assert "(no rows)" in output.getvalue()
        assert "Result 1" not in output.getvalue()
        assert browser.current_table is None


@pytest.mark.parametrize(
    "table,id_column", [("agents", "agent_id"), ("works", "work_id")]
)
def test_detailed_list_preserves_query_and_renders_each_record(table, id_column):
    host = Mock(page_size=20)
    host.resolve_table.return_value = table
    host.get_table_columns.return_value = [id_column]
    host.get_table_id_column.return_value = id_column
    rows = [{id_column: 41}, {id_column: 85}]
    host.model.query_rows.return_value = SimpleNamespace(
        records=rows, total_count=9, complete=False
    )
    host.render_row_details.side_effect = ["First card", "Second card"]
    ListCommand().execute(host, [table, "--details", "3:4"])
    host.model.query_rows.assert_called_once_with(
        table, text="", text_fields=(), sort=(id_column,), offset=2, limit=2
    )
    messages = [call.args[0] for call in host.emit.call_args_list]
    assert f"\nResult 3 | {table}:41" in messages
    assert f"\nResult 4 | {table}:85" in messages
    assert "First card" in messages and "Second card" in messages
    assert "incomplete" in messages[-1]
    assert host.render_row_details.call_count == 2
    host.format_rows_as_table.assert_not_called()

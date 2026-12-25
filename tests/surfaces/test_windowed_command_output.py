"""Command tables fit their pane and retain structure across resize/expansion."""

import curses
import io
from types import SimpleNamespace
from unittest.mock import create_autospec

import pytest
from prompt_toolkit.utils import get_cwidth

from LiuXin_alpha.core import CoreClientAPI
from LiuXin_alpha.surfaces.terminal.presentation import render_ascii_table
from LiuXin_alpha.surfaces.terminal.windowed_components.output import ReflowableOutput
from LiuXin_alpha.surfaces.terminal.windowed_components.workspace import Workspace
from LiuXin_alpha.surfaces.terminal.windowed_ui import (
    WindowedUiConfig,
    _CursesUiDriver,
    _WindowedTextDatabaseBrowser,
)


@pytest.fixture
def console(monkeypatch):
    size = [40, 120]
    driver = _CursesUiDriver(None, config=WindowedUiConfig(), history_file=None)
    browser = _WindowedTextDatabaseBrowser(
        create_autospec(CoreClientAPI, instance=True),
        ui_driver=driver,
        input=io.StringIO(),
        output=io.StringIO(),
    )
    driver._stdscr = SimpleNamespace(getmaxyx=lambda: tuple(size))
    driver._workspace = Workspace(driver)
    driver._workspace.focus = "console"
    monkeypatch.setattr(driver, "_render", lambda **kwargs: None)
    return browser, driver, size


def assert_fits(driver):
    width = driver._console_content_width()
    lines = driver._wrapped_console_lines()
    assert all(get_cwidth(line) <= width for line in lines)
    for line in lines:
        if line.startswith("|"):
            assert line.endswith("|")
        if line.startswith("+"):
            assert line.endswith("+")
    return "\n".join(lines)


@pytest.mark.parametrize(
    "table,prefix,label",
    [
        ("agents", "agent", "canonical_name"),
        ("works", "work", "title"),
        ("files", "file", "name"),
        ("stores", "store", "name"),
    ],
)
@pytest.mark.parametrize("detailed", [False, True])
def test_list_commands_prioritize_identity(
    console, monkeypatch, table, prefix, label, detailed
):
    browser, driver, size = console
    row = {
        f"{prefix}_id": 1,
        f"{prefix}_type": "person",
        f"{prefix}_{label}": "A useful descriptive label",
        f"{prefix}_created_timestamp_ep_k": 1797999466560,
    }
    monkeypatch.setattr(browser, "resolve_table", lambda token: token)
    monkeypatch.setattr(browser, "get_table_columns", lambda name: list(row))
    monkeypatch.setattr(browser, "get_table_id_column", lambda name: f"{prefix}_id")
    monkeypatch.setattr(browser, "table_slice", lambda *args, **kwargs: [row])
    monkeypatch.setattr(browser, "get_table_row_count", lambda name: 1)
    monkeypatch.setattr(
        browser.model,
        "query_rows",
        lambda *args, **kwargs: SimpleNamespace(
            records=[row], total_count=1, complete=True
        ),
    )
    browser.execute_line(f"list {table}" + (" --details" if detailed else ""))
    assert browser.get_terminal_width() == 58
    text = assert_fits(driver)
    assert label in text
    assert "A useful descriptive label" in text
    if detailed:
        assert "1797999466560" in text
        assert f"Result 1 | {table}:1" in text
        driver._workspace.handle_key(curses.KEY_F9)
        assert label in assert_fits(driver)
        size[:] = [24, 80]
        assert label in assert_fits(driver)
    else:
        assert "1797999466560" not in text
        assert f"row {table}:<id>" in text
    assert any(isinstance(entry, ReflowableOutput) for entry in driver._lines)


def test_tables_reflow_without_rerunning_command(console):
    browser, driver, size = console
    headers = [
        "job_id",
        "label",
        "state",
        "backend",
        "submitted",
        "started",
        "finished",
        "duration",
    ]
    rows = [
        [
            "job-1",
            "Ingest metadata",
            "finished",
            "local",
            "yesterday",
            "today",
            "now",
            "123",
        ]
    ]
    browser.emit(browser.render_table(headers, rows))
    assert_fits(driver)
    driver._workspace.handle_key(curses.KEY_F9)
    assert browser.get_terminal_width() == 117
    assert "duration" in assert_fits(driver)
    rows[0][1] = "changed after emission"
    assert "changed" not in assert_fits(driver)
    driver._workspace.handle_key(curses.KEY_F9)
    assert browser.get_terminal_width() == 58
    for dimensions in ([24, 80], [40, 160], [40, 120]):
        size[:] = dimensions
        assert_fits(driver)


def test_detail_sections_and_unicode_alignment(console):
    browser, driver, size = console
    browser.emit(
        browser.render_detail_sections(
            [
                ("Identity", [("name", "書籍の著者"), ("combining", "Cafe\u0301")]),
                ("Dates", [("created", 1797999466560)]),
            ]
        )
    )
    for dimensions in ([40, 120], [24, 60], [40, 180]):
        size[:] = dimensions
        text = assert_fits(driver)
        assert "Identity" in text and "Dates" in text
        assert "1797999466560" in text
    table = render_ascii_table(
        ["id", "名前"],
        [[1, "書籍"], [2, "Cafe\u0301"], [3, "tab\tname\x1b"]],
        max_table_width=30,
    )
    assert len({get_cwidth(line) for line in table.splitlines()}) == 1
    assert max(map(get_cwidth, table.splitlines())) <= 30
    assert "\x1b" not in table and "\t" not in table


def test_scrollback_uses_rendered_line_count(console):
    browser, driver, size = console
    browser.emit(
        browser.render_table(
            ["id", "name"], [[number, "record"] for number in range(40)]
        )
    )
    assert len(driver._lines) == 1
    driver._workspace.handle_key(curses.KEY_PPAGE)
    assert driver._console_scroll_offset == driver._console_visible_log_rows()
    assert driver._console_scroll_offset > len(driver._lines)
    driver._workspace.handle_key(curses.KEY_NPAGE)
    assert driver._console_scroll_offset == 0


def test_output_buffer_remains_bounded(console):
    from collections import deque

    browser, driver, size = console
    driver._lines = deque(maxlen=20)
    for number in range(10):
        browser.emit(browser.render_table(["id"], [[number]]))
    assert sum(len(str(entry).splitlines()) for entry in driver._lines) <= 20
    assert "9" in assert_fits(driver)
    browser.emit(browser.render_table(["id"], [[number] for number in range(100)]))
    assert len(driver._lines) <= 20
    assert sum(len(str(entry).splitlines()) for entry in driver._lines) <= 20
    assert isinstance(driver._lines[-1], ReflowableOutput)
    size[:] = [24, 60]
    assert "99" in assert_fits(driver)


def test_help_prose_wraps_at_words_and_preserves_indentation(console):
    browser, driver, size = console
    original = (
        "    add creator          Interactive wizard to add a creator (human agent)."
    )
    browser.emit(original)
    lines = driver._wrapped_console_lines()
    assert all(line.startswith("    ") for line in lines)
    assert " ".join(lines).split() == original.split()
    assert_fits(driver)


def test_detail_cards_indent_style_and_snapshot_values(console):
    browser, driver, size = console
    rows = [("name", "A descriptive agent name"), ("note", None), ("count", 0)]
    browser.emit(browser.render_detail_sections([("Identity", rows)]))
    rows[0] = ("name", "changed later")
    lines = driver._wrapped_console_lines()
    assert any(line == "  Identity" and line.role == "heading" for line in lines)
    assert any(line.startswith("    name") and line.label_cells for line in lines)
    assert any("(empty)" in line and line.role == "muted" for line in lines)
    assert any(
        "count" in line and "0" in line and line.role == "field" for line in lines
    )
    assert "changed later" not in "\n".join(lines)
    for dimensions in ([24, 60], [40, 160]):
        size[:] = dimensions
        text = assert_fits(driver)
        assert "\x1b" not in text
        assert "Identity" in text
        assert any(
            getattr(line, "role", "") == "heading"
            for line in driver._wrapped_console_lines()
        )


def test_detail_card_draws_headings_labels_and_empty_values(console):
    from LiuXin_alpha.surfaces.terminal.windowed_components.output import DetailLine

    browser, driver, size = console
    calls = []
    driver._stdscr = SimpleNamespace(
        getmaxyx=lambda: (40, 120),
        addstr=lambda row, col, text, attr: calls.append((text, attr)),
    )
    display = driver._workspace.display
    display.box(
        "Console",
        [
            DetailLine("  Identity", role="heading"),
            DetailLine("    Name : Ada", label_cells=11),
            DetailLine("    Note : (empty)", role="muted"),
        ],
        (0, 0, 8, 60),
    )
    assert any(text == "  Identity" and attr & curses.A_BOLD for text, attr in calls)
    assert any(text == "    Name : " and attr & curses.A_BOLD for text, attr in calls)
    assert any("(empty)" in text and attr & curses.A_DIM for text, attr in calls)


def test_no_color_environment_keeps_monochrome_emphasis(console, monkeypatch):
    browser, driver, size = console
    display = driver._workspace.display
    monkeypatch.setenv("NO_COLOR", "")

    def unexpected():
        raise AssertionError("Colour setup must not run with NO_COLOR")

    monkeypatch.setattr(curses, "has_colors", unexpected)
    display._colors()
    assert display.heading == curses.A_BOLD


def test_detail_scrollback_budget_keeps_section_with_retained_fields():
    from LiuXin_alpha.surfaces.terminal.windowed_components.output import DetailSnapshot

    output = ReflowableOutput(
        [
            DetailSnapshot.capture_section(
                "Identity", [("name", "Wide value " * 8)] * 20, 120
            )
        ],
        40,
    )
    tail = output.tail(12, 40)
    assert len(tail.lines(40)) <= 12
    assert any(line == "  Identity" for line in tail.lines(40))

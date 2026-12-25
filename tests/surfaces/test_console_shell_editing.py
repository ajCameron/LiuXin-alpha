"""Shell-like completion menus and editing without launching an operating-system shell."""

import curses
import io
from unittest.mock import create_autospec

import pytest

from LiuXin_alpha.core import CoreClientAPI
from LiuXin_alpha.surfaces.terminal.browser import TextDatabaseBrowser
from LiuXin_alpha.surfaces.terminal.windowed_components.workspace_display import (
    input_view,
)
from LiuXin_alpha.surfaces.terminal.windowed_ui import WindowedUiConfig, _CursesUiDriver


@pytest.fixture
def driver(monkeypatch):
    browser = TextDatabaseBrowser(
        create_autospec(CoreClientAPI, instance=True),
        input=io.StringIO(),
        output=io.StringIO(),
    )
    ui = _CursesUiDriver(None, config=WindowedUiConfig(), history_file=None)
    ui.browser = browser
    monkeypatch.setattr(ui, "_render", lambda **kwargs: None)
    return ui


def test_blank_tab_lists_registered_commands_without_inserting(driver):
    driver._complete_current_input()
    assert driver._current_input == ""
    assert {"help", "import", "jobs"} <= set(driver._completion_matches)
    driver._complete_current_input()
    assert driver._current_input.strip() == driver._completion_matches[0]
    driver._complete_current_input(direction=-1)
    assert driver._current_input.strip() == driver._completion_matches[-1]


@pytest.mark.parametrize(
    "line,expected",
    [
        ("jobs ", {"show", "tail", "list"}),
        ("jobs show 123 --", {"--wait", "--traceback"}),
        ("import disk --", {"--store-name"}),
        ("help imp", {"import", "import-folder"}),
    ],
)
def test_contextual_completion(driver, line, expected):
    assert expected <= set(
        driver.browser.command_completion_candidates(line).candidates
    )


def test_edit_at_cursor_and_complete_before_arguments(driver):
    driver._current_input = "hel works"
    driver._input_cursor = 3
    driver._complete_current_input()
    assert driver._current_input == "help works"
    assert driver._input_cursor == 4
    driver._handle_buffer_key(curses.KEY_HOME)
    driver._insert_input("x")
    assert driver._current_input == "xhelp works"
    driver._handle_buffer_key(curses.KEY_BACKSPACE)
    driver._handle_buffer_key(curses.KEY_DC)
    assert driver._current_input == "elp works"
    driver._handle_buffer_key(curses.KEY_END)
    driver._handle_buffer_key(curses.KEY_LEFT)
    driver._insert_input("!")
    assert driver._current_input == "elp work!s"


def test_completion_replaces_rest_of_current_token(driver):
    driver._current_input = "help works"
    driver._input_cursor = 3
    driver._complete_current_input()
    assert driver._current_input == "help works"
    assert driver._input_cursor == 4


def test_word_delete_cut_and_yank(driver):
    driver._current_input = "import My\\ Books/"
    driver._handle_buffer_key("\x17")
    assert driver._current_input == "import My\\ "
    driver._handle_buffer_key("\x19")
    assert driver._current_input == "import My\\ Books/"
    driver._handle_buffer_key("\x01")
    driver._handle_buffer_key("\x0b")
    assert driver._current_input == ""
    driver._handle_buffer_key("\x19")
    driver._handle_buffer_key("\x15")
    assert driver._current_input == ""
    driver._handle_buffer_key("\x17")
    assert driver._current_input == ""


def test_history_restores_draft_and_cursor(driver):
    driver._history = ["help", "jobs list"]
    driver._current_input = "import ./Books"
    driver._input_cursor = 7
    driver._handle_buffer_key(curses.KEY_UP)
    assert driver._current_input == "jobs list"
    driver._handle_buffer_key(curses.KEY_DOWN)
    assert driver._current_input == "import ./Books"
    assert driver._input_cursor == 7


def test_edit_dismisses_menu_and_empty_word_delete_is_safe(driver):
    driver._complete_current_input()
    driver._insert_input("h")
    assert driver._completion_matches == ()
    driver._handle_buffer_key("\x01")
    driver._handle_buffer_key("\x17")
    assert driver._current_input == "h"


def test_viewport_keeps_middle_cursor_visible():
    text, column = input_view("0123456789 ABC", 5, 8)
    assert text == "01234567"
    assert column == 5
    text, column = input_view("0123456789 ABC", 12, 8)
    assert text == "56789 AB"
    assert column == 7
    text, column = input_view("書籍 Books", 2, 6)
    assert text == "書籍 B"
    assert column == 4


@pytest.mark.parametrize("dismiss", ["\n", "\x1b"])
def test_modal_prompt_dismisses_menu_without_accepting(driver, monkeypatch, dismiss):
    keys = iter(["\t", dismiss, "help", "\n"])
    monkeypatch.setattr(driver, "_read_key_with_refresh", lambda: next(keys))
    assert driver.read_line("command> ") == "help"

"""Headless keyboard, layout, caching, and read-only workspace regressions."""

import curses
import os
from contextlib import nullcontext
from types import SimpleNamespace

import pytest

from LiuXin_alpha.surfaces.terminal.windowed_components.catalog import (
    detail_lines,
    record_key,
)
from LiuXin_alpha.surfaces.terminal.windowed_components.workspace import Workspace
from LiuXin_alpha.surfaces.terminal.windowed_components.workspace_display import (
    clip_cells,
    input_tail,
)
from LiuXin_alpha.surfaces.terminal.windowed_ui import WindowedUiConfig, _CursesUiDriver


class Browser:
    page_size = 2
    database_path = "catalog.sqlite"

    def __init__(self):
        self.calls = []
        self.fail = False
        self.records = [
            {"work_id": number, "title": f"Book {number}"} for number in range(5)
        ]
        self.log = "first\nsecond\n"

    def supports_core_queries(self):
        return True

    def core_runtime_status_summary(self):
        return "Connected"

    def execute_core_query(self, name, *, payload):
        self.calls.append((name, payload))
        if self.fail:
            raise RuntimeError("offline")
        if name == "health.live":
            return {"live": True}
        if name == "browse.works":
            records = [
                row
                for row in self.records
                if payload.get("text", "").casefold() in row["title"].casefold()
            ]
            return {
                "records": records[
                    payload["offset"] : payload["offset"] + payload["limit"]
                ],
                "total_count": len(records),
            }
        if name == "browse.work":
            return {"work": self.records[payload["work_id"]]}
        if name == "browse.category.items":
            return {
                "records": [
                    {"table": "persons", "id": 1, "label": "Alice"},
                    {"table": "organizations", "id": 1, "label": "Studio"},
                ],
                "total_count": 2,
            }
        if name == "storage.stores.list":
            return {"stores": [{"store_uuid": "a", "store_name": "Shelf"}]}
        if name == "jobs.list":
            return {"jobs": [{"job_id": "job1", "state": "running"}], "total": 1}
        if name == "jobs.log.read":
            offset = payload["offset"]
            return {
                "text": self.log[offset:],
                "next_offset": len(self.log),
                "available": True,
            }
        raise AssertionError(name)


@pytest.fixture
def workspace():
    driver = _CursesUiDriver(object(), config=WindowedUiConfig(), history_file=None)
    driver.browser = Browser()
    workspace = Workspace(driver)
    driver._workspace = workspace
    workspace.catalog.refresh()
    return workspace


def test_navigation_caches_pages_and_inspects_only_on_enter(workspace):
    browser = workspace.driver.browser
    before = len(browser.calls)
    workspace.handle_key(curses.KEY_DOWN)
    assert len(browser.calls) == before
    workspace.handle_key("\n")
    assert browser.calls[-1] == ("browse.work", {"work_id": 1})
    workspace.handle_key("\x1b")
    workspace.handle_key(curses.KEY_NPAGE)
    assert workspace.catalog.page.offset == 2
    workspace.handle_key(curses.KEY_F3)
    workspace.handle_key(curses.KEY_F2)
    assert workspace.catalog.page.offset == 2
    assert all(
        name in {"browse.works", "browse.work", "browse.category.items"}
        for name, _ in browser.calls
    )


def test_search_cancel_apply_and_empty_result(workspace):
    workspace.handle_key("/")
    workspace.handle_key("x")
    workspace.handle_key("\x1b")
    assert workspace.catalog.page.text == ""
    workspace.handle_key("/")
    for character in "missing":
        workspace.handle_key(character)
    workspace.handle_key("\n")
    assert workspace.catalog.page.total == 0
    workspace.handle_key("\n")
    assert workspace.catalog.page.details == []


def test_refresh_preserves_selection_and_marks_errors_stale(workspace):
    workspace.catalog.move(1)
    workspace.catalog.refresh()
    assert workspace.catalog.selected_record()["work_id"] == 1
    workspace.driver.browser.fail = True
    workspace.catalog.refresh()
    assert "STALE" in workspace.catalog.page.error
    assert workspace.catalog.selected_record()["work_id"] == 1
    workspace.driver.browser.fail = False
    workspace.driver.browser.records = []
    workspace.catalog.refresh()
    assert workspace.catalog.selected_record() is None


def test_author_identity_and_store_snapshot(workspace):
    workspace.catalog.select_view("Authors")
    first, second = workspace.catalog.page.records
    assert record_key("Authors", first) != record_key("Authors", second)
    workspace.catalog.select_view("Stores")
    before = len(workspace.driver.browser.calls)
    workspace.catalog.search("shelf")
    assert len(workspace.driver.browser.calls) == before
    assert workspace.catalog.page.total == 1


def test_commands_blank_eof_history_and_quit(workspace):
    workspace.handle_key(curses.KEY_F7)
    assert workspace.handle_key("\n") == "\n"
    assert workspace.handle_key("\x04") == ""
    for character in "help":
        workspace.handle_key(character)
    assert workspace.handle_key("\n") == "help\n"
    workspace.handle_key(curses.KEY_UP)
    assert workspace.driver._current_input == "help"
    assert workspace.handle_key(curses.KEY_F10) == "quit\n"


@pytest.fixture
def workspace_clock(monkeypatch):
    now = [100.0]
    monkeypatch.setattr(
        "LiuXin_alpha.surfaces.terminal.windowed_components.workspace.time",
        SimpleNamespace(monotonic=lambda: now[0]),
    )
    return now


@pytest.mark.parametrize("focus", ["list", "details", "activity", "console"])
def test_double_escape_exits_from_any_pane(workspace, workspace_clock, focus):
    workspace.focus = focus
    assert workspace.handle_key("\x1b") is None
    assert workspace.focus == "list"
    assert workspace.exit_armed
    workspace_clock[0] += 0.5
    assert workspace.handle_key("\x1b") == "quit\n"
    assert not workspace.exit_armed


def test_escape_expiry_and_other_keys_cancel_exit(workspace, workspace_clock):
    workspace.handle_key("\x1b")
    workspace_clock[0] += 1.0
    assert not workspace.exit_armed
    assert workspace.handle_key("\x1b") is None
    workspace.handle_key(curses.KEY_DOWN)
    assert not workspace.exit_armed
    assert workspace.handle_key("\x1b") is None
    workspace.handle_key(curses.KEY_RESIZE)
    assert workspace.exit_armed
    assert workspace.handle_key("\x1b") == "quit\n"


@pytest.mark.parametrize("mode", ["help", "search"])
def test_escape_dismissal_does_not_arm_exit(workspace, workspace_clock, mode):
    workspace.handle_key(curses.KEY_F1 if mode == "help" else "/")
    assert workspace.handle_key("\x1b") is None
    assert not workspace.help and workspace.search_text is None
    assert not workspace.exit_armed
    assert workspace.handle_key("\x1b") is None
    assert workspace.handle_key("\x1b") == "quit\n"


def test_escape_in_nested_prompt_does_not_exit(workspace, monkeypatch):
    workspace.modal = True
    keys = iter(["\x1b", "\x1b", "x", "\n"])
    monkeypatch.setattr(workspace.driver, "_read_key_with_refresh", lambda: next(keys))
    assert workspace.driver.read_line("Name: ") == "x"
    assert not workspace.exit_armed


def test_exit_hint_survives_polling_and_expires(
    workspace, workspace_clock, monkeypatch
):
    messages = []
    monkeypatch.setattr(
        workspace.display,
        "put",
        lambda row, column, text, width, *args: messages.append(text),
    )
    monkeypatch.setattr(workspace.display, "_panes", lambda rows, columns: None)
    monkeypatch.setattr(curses, "curs_set", lambda visible: None)
    workspace.driver._stdscr = SimpleNamespace(move=lambda row, column: None)
    workspace.handle_key("\x1b")
    workspace.poll(force=True)
    workspace.display._workspace(24, 80)
    assert "Esc again to quit" in messages
    messages.clear()
    workspace_clock[0] += 1.1
    workspace.display._workspace(24, 80)
    assert "Esc again to quit" not in messages


@pytest.mark.parametrize("delay", [50, 1000])
def test_escape_decode_delay_is_bounded_and_restored(workspace, monkeypatch, delay):
    driver = workspace.driver
    delays, saved = [], []
    screen = SimpleNamespace(keypad=lambda enabled: None, timeout=lambda value: None)
    monkeypatch.setattr(curses, "curs_set", lambda visible: None)
    monkeypatch.setattr(curses, "get_escdelay", lambda: delay)
    monkeypatch.setattr(curses, "set_escdelay", delays.append)
    monkeypatch.setattr(driver, "_rebuild_windows", lambda: None)
    monkeypatch.setattr(driver, "load_history", lambda: None)
    monkeypatch.setattr(driver, "save_history", lambda: saved.append(True))
    monkeypatch.setattr(driver, "_render", lambda **kwargs: None)
    monkeypatch.setattr(
        "LiuXin_alpha.surfaces.terminal.windowed_components.output_capture.OutputCapture",
        lambda driver: nullcontext(),
    )

    def fail():
        raise ValueError("session failed")

    with pytest.raises(ValueError, match="session failed"):
        driver._wrapped_main(screen, fail)
    assert delays == [min(delay, 100), delay]
    assert saved == [True]


def test_incremental_bounded_job_log_and_scroll(workspace):
    workspace.driver._job_output_job_id = "job1"
    workspace.poll(force=True)
    assert list(workspace.log_lines) == ["first", "second"]
    workspace.scroll["activity"] = 1
    workspace.driver.browser.log += "third\n"
    workspace.poll(force=True)
    assert list(workspace.log_lines) == ["first", "second", "third"]
    assert workspace.scroll["activity"] == 1
    assert workspace.driver.browser.calls[-1][1]["offset"] == len("first\nsecond\n")
    assert workspace.driver.browser.calls[-1][1]["max_bytes"] == 65536
    workspace.driver.browser.log += "line\n" * 5000
    workspace.poll(force=True)
    assert len(workspace.log_lines) == 4000


@pytest.mark.parametrize("shape", [(40, 120), (24, 80), (16, 60), (5, 20), (1, 1)])
def test_layout_bounds_and_redraw_has_no_queries(workspace, monkeypatch, shape):
    calls = []

    def addstr(row, column, text, attribute=0):
        assert 0 <= row < shape[0]
        assert 0 <= column < shape[1]
        assert len(text) <= shape[1] - column
        calls.append(text)

    workspace.driver._stdscr = SimpleNamespace(
        getmaxyx=lambda: shape,
        erase=lambda: None,
        addstr=addstr,
        noutrefresh=lambda: None,
        move=lambda row, column: None,
    )
    monkeypatch.setattr(curses, "doupdate", lambda: None)
    monkeypatch.setattr(curses, "curs_set", lambda visible: None)
    monkeypatch.setattr(curses, "has_colors", lambda: False)
    before = len(workspace.driver.browser.calls)
    for focus in ("list", "details", "activity", "console"):
        workspace.focus = focus
        workspace.render()
    assert len(workspace.driver.browser.calls) == before
    assert calls


def test_cell_clipping_and_secret_redaction():
    assert clip_cells("界x", 2) == "界"
    assert clip_cells("e\u0301x", 1) == "e\u0301"
    assert clip_cells("界x", 2, ascii_only=True) == "?x"
    assert input_tail("ab界e\u0301", 3) == "界e\u0301"
    assert "hidden" not in "\n".join(
        detail_lines({"configuration": {"key": "hidden"}, "token": "hidden"})
    )


def test_missing_core_capability_leaves_console_available(workspace):
    workspace.driver.browser.supports_core_queries = lambda: False
    workspace.catalog.refresh()
    assert "requires Core" in workspace.catalog.page.error
    workspace.handle_key(curses.KEY_F7)
    assert workspace.handle_key("\n") == "\n"


def test_command_prompts_remain_modal_and_completion_is_delegated(
    workspace, monkeypatch
):
    driver = workspace.driver
    workspace.modal = True
    keys = iter([curses.KEY_F3, "x", "\n"])
    monkeypatch.setattr(driver, "_read_key_with_refresh", lambda: next(keys))
    assert driver.read_line("Name: ") == "x"
    assert workspace.catalog.view == "Books"
    completed = []
    monkeypatch.setattr(
        driver,
        "_complete_current_input",
        lambda *, direction: completed.append(direction),
    )
    workspace.handle_key(curses.KEY_F7)
    workspace.handle_key("\t")
    workspace.handle_key(curses.KEY_BTAB)
    assert completed == [1, -1]


def test_focus_help_and_resize_preserve_input(workspace):
    workspace.handle_key(curses.KEY_F7)
    workspace.handle_key("x")
    workspace.handle_key(curses.KEY_F6)
    assert workspace.focus == "list"
    workspace.handle_key(curses.KEY_F1)
    workspace.handle_key("z")
    assert workspace.help
    assert workspace.driver._current_input == "x"
    workspace.handle_key("\x1b")
    assert not workspace.help
    assert workspace.driver._current_input == "x"


def test_completion_menu_enter_and_escape_do_not_execute_or_arm_exit(workspace):
    workspace.handle_key(curses.KEY_F7)
    driver = workspace.driver
    driver._current_input = "help"
    driver._completion_matches = ("help", "history")
    assert workspace.handle_key("\n") is None
    assert driver._current_input == "help"
    assert driver._completion_matches == ()
    driver._completion_matches = ("help", "history")
    workspace.handle_key("\x1b")
    assert workspace.focus == "console"
    assert not workspace.exit_armed
    assert driver._current_input == "help"
    assert workspace.handle_key("\n") == "help\n"


def test_completion_popup_pages_all_matches(workspace, monkeypatch):
    driver = workspace.driver
    driver._completion_matches = tuple(f"command-{index}" for index in range(35))
    driver._completion_index = 23
    boxes = []
    monkeypatch.setattr(
        workspace.display, "box", lambda *args, **kwargs: boxes.append((args, kwargs))
    )
    monkeypatch.setattr(workspace.display, "put", lambda *args, **kwargs: None)
    workspace.display._completions(24, 80)
    args, kwargs = boxes[0]
    assert "21-30/35" in args[0]
    assert len(args[1]) == 10
    assert kwargs["selected"] == 3


def test_monochrome_does_not_initialize_colors(workspace, monkeypatch):
    monkeypatch.setenv("NO_COLOR", "1")
    monkeypatch.setattr(
        curses, "start_color", lambda: pytest.fail("Color initialized despite NO_COLOR")
    )
    workspace.display._colors()
    assert workspace.display.heading == curses.A_BOLD


def test_command_loop_can_resume_after_blank_enter(workspace, monkeypatch):
    keys = iter([curses.KEY_F7, "\n", "h", "\n", curses.KEY_F10])
    monkeypatch.setattr(workspace.driver, "_read_key_with_refresh", lambda: next(keys))
    assert workspace.read_command("prompt> ") == "\n"
    assert workspace.read_command("prompt> ") == "h\n"
    assert workspace.read_command("prompt> ") == "quit\n"


def test_resize_reconciles_kernel_dimensions_without_sigwinch(workspace, monkeypatch):
    resized = []
    workspace.driver._stdscr = SimpleNamespace(getmaxyx=lambda: (40, 120))
    monkeypatch.setattr(os, "get_terminal_size", lambda descriptor: (80, 24))
    monkeypatch.setattr(
        curses, "resizeterm", lambda rows, columns: resized.append((rows, columns))
    )
    workspace.display._sync_terminal_size()
    assert resized == [(24, 80)]


def test_folder_activity_pauses_during_prompts_and_preserves_selection(workspace):
    from unittest.mock import Mock

    activity = Mock(changed=True)
    activity.lines.return_value = ["Folder import: Adding books"]
    workspace.driver.browser.folder_activity = activity
    workspace.catalog.move(1)
    selected = workspace.catalog.selected_record()["work_id"]
    workspace.modal = True
    workspace.poll(force=True)
    activity.poll.assert_not_called()
    workspace.modal = False
    workspace.poll(force=True)
    activity.poll.assert_called_once()
    assert workspace.catalog.selected_record()["work_id"] == selected
    assert workspace.activity_lines()[0] == "Folder import: Adding books"

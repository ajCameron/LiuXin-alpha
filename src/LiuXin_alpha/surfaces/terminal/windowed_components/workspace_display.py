"""Terminal-cell-safe, ASCII-bordered rendering of cached workspace snapshots."""

from __future__ import annotations

import curses
import locale
import os
import unicodedata
from typing import Any

from .catalog import record_label

DRAW_ERRORS = (curses.error, UnicodeError)
RESIZE_ERRORS = (OSError, ValueError, curses.error)


def clip_cells(text: str, width: int, *, ascii_only: bool = False) -> str:
    result: list[str] = []
    used = 0
    for character in str(text):
        if ascii_only and ord(character) > 127:
            character = "?"
        if unicodedata.category(character).startswith("C"):
            character = " "
        cells = (
            0
            if unicodedata.combining(character)
            else (2 if unicodedata.east_asian_width(character) in "WF" else 1)
        )
        if used + cells > width:
            break
        if cells or result:
            result.append(character)
        used += cells
    return "".join(result)


def cell_width(text: str) -> int:
    return sum(
        0
        if unicodedata.combining(character)
        else (2 if unicodedata.east_asian_width(character) in "WF" else 1)
        for character in text
    )


def input_tail(text: str, width: int) -> str:
    start = len(text)
    remaining = width
    for character in reversed(text):
        cells = cell_width(character)
        if cells > remaining:
            break
        remaining -= cells
        start -= 1
    return clip_cells(text[start:], width)


def wrap_cells(lines: list[str], width: int) -> list[str]:
    wrapped = []
    for line in lines:
        part = ""
        used = 0
        for character in str(line).expandtabs(4):
            if unicodedata.category(character).startswith("C"):
                character = " "
            cells = cell_width(character)
            if used + cells > max(2, width):
                wrapped.append(part)
                part, used = "", 0
            part += character
            used += cells
        wrapped.append(part)
    return wrapped


HELP = [
    "Keyboard catalog browser (navigation is read-only)",
    "F2 Books   F3 Authors   F4 Stores   F5 Jobs",
    "F6 next pane   F7 command input   F8 refresh   F10 quit",
    "List: Up/Down select; PageUp/PageDown change page",
    "Enter: inspect selection; Jobs also attaches its log",
    "/ search Books/Authors/Stores; Enter applies; Esc cancels",
    "Details/activity: arrows and page keys scroll; Home/End jump",
    "Esc closes help/details or returns to the list",
    "Esc twice within one second quits; other keys cancel the exit hint",
    "Closing help or cancelling search does not arm exit; prompts stay modal",
    "Console: Enter runs commands; Up/Down history; Tab completion",
    "Blank Enter is harmless. Ctrl-D on empty command exits.",
    "Command prompts are modal. Existing commands may change data.",
    "Narrow screens: F6 switches the visible workspace pane.",
]


class WorkspaceDisplay:
    def __init__(self, workspace: Any) -> None:
        self.workspace = workspace
        self.heading = curses.A_BOLD
        self.ascii_only = "UTF" not in locale.getpreferredencoding(False).upper()
        self.colors_initialized = False
        self.repaint = True

    def _colors(self) -> None:
        if self.colors_initialized:
            return
        self.colors_initialized = True
        try:
            if not os.environ.get("NO_COLOR") and curses.has_colors():
                curses.start_color()
                curses.use_default_colors()
                curses.init_pair(1, curses.COLOR_CYAN, -1)
                self.heading |= curses.color_pair(1)
        except curses.error:
            pass

    def put(
        self, row: int, column: int, text: str, width: int, attribute: int = 0
    ) -> None:
        screen = self.workspace.driver._stdscr
        if screen is None:
            return
        rows, columns = screen.getmaxyx()
        if not (0 <= row < rows and 0 <= column < columns):
            return
        text = clip_cells(
            text, min(width, columns - column - 1), ascii_only=self.ascii_only
        )
        try:
            screen.addstr(row, column, text, attribute)
        except DRAW_ERRORS:
            pass

    def box(
        self,
        title: str,
        lines: list[str],
        geometry: tuple[int, int, int, int],
        *,
        selected: int = -1,
    ) -> None:
        top, left, height, width = geometry
        if height < 3 or width < 4:
            return
        self.put(top, left, "+" + "-" * (width - 2) + "+", width, self.heading)
        self.put(top, left + 2, f" {title} ", width - 4, self.heading)
        for index in range(height - 2):
            self.put(top + index + 1, left, "|", 1)
            self.put(top + index + 1, left + width - 1, "|", 1)
            if index < len(lines):
                attribute = curses.A_REVERSE if index == selected else 0
                self.put(top + index + 1, left + 1, lines[index], width - 2, attribute)
        self.put(top + height - 1, left, "+" + "-" * (width - 2) + "+", width)

    def _results(self, geometry: tuple[int, int, int, int]) -> None:
        workspace = self.workspace
        page = workspace.catalog.page
        capacity = max(1, geometry[2] - 2)
        start = (page.selected // capacity) * capacity
        lines = [
            f"{'>' if index == page.selected else ' '} {page.offset + index + 1:>4} {record_label(workspace.catalog.view, record)}"
            for index, record in enumerate(page.records)
        ]
        title = f"{workspace.catalog.view} {page.offset + 1 if page.records else 0}-{page.offset + len(page.records)}/{page.total}"
        if page.text:
            title += f" /{page.text}"
        title += " [FOCUS]" if workspace.focus == "list" else ""
        self.box(
            title,
            lines[start:] or ["No matching records."],
            geometry,
            selected=page.selected - start if lines else -1,
        )

    def _pane(self, name: str, geometry: tuple[int, int, int, int]) -> None:
        workspace = self.workspace
        driver = workspace.driver
        if name == "list":
            self._results(geometry)
            return
        if name == "details":
            lines = workspace.catalog.page.details or [
                "Select a row and press Enter to inspect."
            ]
        elif name == "activity":
            lines = workspace.activity_lines()
        else:
            lines = wrap_cells(list(driver._lines), max(2, geometry[3] - 2))
        capacity = max(1, geometry[2] - 2)
        if name == "console":
            driver._console_scroll_offset = min(
                driver._console_scroll_offset, max(0, len(lines) - capacity)
            )
            end = max(0, len(lines) - driver._console_scroll_offset)
            lines = lines[max(0, end - capacity) : end]
        else:
            start = min(workspace.scroll[name], max(0, len(lines) - capacity))
            if name == "activity" and workspace.follow_log:
                start = max(0, len(lines) - capacity)
                workspace.scroll[name] = start
            lines = lines[start:]
        title = name.title() + (" [FOCUS]" if workspace.focus == name else "")
        self.box(title, lines, geometry)

    def render(self) -> None:
        workspace = self.workspace
        driver = workspace.driver
        screen = driver._stdscr
        if screen is None:
            return
        capture = getattr(driver, "_output_capture", None)
        if capture is not None:
            capture.drain()
        self._sync_terminal_size()
        if self.repaint:
            clear = getattr(screen, "clearok", None)
            if clear is not None:
                clear(True)
            self.repaint = False
        self._colors()
        rows, columns = screen.getmaxyx()
        screen.erase()
        if rows < 16 or columns < 60:
            self.put(
                0,
                0,
                "Esc again to quit"
                if workspace.exit_armed
                else "Resize to at least 60x16; F10 quits.",
                columns,
            )
        else:
            self._workspace(rows, columns)
        screen.noutrefresh()
        curses.doupdate()

    def _sync_terminal_size(self) -> None:
        try:
            columns, rows = os.get_terminal_size(0)
            if (
                rows > 0
                and columns > 0
                and self.workspace.driver._stdscr.getmaxyx() != (rows, columns)
            ):
                curses.resizeterm(rows, columns)
        except RESIZE_ERRORS:
            pass

    def _workspace(self, rows: int, columns: int) -> None:
        workspace = self.workspace
        driver = workspace.driver
        self.put(
            0,
            0,
            f"LiuXin | {driver.browser.database_path} | {workspace.status}",
            columns,
            self.heading,
        )
        self.put(
            1,
            0,
            workspace.catalog.page.error
            or "F2 Books  F3 Authors  F4 Stores  F5 Jobs | Read-only navigation",
            columns,
        )
        if workspace.help:
            self.box("Help - Esc closes", HELP, (2, 0, rows - 5, columns - 1))
        else:
            self._panes(rows, columns)
        prompt = driver._current_prompt + driver._current_input
        if workspace.search_text is not None:
            prompt = "Search / " + workspace.search_text
        prompt = input_tail(
            ("PROMPT " if workspace.modal else "") + prompt, columns - 2
        )
        self.put(rows - 3, 0, prompt, columns, curses.A_REVERSE)
        self.put(
            rows - 2,
            0,
            driver._completion_hint
            or "F1 Help | F6 Pane | F7 Command | / Search | Enter Inspect | Esc List",
            columns,
        )
        self.put(
            rows - 1,
            0,
            "Esc again to quit"
            if workspace.exit_armed
            else "F8 Refresh | F10 / Esc Esc Quit | PgUp/PgDn Page/Scroll",
            columns,
        )
        try:
            driver._stdscr.move(rows - 3, min(columns - 2, cell_width(prompt)))
            curses.curs_set(
                1
                if workspace.modal
                or workspace.focus == "console"
                or workspace.search_text is not None
                else 0
            )
        except curses.error:
            pass

    def _panes(self, rows: int, columns: int) -> None:
        workspace = self.workspace
        if columns >= 110 and rows >= 30:
            upper = max(8, (rows - 5) * 2 // 3)
            middle = columns // 2
            self._pane("list", (2, 0, upper, middle))
            self._pane("details", (2, middle, upper, columns - middle - 1))
            bottom = rows - upper - 5
            self._pane("console", (2 + upper, 0, bottom, middle))
            self._pane("activity", (2 + upper, middle, bottom, columns - middle - 1))
        else:
            self._pane(workspace.focus, (2, 0, rows - 5, columns - 1))

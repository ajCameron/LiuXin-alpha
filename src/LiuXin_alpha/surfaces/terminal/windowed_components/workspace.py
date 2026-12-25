"""Synchronous workspace input and bounded observation polling; no worker threads."""

from __future__ import annotations

import curses
import time
from collections import deque
from typing import Any

from .catalog import Catalog
from .workspace_display import WorkspaceDisplay


class Workspace:
    """Own workspace focus, modes and polling for one curses session."""

    def __init__(self, driver: Any) -> None:
        self.driver = driver
        self.catalog = Catalog(driver.browser)
        self.focus = "list"
        self.console_expanded = False
        self.scroll = {"details": 0, "activity": 0}
        self.help = False
        self.modal = False
        self.exit_deadline = 0.0
        self.search_text: str | None = None
        self.status = "Connected"
        self.last_poll = 0.0
        self.log_job: str | None = None
        self.log_offset = 0
        self.log_lines: deque[str] = deque(
            maxlen=max(100, driver.config.max_console_lines)
        )
        self.log_pending = ""
        self.log_error = ""
        self.follow_log = True
        self.telemetry: list[str] = []
        self.display = WorkspaceDisplay(self)

    def render(self) -> None:
        self.display.render()

    @property
    def exit_armed(self) -> bool:
        return time.monotonic() < self.exit_deadline

    def _escape_key(self) -> str | None:
        if (
            self.driver._completion_matches
            and self.focus == "console"
            and not self.help
        ):
            self.driver._reset_completion()
            self.exit_deadline = 0.0
            return None
        self.focus = "list"
        if self.help:
            self.help = False
            self.exit_deadline = 0.0
        elif self.exit_armed:
            self.exit_deadline = 0.0
            return "quit\n"
        else:
            self.exit_deadline = time.monotonic() + 1.0
        return None

    def poll(self, *, force: bool = False) -> None:
        now = time.monotonic()
        if not force and now - self.last_poll < max(
            0.2, self.driver.config.status_refresh_s
        ):
            return
        self.last_poll = now
        activity = getattr(self.driver.browser, "folder_activity", None)
        if activity is not None and not self.modal:
            activity.poll()
            if activity.changed:
                for page in self.catalog.pages.values():
                    page.loaded = False
                self.catalog.refresh()
                activity.changed = False
        try:
            health = self.catalog.query("health.live", {})
            self.status = (
                "Connected" if health.get("live") else "Closing / disconnected"
            )
        except Exception as exc:
            self.status = f"Status unavailable: {type(exc).__name__}"
        if self.catalog.view == "Jobs" and (force or not self.catalog.page.error):
            self.catalog.refresh()
        self._poll_log()
        if self.driver._telemetry_tables:
            self.telemetry = self.driver._build_telemetry_lines(max_lines=40)
        else:
            self.telemetry = []

    def _poll_log(self) -> None:
        job = self.driver._job_output_job_id
        if job != self.log_job:
            self.log_job, self.log_offset = job, 0
            self.log_lines.clear()
            self.log_pending, self.log_error = "", ""
            self.scroll["activity"] = 0
            self.follow_log = True
        if not job:
            return
        try:
            result = self.catalog.query(
                "jobs.log.read",
                {
                    "job_id": job,
                    "offset": self.log_offset,
                    "max_bytes": 65536,
                },
            )
            self.log_offset = int(result["next_offset"])
            self.log_error = (
                "" if result.get("available", True) else "Log not available yet."
            )
            text = self.log_pending + str(result.get("text", ""))
            parts = text.split("\n")
            self.log_pending = parts.pop()[-65536:]
            removed = max(
                0, len(self.log_lines) + len(parts) - (self.log_lines.maxlen or 4000)
            )
            self.log_lines.extend(parts)
            self.scroll["activity"] = max(0, self.scroll["activity"] - removed)
        except Exception as exc:
            self.log_error = f"Log unavailable: {type(exc).__name__}: {exc}"

    def activity_lines(self) -> list[str]:
        activity = getattr(self.driver.browser, "folder_activity", None)
        lines = activity.lines() if activity is not None else []
        lines += list(self.telemetry)
        if self.log_job:
            lines += [f"Job: {self.log_job}", self.log_error] + list(self.log_lines)
            if self.log_pending:
                lines.append(self.log_pending)
        return lines or [
            "No attached job. Select Jobs and press Enter.",
            "Existing telemetry commands attach activity here.",
        ]

    def read_command(self, prompt: str) -> str:
        driver = self.driver
        self.exit_deadline = 0.0
        self.display.repaint = True
        self.modal = False
        driver._current_prompt = prompt
        driver._current_input = ""
        driver._history_cursor = None
        driver._reset_completion()
        for page in self.catalog.pages.values():
            page.loaded = False
        self.catalog.refresh()
        self.poll(force=True)
        while True:
            self.poll()
            self.render()
            key = driver._read_key_with_refresh()
            if key is None:
                continue
            result = self.handle_key(key)
            if result is not None:
                self.modal = True
                return result

    def handle_key(self, key: str | int) -> str | None:
        if key not in ("\x1b", curses.KEY_RESIZE):
            self.exit_deadline = 0.0
        if key == curses.KEY_F10:
            return "quit\n"
        if key == "\x03":
            raise KeyboardInterrupt
        if self.search_text is not None:
            self.exit_deadline = 0.0
            self._search_key(key)
            return None
        if key == curses.KEY_F1:
            self.help = not self.help
            return None
        if key == "\x1b":
            return self._escape_key()
        if self.help:
            return None
        if self._function_key(key):
            return None
        if self.focus == "console":
            return self._console_key(key)
        self._browse_key(key)
        return None

    def _function_key(self, key: str | int) -> bool:
        views = dict(
            zip(
                (curses.KEY_F2, curses.KEY_F3, curses.KEY_F4, curses.KEY_F5),
                Catalog.views,
                strict=True,
            )
        )
        if key in views:
            self.catalog.select_view(views[key])
            self.focus = "list"
        elif key == curses.KEY_F6:
            panes = ("list", "details", "activity", "console")
            self.focus = panes[(panes.index(self.focus) + 1) % len(panes)]
        elif key == curses.KEY_F7:
            self.focus = "console"
        elif key == curses.KEY_F8:
            self.display.repaint = True
            self.catalog.refresh()
            self.poll(force=True)
        elif key == curses.KEY_F9:
            self.console_expanded = not self.console_expanded
            self.focus = "console"
            self.display.repaint = True
        else:
            return False
        return True

    def _console_key(self, key: str | int) -> str | None:
        driver = self.driver
        if key in ("\n", "\r", curses.KEY_ENTER):
            if driver._completion_matches:
                driver._reset_completion()
                return None
            return driver._accept_current_input() + "\n"
        if key == "\x04" and not driver._current_input:
            return ""
        if key in (curses.KEY_PPAGE, curses.KEY_NPAGE):
            delta = driver._console_visible_log_rows() * (
                1 if key == curses.KEY_PPAGE else -1
            )
            driver._scroll_console_relative(delta)
        elif key == "\t":
            driver._complete_current_input(direction=1)
        elif key == curses.KEY_BTAB:
            driver._complete_current_input(direction=-1)
        elif (
            not driver._handle_buffer_key(key)
            and isinstance(key, str)
            and key.isprintable()
        ):
            driver._insert_input(key)
        return None

    def _browse_key(self, key: str | int) -> None:
        if key == "/" and self.catalog.view != "Jobs":
            self.search_text = self.catalog.page.text
        elif key in ("\n", "\r", curses.KEY_ENTER) and self.focus == "list":
            job = self.catalog.inspect()
            self.scroll["details"] = 0
            self.focus = "details"
            if job:
                self.driver.set_job_output_job(job)
                self.poll(force=True)
        elif self.focus == "list":
            self._list_key(key)
        else:
            self._scroll_key(key)

    def _list_key(self, key: str | int) -> None:
        moves = {
            curses.KEY_UP: -1,
            curses.KEY_DOWN: 1,
            curses.KEY_HOME: -self.catalog.size,
            curses.KEY_END: self.catalog.size,
        }
        if key in moves:
            self.catalog.move(moves[key])
        elif key in (curses.KEY_PPAGE, curses.KEY_NPAGE):
            self.catalog.turn_page(-1 if key == curses.KEY_PPAGE else 1)

    def _scroll_key(self, key: str | int) -> None:
        lines = (
            self.catalog.page.details
            if self.focus == "details"
            else self.activity_lines()
        )
        if self.focus == "activity":
            self.follow_log = key == curses.KEY_END
        steps: dict[str | int, int] = {
            curses.KEY_UP: -1,
            curses.KEY_DOWN: 1,
            curses.KEY_PPAGE: -10,
            curses.KEY_NPAGE: 10,
            curses.KEY_HOME: -len(lines),
            curses.KEY_END: len(lines),
        }
        self.scroll[self.focus] = max(
            0, min(len(lines), self.scroll[self.focus] + steps.get(key, 0))
        )

    def _search_key(self, key: str | int) -> None:
        if key == "\x1b":
            self.search_text = None
        elif key in ("\n", "\r", curses.KEY_ENTER):
            self.catalog.search(self.search_text or "")
            self.search_text, self.focus = None, "list"
        elif key in (curses.KEY_BACKSPACE, "\b", "\x7f"):
            self.search_text = (self.search_text or "")[:-1]
        elif isinstance(key, str) and key.isprintable():
            self.search_text = (self.search_text or "") + key

"""
Handle curses session setup, shell-style editing, pane navigation, and text history.

History persistence is best-effort. Interactive state and drawing are supplied by
the composed driver; prompt_toolkit owns the editable document and cursor operations.
"""

from __future__ import annotations

import curses
from collections.abc import Callable

from prompt_toolkit.buffer import Buffer
from prompt_toolkit.document import Document

from .contracts import WindowedState
from .models import CursesWindow


class InputMixin(WindowedState):
    """Adapt prompt_toolkit editing to the existing synchronous curses input loop."""

    @property
    def _current_input(self) -> str:
        """
        Expose the editable console text; assignment moves the cursor to its end.

        :return: Text held by the shared editor.
        """
        return self._editor.text

    @_current_input.setter
    def _current_input(self, text: str) -> None:
        if not hasattr(self, "_editor"):
            self._editor = Buffer()
        self._editor.document = Document(str(text), cursor_position=len(str(text)))

    @property
    def _input_cursor(self) -> int:
        """
        Expose the cursor offset in the console text; assignment clamps it to the text.

        :return: Zero-based character offset held by the shared editor.
        """
        return self._editor.cursor_position

    @_input_cursor.setter
    def _input_cursor(self, position: int) -> None:
        self._editor.cursor_position = max(0, min(len(self._current_input), position))

    def _insert_input(self, text: str) -> None:
        self._editor.insert_text(text)
        self._reset_completion()

    def _active_scroll_target(self) -> str:
        """
        Resolve effective scroll focus, falling back to console when the job panel is disabled.

        Example:
            >>> target = driver._active_scroll_target()  # doctest: +SKIP


        :return: ``job`` only for job focus with a selected job; otherwise ``console``.
        """
        if self._scroll_focus == "job" and self._job_output_job_id:
            return "job"
        return "console"

    def _cycle_scroll_focus(self) -> bool:
        """
        Toggle console/job focus when a job is selected, redrawing on a changed target.

        Without a job panel, return without rewriting the stored focus.

        Example:
            >>> changed = driver._cycle_scroll_focus()  # doctest: +SKIP


        :return: Whether the stored focus changed to another available target.
        """
        targets = ["console"]
        if self._job_output_job_id:
            targets.append("job")
        if len(targets) < 2:
            return False
        current = self._active_scroll_target()
        next_index = (targets.index(current) + 1) % len(targets)
        next_target = targets[next_index]
        changed = next_target != self._scroll_focus
        self._scroll_focus = next_target
        if changed:
            self._render(force_status=False)
        return changed

    @staticmethod
    def _focus_toggle_key() -> object:
        """
        Resolve F6 from a callable curses key factory, falling back to its named constant.

        Factory errors use the same fallback as an unavailable factory.

        Example:
            >>> key = InputMixin._focus_toggle_key()


        :return: Result of ``KEY_F(6)``, or ``KEY_F6``/``None`` when that path is unavailable.
        """
        key_fn = getattr(curses, "KEY_F", None)
        if callable(key_fn):
            try:
                return key_fn(6)
            except Exception:
                return getattr(curses, "KEY_F6", None)
        return getattr(curses, "KEY_F6", None)

    def read_line(self, prompt: str, *, default: str | None = None) -> str:
        """
        Read an editable line while refreshing panes and routing history/completion/scroll keys.

        Start from the supplied default, resetting history selection and completion.
        Enter accepts the buffer. Ctrl-D returns empty for an empty buffer or
        deletes at the cursor otherwise. Ctrl-C raises without clearing input.
        Printable strings insert at the cursor; unhandled keys are ignored.

        Example:
            >>> value = driver.read_line("Search: ")  # doctest: +SKIP


        :param prompt: Prompt string displayed before the editable buffer.
        :param default: Optional initial editable text, not a fallback applied after acceptance.
        :return: Accepted text without a newline; empty input and empty-buffer Ctrl-D both return ``""``.
        :raises KeyboardInterrupt: If Ctrl-C is received.
        """
        self._current_prompt = str(prompt)
        self._current_input = "" if default is None else str(default)
        self._history_cursor = None
        self._reset_completion()

        while True:
            self._render(force_status=False)
            ch = self._read_key_with_refresh()
            if ch is None:
                continue
            if ch == "\x1b" and self._completion_matches:
                self._reset_completion()
                continue
            if ch in ("\n", "\r", curses.KEY_ENTER):
                if self._completion_matches:
                    self._reset_completion()
                    continue
                return self._accept_current_input()
            if self._handle_buffer_key(ch) or self._handle_navigation_key(ch):
                continue
            if ch == "\x04":  # Ctrl-D
                # The buffer handler takes Ctrl-D whenever there is text to delete.
                return self._end_input()

            if ch == "\x03":  # Ctrl-C
                raise KeyboardInterrupt

            if isinstance(ch, str) and ch.isprintable():
                self._insert_input(ch)

    def _end_input(self) -> str:
        """Clear the empty prompt, redraw, and report end of input."""
        self._current_prompt = ""
        self._history_cursor = None
        self._reset_completion()
        self._render(force_status=True)
        return ""

    def _accept_current_input(self) -> str:
        """
        Save nonblank input to history, reset console/input state, and force a status redraw.

        Saved and returned text retains whitespace and duplicates. Blank input is not saved.

        Example:
            >>> accepted = driver._accept_current_input()  # doctest: +SKIP


        :return: Original buffer text, after successful state reset and redraw.
        """
        value = self._current_input
        if value.strip():
            self._history.append(value)
        self._console_scroll_offset = 0
        self._current_prompt = ""
        self._current_input = ""
        self._history_cursor = None
        self._reset_completion()
        self._render(force_status=True)
        return value

    def _handle_navigation_key(self, ch: str | int) -> bool:
        """
        Route Tab/back-Tab, F6, and scroll keys to completion or pane navigation.

        Recognized completion/focus keys count as handled even when their operation makes no change.

        Example:
            >>> handled = driver._handle_navigation_key(curses.KEY_NPAGE)  # doctest: +SKIP


        :param ch: Character or curses key code read from the active window.
        :return: Whether the key belongs to a supported navigation operation.
        """
        if ch == "\t":
            self._complete_current_input(direction=1)
            return True

        if ch == getattr(curses, "KEY_BTAB", None):
            self._complete_current_input(direction=-1)
            return True

        if ch == self._focus_toggle_key():
            self._cycle_scroll_focus()
            return True

        return self._handle_scroll_key(ch)

    def _handle_scroll_key(self, ch: str | int) -> bool:
        """
        Route page-up/down and home/end to the effectively focused console or job pane.

        Page moves use that pane's visible row count; home/end select its oldest/newest view.

        Example:
            >>> handled = driver._handle_scroll_key(curses.KEY_HOME)  # doctest: +SKIP


        :param ch: Curses key code or character to check for scroll actions.
        :return: Whether a scroll key was recognized, even if the viewport could not move.
        """
        if ch == curses.KEY_PPAGE:
            if self._active_scroll_target() == "job":
                self._scroll_job_output_relative(self._job_output_visible_rows())
            else:
                self._scroll_console_relative(self._console_visible_log_rows())
            return True

        if ch == curses.KEY_NPAGE:
            if self._active_scroll_target() == "job":
                self._scroll_job_output_relative(-self._job_output_visible_rows())
            else:
                self._scroll_console_relative(-self._console_visible_log_rows())
            return True

        if ch == curses.KEY_HOME:
            if self._active_scroll_target() == "job":
                self._scroll_job_output_to_top()
            else:
                self._scroll_console_to_top()
            return True

        if ch == curses.KEY_END:
            if self._active_scroll_target() == "job":
                self._scroll_job_output_to_bottom()
            else:
                self._scroll_console_to_bottom()
            return True

        return False

    def _handle_buffer_key(self, ch: str | int) -> bool:
        """
        Handle cursor movement, deletion, kill/yank, and history selection.

        Editing and cursor movement dismiss the completion menu.

        Example:
            >>> handled = driver._handle_buffer_key(curses.KEY_BACKSPACE)  # doctest: +SKIP


        :param ch: Character or curses code to check for backspace and history keys.
        :return: Whether the key was recognized, irrespective of buffer/history changes.
        """
        if ch in (curses.KEY_BACKSPACE, "\b", "\x7f"):
            self._editor.delete_before_cursor()
            self._reset_completion()
            return True

        if ch in (curses.KEY_LEFT, "\x02"):
            self._editor.cursor_left()
        elif ch in (curses.KEY_RIGHT, "\x06"):
            self._editor.cursor_right()
        elif ch in (curses.KEY_HOME, "\x01"):
            self._input_cursor = 0
        elif ch in (curses.KEY_END, "\x05"):
            self._input_cursor = len(self._current_input)
        elif ch == curses.KEY_DC or (ch == "\x04" and self._current_input):
            self._editor.delete()
        elif not self._handle_kill_key(ch):
            return self._handle_history_key(ch)
        self._reset_completion()
        return True

    def _handle_kill_key(self, ch: str | int) -> bool:
        """Cut a word or either side of the cursor, or paste the last cut."""
        if ch == "\x17":
            count = -(self._editor.document.find_start_of_previous_word(WORD=True) or 0)
            self._killed_input = self._editor.delete_before_cursor(count)
        elif ch == "\x15":
            self._killed_input = self._editor.delete_before_cursor(self._input_cursor)
        elif ch == "\x0b":
            self._killed_input = self._editor.delete(
                len(self._current_input) - self._input_cursor
            )
        elif ch == "\x19":
            self._editor.insert_text(getattr(self, "_killed_input", ""))
        else:
            return False
        return True

    def _handle_history_key(self, ch: str | int) -> bool:
        if ch in (curses.KEY_UP, curses.KEY_DOWN) and self._completion_matches:
            self._complete_current_input(direction=-1 if ch == curses.KEY_UP else 1)
            return True

        if ch in (curses.KEY_UP, "\x10"):
            self._previous_history_entry()
            return True

        if ch in (curses.KEY_DOWN, "\x0e"):
            self._next_history_entry()
            return True

        return False

    def _previous_history_entry(self) -> None:
        """
        Recall the newest history entry or move toward the oldest, resetting completion.

        Empty history is a no-op; reaching the oldest entry keeps it selected.

        Example:
            >>> driver._previous_history_entry()  # doctest: +SKIP


        :return: ``None``; history position and input are updated without a direct redraw.
        """
        if not self._history:
            return
        if self._history_cursor is None:
            self._history_draft = self._editor.document
            self._history_cursor = len(self._history) - 1
        elif self._history_cursor > 0:
            self._history_cursor -= 1
        self._current_input = self._history[self._history_cursor]
        self._reset_completion()
        return

    def _next_history_entry(self) -> None:
        """
        Recall a newer history entry, or restore the saved draft and cursor.

        No selected history entry is a no-op.

        Example:
            >>> driver._next_history_entry()  # doctest: +SKIP


        :return: ``None``; an active history transition also clears completion state.
        """
        if self._history_cursor is None:
            return
        if self._history_cursor >= len(self._history) - 1:
            self._history_cursor = None
            self._editor.document = getattr(self, "_history_draft", Document())
        else:
            self._history_cursor += 1
            self._current_input = self._history[self._history_cursor]
        self._reset_completion()
        return

    def load_history(self) -> None:
        """
        Replace history from an existing UTF-8 file, discarding blank lines and replacing decode errors.

        No configured path or an absent file leaves current history intact. Any
        existence/read exception clears it. Whitespace on retained lines is preserved.

        Example:
            >>> driver.load_history()  # doctest: +SKIP


        :return: ``None``; file failures are swallowed after clearing the history list.
        """
        path = self.history_file
        if path is None:
            return
        try:
            if path.exists():
                text = path.read_text(encoding="utf-8", errors="replace")
                self._history = [
                    line.rstrip("\n") for line in text.splitlines() if line.strip()
                ]
        except Exception:
            self._history = []

    def save_history(self) -> None:
        """
        Overwrite the configured UTF-8 history file with at most the latest 1,000 entries.

        Create missing parents and terminate a nonempty payload with a newline.
        No path is a no-op. Errors are swallowed; writes are not atomic and the
        in-memory history is neither truncated nor cleared.

        Example:
            >>> driver.save_history()  # doctest: +SKIP


        :return: ``None`` regardless of whether persistence succeeds.
        """
        path = self.history_file
        if path is None:
            return
        try:
            path.parent.mkdir(parents=True, exist_ok=True)
            lines = self._history[-1000:]
            payload = "\n".join(lines)
            if payload and not payload.endswith("\n"):
                payload += "\n"
            path.write_text(payload, encoding="utf-8")
        except Exception:
            return

    def run_with_curses(self, runner: Callable[[], int]) -> int:
        """
        Invoke the configured session through ``curses.wrapper`` and convert its result to an integer.

        Example:
            >>> status = driver.run_with_curses(run_browser)  # doctest: +SKIP


        :param runner: No-argument session callable passed to the driver's wrapped setup method.
        :return: Integer session result; setup, execution, and conversion exceptions propagate.
        """
        return int(curses.wrapper(self._wrapped_main, runner))

    def _wrapped_main(self, stdscr: CursesWindow, runner: Callable[[], int]) -> int:
        """
        Bind/configure the screen, load history, render, then run the session with history saving.

        Enable the cursor/keypad and a 200 ms read timeout. History saving is in
        the runner's ``finally`` block; earlier setup/load/initial-render failures
        occur before that block and do not trigger saving here.

        Example:
            >>> status = driver._wrapped_main(screen, run_browser)  # doctest: +SKIP


        :param stdscr: Main curses window supplied by the outer wrapper.
        :param runner: No-argument callable to invoke after successful UI initialization.
        :return: Runner result converted to an integer; errors propagate after applicable cleanup.
        """
        self._stdscr = stdscr
        curses.curs_set(1)
        stdscr.keypad(True)
        stdscr.timeout(200)
        self._rebuild_windows()
        self.load_history()
        self._render(force_status=True)
        escape_delay = curses.get_escdelay()
        curses.set_escdelay(min(escape_delay, 100))
        try:
            from .output_capture import OutputCapture

            with OutputCapture(self):
                return int(runner())
        finally:
            curses.set_escdelay(escape_delay)
            self.save_history()

    def _read_key_with_refresh(self) -> str | int | None:
        """
        Read one wide-character/key event, refreshing after a curses read error or timeout.

        No bound screen returns immediately without rendering. Errors from the
        refresh itself or non-curses read exceptions propagate.

        Example:
            >>> key = driver._read_key_with_refresh()  # doctest: +SKIP


        :return: Character/key code, or ``None`` for no screen or a caught curses read error.
        """
        if self._stdscr is None:
            return None
        try:
            key = self._stdscr.get_wch()
            return key
        except curses.error:
            self._render(force_status=False)
            return None

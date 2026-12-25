"""Import path completion is shared by readline and the windowed console."""

import io
import shlex
from types import SimpleNamespace
from unittest.mock import create_autospec

import pytest

from LiuXin_alpha.core import CoreClientAPI
from LiuXin_alpha.surfaces.terminal.browser import TextDatabaseBrowser
from LiuXin_alpha.surfaces.terminal.windowed_ui import WindowedUiConfig, _CursesUiDriver


@pytest.fixture
def browser():
    return TextDatabaseBrowser(
        create_autospec(CoreClientAPI, instance=True),
        input=io.StringIO(),
        output=io.StringIO(),
    )


@pytest.mark.parametrize(
    "command",
    ["import", "import folder", "ingest folder", "import-folder", "import disk"],
)
def test_directory_paths(browser, tmp_path, command):
    (tmp_path / "Downloads").mkdir()
    (tmp_path / "Document.epub").touch()
    line = f"{command} {tmp_path}/Do"
    completion = browser.command_completion_candidates(line)
    assert completion.candidates == (f"{tmp_path}/Downloads/",)
    assert line[: completion.token_start] == command + " "


@pytest.mark.parametrize("prefix", ['"My B', "'My B", r"My\ B"])
def test_spaces_and_unfinished_quotes(browser, tmp_path, monkeypatch, prefix):
    monkeypatch.chdir(tmp_path)
    (tmp_path / "My Books").mkdir()
    result = browser.command_completion_candidates("import " + prefix)
    assert result.candidates == (r"My\ Books/",)
    assert shlex.split("import " + result.candidates[0]) == ["import", "My Books/"]


def test_hidden_home_case_and_missing_paths(browser, tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("HOME", str(tmp_path))
    (tmp_path / ".hidden").mkdir()
    (tmp_path / "Books").mkdir()
    assert browser.command_completion_candidates("import ~/B").candidates == (
        "~/Books/",
    )
    assert browser.command_completion_candidates("import ./b").candidates == ()
    assert browser.command_completion_candidates("import ./.").candidates == (
        "./.hidden/",
    )
    assert browser.command_completion_candidates("import ./missing/").candidates == ()
    assert ".hidden/" not in browser.command_completion_candidates("import ").candidates
    assert "folder" in browser.command_completion_candidates("import fo").candidates
    assert browser.command_completion_candidates("import metadata ./B").candidates == ()


def test_shorthand_dispatch_preserves_explicit_commands(browser, monkeypatch):
    calls = []
    monkeypatch.setattr(
        browser,
        "_execute_group_command",
        lambda group, args: calls.append((group, args)) or True,
    )
    browser.execute_line('import "My Books"')
    browser.execute_line("import disk ./Books")
    browser.execute_line("import folder ./Books")
    assert calls == [
        ("ingest", ["folder", "My Books"]),
        ("ingest", ["disk", "./Books"]),
        ("ingest", ["folder", "./Books"]),
    ]


def test_windowed_tab_descends_into_directory(browser, tmp_path, monkeypatch):
    (tmp_path / "My Books" / "Fiction").mkdir(parents=True)
    driver = _CursesUiDriver(object(), config=WindowedUiConfig(), history_file=None)
    driver.browser = browser
    monkeypatch.setattr(driver, "_render", lambda **kwargs: None)
    driver._current_input = f"import {tmp_path}/My"
    assert driver._complete_current_input()
    assert driver._current_input.endswith(r"My\ Books/")
    assert driver._complete_current_input()
    assert shlex.split(driver._current_input) == [
        "import",
        f"{tmp_path}/My Books/Fiction/",
    ]


def test_readline_replaces_whole_line_with_escaped_path(browser, tmp_path, monkeypatch):
    from LiuXin_alpha.surfaces.terminal.browser_components import session

    (tmp_path / "My Books").mkdir()
    line = f'import "{tmp_path}/My B'
    monkeypatch.setattr(
        session,
        "_readline",
        SimpleNamespace(
            get_line_buffer=lambda: line,
            get_endidx=lambda: len(line),
        ),
    )
    candidate = browser._readline_completer(line, 0)
    assert shlex.split(candidate) == ["import", f"{tmp_path}/My Books/"]
    assert browser._readline_completer(line, 1) is None


def test_cursor_keeps_suffix(browser, tmp_path):
    (tmp_path / "Books").mkdir()
    prefix = f"import {tmp_path}/B"
    result = browser.command_completion_candidates(
        prefix + " ignored", cursor=len(prefix)
    )
    assert result.token_end == len(prefix)
    assert result.candidates == (f"{tmp_path}/Books/",)


@pytest.mark.parametrize(
    "backend,binding",
    [("editline", "bind ^I rl_complete"), ("readline", "tab: complete")],
)
def test_readline_backend_binding(browser, monkeypatch, backend, binding):
    from LiuXin_alpha.surfaces.terminal.browser_components import session

    calls = []
    monkeypatch.setattr(
        session,
        "_readline",
        SimpleNamespace(
            backend=backend,
            parse_and_bind=calls.append,
            set_completer_delims=lambda value: calls.append(value),
            set_completer=lambda callback: None,
        ),
    )
    browser._configure_readline_completion()
    assert calls == [binding, ""]


def test_windowed_ambiguous_paths_cycle(browser, tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    (tmp_path / "BooksA").mkdir()
    (tmp_path / "BooksB").mkdir()
    driver = _CursesUiDriver(object(), config=WindowedUiConfig(), history_file=None)
    driver.browser = browser
    monkeypatch.setattr(driver, "_render", lambda **kwargs: None)
    driver._current_input = "import ./B"
    driver._complete_current_input()
    assert driver._current_input == "import ./Books"
    driver._complete_current_input()
    assert driver._current_input == "import ./BooksA/"
    driver._complete_current_input(direction=-1)
    assert driver._current_input == "import ./BooksB/"

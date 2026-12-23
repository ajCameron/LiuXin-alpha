# CLI help and text-browser entry — 2026-12-22

## Double-Escape exit — 2026-12-23

Host version is **0.8.0**. Workspace Escape returns focus to the list and shows
"Esc again to quit" for one second; a second Escape in that interval returns
the normal `quit` command, preserving normal shutdown. Any other input cancels
the armed exit (terminal resize is not input). Help/search dismissal does not
arm exit; nested command prompts retain existing modal input handling. Starting
a new command read resets the deadline. F10 remains available.
The hint expires independently of health polling, including on tiny screens.
Curses Escape decoding is capped at 100 ms during the session so its default
one-second sequence timeout does not defeat double taps; the previous delay is
restored on normal or exceptional exit. Tests cover timing, pane focus,
dismissals, modal prompts, hint expiry, and decoder-delay restoration.

Validation: 139 workspace/component/dependency tests and 39 CLI operator tests
pass (178 total), plus targeted Ruff lint/format/complexity, basedpyright and
mypy. Source and extracted-package PTY runs verify double-Escape clean exit,
help dismissal, timeout recovery, navigation, resizing and disk/metadata ingest.
Built `dist/deb/liuxin-alpha_0.8.0_amd64.deb`; SHA-256:
`f7619235d5a224760b4a1981c43ece85b7faf8b121f59bed0d0613716f9e4fef`.
Build log: `/tmp/liuxin-0.8.0-build.log`; packaged PTY artifacts:
`/tmp/liuxin-0.8.0-windowed-km49c29q`. Not installed or committed.

## Windowed diagnostics and failed jobs — 2026-12-23

Host version is now **0.7.0**. Disk ingest was reading a nonexistent execution
`error` field instead of Core's `traceback`; shared `terminal/job_failure.py`
now reports traceback/error fallback, job ID, timeout/abort state, log path and
inspection command for foreground disk ingest and the metadata/sync job waiter.
Windowed `output_capture.py` contains Python streams, existing terminal logging
handlers, and native/subprocess stderr (fd 2 only; curses retains stdout).
Output is bounded and drained by the UI thread, not rendered from worker threads.
Streams, handlers and fd 2 are restored on exit, including exceptional exit.
Console wraps diagnostics by terminal cells; command completion and F8 request
a physical repaint. Native stdout is not redirected because curses uses it.
Regression tests: `tests/surfaces/test_windowed_output_capture.py`.

Validation: 128 windowed/component/dependency regressions plus 39 CLI operator
tests pass (167 total). Targeted Ruff lint/format/complexity, basedpyright and
mypy pass. Source and extracted-package PTY checks cover invalid-path details,
real EPUB registration and metadata ingestion, navigation, blank Enter, resize,
and clean F10 exit. The source run exercised the same `magick.draw`/fallback
diagnostics reported by the user without corrupting the workspace.
Built `dist/deb/liuxin-alpha_0.7.0_amd64.deb`; SHA-256:
`794ef4a121246a93af7ea9f1d5c281746c37d826e4e0bc46952a51331e927fef`.
Build log: `/tmp/liuxin-0.7.0-build.log`; packaged PTY artifacts:
`/tmp/liuxin-0.7.0-windowed-oweaqdtd`. Not installed or committed.

## Windowed catalog workspace — 2026-12-23

The host is now **0.6.0**. `connect 1 windowed` retains the existing terminal
entrypoint and command lifecycle, adding cached Books/Authors/Stores/Jobs views.
New `windowed_components/catalog.py`, `workspace.py`, and `workspace_display.py`
own read-only queries, keyboard/polling, and cell-safe bordered rendering.
F2–F5 select views; F6 cycles panes; F7 focuses commands; F8 refreshes; F10 quits.
Enter inspects (Jobs also attaches output); `/` searches; F1 explains controls.
Wide screens use four panes; narrow screens switch panes; tiny screens preserve
the session behind a resize notice. Existing command prompts remain modal.
Blank command Enter is distinct from EOF. Logs use bounded `jobs.log.read`
increments on the synchronous input loop, never a new SQLite worker thread.
Store configuration/credential fields are redacted in inspection.

`browse.category.items` now accepts optional casefolded `text` label matching
before count/paging. No migration or alternative mutation engine was added.
The legacy pane methods remain for compatibility; the interactive runner binds
the new workspace after constructing its browser.

For subprocess-based source tests, use a Python 3.14 virtualenv with a `.pth`
pointing to `/opt/liuxin/site-packages` and the repo's pytest dependencies.
Merely putting the SDK on PYTHONPATH fails cold-import tests that replace that
variable. A temporary environment is at `/tmp/liuxin-workspace-test-env`.

Validation: 121 workspace/Core-filter/component/dependency tests, 39 CLI
operator tests, and five native-driver terminal-entry tests pass (165 total).
Targeted basedpyright/mypy, Ruff lint/complexity and formatting checks pass.
Broader browser testing encounters the existing optional APSW environment issue:
`AttributeError: module 'apsw' has no attribute 'Connection'`.
The real source PTY test passes connect/windowed, book inspection, all views,
search, blank Enter, command help, narrow/tiny resize recovery, and normal quit.
Resize explicitly reconciles kernel dimensions with curses; relying solely on
SIGWINCH did not update the screen in this environment.

Final artifact: `dist/deb/liuxin-alpha_0.6.0_amd64.deb`, SHA-256
`0ddac1163b7eebe385b95ed1d2faa864883ebf0b068da20fd3bb3d1a2880c6cd`.
The extracted package's own runtime passes the same real PTY sequence, including
`connect 1 windowed`, inspection, all views, search, blank Enter, command help,
resize recovery and F10 exit. Smoke artifacts are under
`/tmp/liuxin-0.6.0-windowed-s8a3_98s`; build log is
`/tmp/liuxin-0.6.0-build.log`. This package is neither installed nor committed.

## Earlier CLI work

Bare `liuxin` now presents getting-started commands and exits successfully.
`liuxin terminal` delegates to the existing interactive text browser, preserves
the root `--system-root`/`--profile` selectors, and forwards terminal options
including `--help` and `--ui-mode`. The CLI operations guide and regression
coverage were updated.

The host package version is aligned at **0.1.0** in `pyproject.toml`,
`src/LiuXin_alpha/constants/__init__.py`, and `src/LiuXin_alpha/_version.py`.
The available source-test interpreter is Python 3.12, while the sibling SDK
requires 3.14; focused pytest collection therefore fails before test execution.
Syntax compilation and `git diff --check` pass.

For the Ubuntu 24.04 amd64 package, use `/opt/liuxin/runtime` as the CPython
3.14 build prefix and the existing Rust wheel under
`../LiuXin-alpha-rust/dist/`. The currently installed package predates this CLI
entry and version bump and must be rebuilt/reinstalled before installed-usage
checks. Keep the dirty `LiuXin_alpha_data` submodule out of the change.

## Connect-and-open follow-up

The user requests a version bump and Debian rebuild after interface changes.
The current interface change bumps the host to **0.5.0** and adds
`liuxin connect NUMBER SURFACE`. Surface choices are `text`/`terminal`,
`windowed`, `web`, `web-write`, `api`, `opds`, and `calibre`. Named profiles
and system-root selectors also accept a surface. `liuxin connect text` uses
the interactive connection menu. Numbered selections and JSON listing indices
share the menu ordering; invalid profiles do not consume a number.

Surface launch receives the resolved manifest explicitly, preserving the
selected catalog despite environment overrides. HTTP launch reuses the
existing guarded serve command, which now forwards profile/root selectors.

Rebuild with `python3 scripts/build_deb.py --python-prefix /opt/liuxin/runtime`.
The old `/tmp/liuxin-sdk-fixes-20261218/...` runtime path no longer exists.
Builds need network access and write access for sibling checkout build files.
The installed Python 3.14 runtime can run source CLI tests using
`PYTHONPATH=src:/opt/liuxin/site-packages:.venv/lib/python3.12/site-packages`
and `PYTEST_DISABLE_PLUGIN_AUTOLOAD=1` to reuse the available pytest installation.

Validation: 77 CLI tests passed across operator hardening, operational families,
and extensions. After shortening combined-launch output, all 22 connection
tests and the three explicit-receipt profile cases passed. The final
`dist/deb/liuxin-alpha_0.5.0_amd64.deb` was rebuilt and extracted into temporary
storage; its bundled runtime initialized a catalog and successfully ran
`connect 1 text` through shell startup and `quit`. The package is not installed.

# Console folder completion — 2026-12-23

User requested `import /mn<Tab>` and continued directory navigation.

Implemented shared filesystem completion for `import PATH`, `import folder PATH`,
`ingest folder PATH`, `import-folder PATH`, and disk-import directory arguments.
Only directory names are enumerated; files are not opened and imports are not
started by completion. Supports absolute/relative/home paths, partial quoting,
escaped spaces, hidden directories when explicitly requested, case-sensitive
filesystem matching, and inaccessible/missing directories without exceptions.

`import PATH` dispatches to the existing guided folder wizard; explicit registered
subcommands retain priority. Use `./name` for directories named like subcommands.
Windowed completion keeps the directory slash without appending a space, allowing
descent; existing common-prefix expansion and Tab/Shift-Tab cycling remain.
Readline completion replaces the full line prefix to handle escaped/quoted spaces.
The bundled runtime uses libedit, so Tab now uses its backend-specific binding.
Wizard numbered prompts are deliberately unchanged.

Version bumped from 0.9.0 to 0.10.0; build requested with the standing interface
change rebuild instruction. Prior uncommitted folder-import work is preserved.
No commit, push, or installation requested this turn.

Validation:
- Initial focused completion/component/windowed suite: 89 passed.
- Text-browser completion regressions, excluding APSW: 4 passed.
- Expanded surface suite: 123 passed, one existing documentation-contract failure
  (`test_windowed_adapter_preserves_blank_eof_and_single_boolean_prompt` uses an
  unrestricted Mock that supplies `_workspace`; unchanged production adapter and
  test do not agree about blank input). Not modified as unrelated.
- Real libedit PTY: quoted space path, Tab, child-directory Tab passed.
- Source windowed PTY: `import .../Down<Tab><Enter>` successfully opened the wizard,
  copied an EPUB to a managed store, and ingested metadata; broader navigation,
  error reporting, resize, exit, and plain-console preview/reuse checks passed.
- Ruff targeted checks and git diff whitespace checks passed.

Build log: `/tmp/liuxin-0.10.0-build.log`.
Smoke helpers: `/tmp/liuxin-completion-pty.py` and
`/tmp/liuxin-windowed-package-smoke.py` (pass `--source` for source testing).

Final artifact: `dist/deb/liuxin-alpha_0.10.0_amd64.deb` (amd64), SHA-256
`80acc31b31e9858e5022a8966a8fd0d800346b90389518148daf46aff7217ca1`.
Extracted-package windowed/import smoke and actual libedit Tab PTY both passed.
The six changed completion/dispatch/wizard modules match source byte-for-byte.
Package smoke log: `/tmp/liuxin-0.10-package-pty.log`; extracted test tree:
`/tmp/liuxin-0.10.0-windowed-q330ndyf`. Package was not installed.

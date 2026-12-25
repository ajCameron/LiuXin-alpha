# Discoverable console completion and shell-like editing

User requested command completion, visible folder/command candidates, and reuse of
existing Linux-like line-editing libraries. Implemented for 0.11.0 without adding
OS shell execution. Previous uncommitted folder wizard and path completion work
remain intact; no commit, push or installation requested.

## Implementation

- Required dependency `prompt-toolkit>=3.0.52,<4` (tested with 3.0.53). Reuses
  Buffer/Document for windowed input editing; retains curses rendering/dispatch
  and the existing readline/libedit implementation for plain text.
- Shared completion still derives commands/aliases/groups from the registry,
  including plugins. Added documented long-option suggestions from command usage
  and direct-handler fallback for grouped commands. Disk aliases complete paths.
- Windowed Tab lists ambiguous commands/folders in a paged popup, expanding a
  common prefix where possible. Repeated Tab/Shift-Tab or Up/Down cycles candidates.
  Enter dismisses the list and keeps selection, not executes; the next Enter runs
  it. Esc dismisses without arming exit. Unique matches complete immediately.
- Cursor-aware insertion, Left/Right, Home/End, Ctrl-A/B/E/F, Delete, Ctrl-D,
  Ctrl-W, Ctrl-U/K and Ctrl-Y. History Up/Down or Ctrl-P/N restores a draft and its
  cursor when leaving history. Editing/moving dismisses the completion list.
- Completion replaces the whole active token (including quoted spaces), preserving
  later arguments. Empty-base cycling fixed. Display viewport follows the cursor
  using terminal-cell widths. Existing F-key workspace navigation remains.
- Help overlay, operational guide, and man page updated. Version 0.11.0.

## Validation

- Focused editing/completion/windowed/ownership/dependency/import suites: 170 passed.
- Plain-text completion regressions excluding APSW: 4 passed.
- Source PTY smoke passed: blank Tab command menu, command completion, cursor
  editing, subcommand menu dismissal, folder Tab import, managed copy/metadata,
  browsing, resize, blank Enter, and double-Escape exit.
- Targeted Ruff checks/formatting and git diff whitespace checks passed.

Build log: `/tmp/liuxin-0.11.0-build.log`.
Source smoke log: `/tmp/liuxin-0.11-source-pty.log`.
Helpers: `/tmp/liuxin-windowed-package-smoke.py` and `/tmp/liuxin-completion-pty.py`.

## Final artifact

`dist/deb/liuxin-alpha_0.11.0_amd64.deb`, SHA-256
`2b335a94c2b41702866437b2a2c98012ad0b4921bd4d0ea13c4efc659cebe159`.
Bundled prompt-toolkit 3.0.53 and wcwidth 0.9.6. No installation performed.

Extracted-package smoke passed including the new command menu/editing operations
and existing folder import/copy/metadata workflow. Packaged libedit PTY passed
path descent, quoted spaces, command/subcommand completion, and candidate listing.
Eight changed editor/completion modules match source byte-for-byte.
Two additional modal menu-dismissal regressions pass (editing test file: 13 passed).
Package smoke log: `/tmp/liuxin-0.11-package-pty.log`; extraction:
`/tmp/liuxin-0.11.0-windowed-vv1pjet3`.

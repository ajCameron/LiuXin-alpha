# Windowed command output — 2026-12-23

## Request and diagnosis

Improve wrapped console output, starting with `list agents`, and inspect other commands.
The windowed adapter formatted tables for the entire terminal, then the half-width
console wrapped those table lines, splitting borders and cells.

## Implementation

- Format against actual console content geometry, excluding borders.
- Retain string-compatible table snapshots so previous output reflows on resize.
- Use compact identity columns for known record listings; show `row TABLE:<id>`
  as the route to full record fields. Plain-text listings retain their existing columns.
- F9 toggles a full-width console view without losing input or output. PgUp/PgDn
  scroll by rendered viewport rows, including structured tables.
- Preserve bounded scrollback, including oversized table snapshots.
- Use terminal cell widths for Unicode table sizing and escape control characters.
- Wrap ordinary help/prose at word boundaries.
- Document behavior in the operational CLI guide and man page.
- Bump all canonical version declarations to 0.12.0, per standing interface-change policy.

## Validation

- Actual command output audited at terminal widths 80, 120 and 180: `list agents`,
  `list works`, `list files`, `list stores`, `row agents:0`, `jobs list`, and `help`.
- New regression tests cover compact listings, resizing/F9, immutable snapshots,
  Unicode/control characters, detail sections, scrolling, bounded history and prose.
- Source PTY smoke passed, including list output, F9, row details and resize, plus
  existing completion, import wizard, managed copy/metadata and exit flows.
- Focused windowed/component/import regressions: 152 passed (one existing iso639
  deprecation warning). Targeted Ruff and `git diff --check` passed.
- Broader text-browser suite: 176 passed, 172 deselected (`-k 'not apsw'`);
  APSW variants excluded because of the existing environment incompatibility.
- Debian package built: `dist/deb/liuxin-alpha_0.12.0_amd64.deb`.
  SHA-256: `8b6652a91fcb23d85d4db7097d2b050b362df2fa999d7b498993864111f211b2`.
- Extracted-package PTY smoke passed with the bundled runtime and dependencies;
  output modules match source byte-for-byte. Scratch root:
  `/tmp/liuxin-0.12.0-windowed-f0exyalm`.

## Workspace preservation

Prior uncommitted import/completion/shell-editing changes were retained. The unrelated
filesystem store change, data submodule dirtiness and `Claude outputs/` were not edited.
No commit, push or system installation requested for this task.

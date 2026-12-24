# List search and ranges — 2026-12-23

User approved `list agents 'Clarke'`, `list agents 10:100`, and combining both.

## Changes

- `list` is now a separate built-in command; `top` and `head` retain their behavior.
- Reuse CoreSurfaceModel.query_rows for case-insensitive name/title filtering,
  ascending-ID ordering, offsets, limits and total-match/completeness metadata.
  No new SQL construction or terminal-side full-table scan.
- Inclusive 1-based ranges apply to filtered result positions, not IDs.
- Existing numeric limit/zero-based-offset syntax remains accepted. `--search`
  disambiguates numeric or colon-containing text. Multiword queries use existing
  Core semantics: each word must match one of the selected identity fields.
- Search fields reuse the row identity mapping, excluding type/kind/store URI.
  Unknown tables still list; unsupported identity searches suggest `search`.
- Maximum 1000 displayed rows per request, matching Core's existing page budget.
  Existing backend scan/capability limits still apply and propagate as errors.
- Table/option completion and `help list` examples; guide and man page updated.
- Canonical version declarations bumped to 0.13.0 for the interface change.

## Validation

Parser, query payload, field selection, empty/incomplete results, help/completion,
real SQLite filtering and range tests added. Existing windowed output regression
adapted to the structured query boundary.

- List/output tests: 44 passed; windowed/component/shell regressions: 144 passed;
  selected legacy top/completion tests: 7 passed (APSW variants excluded).
- Targeted Ruff checks and diff whitespace checks pass. Existing UP032 warnings
  in unchanged TopCommand formatting were left alone.
- Full source UI smoke reached the new filtered listing successfully but timed
  out on the unrelated double-Escape exit check under concurrent test/build load.
  A prior attempt also timed out on the completion-menu check. The smoke helper
  now waits for expected output instead of relying only on short fixed delays.
- Focused extracted-package PTY smoke passed: plain and windowed filtered lists,
  inclusive ranges, totals, empty results, help, F9 and command-based quit.
  Scratch root: `/tmp/liuxin-0.13-list-smoke-lnmv469q`.
- The same focused PTY smoke also passed against the source tree.
- Built `dist/deb/liuxin-alpha_0.13.0_amd64.deb`; metadata reports 0.13.0/amd64.
  SHA-256: `17c38e3dda029f396a9a01675a6e1d6f63d523ce82fe9cc56d158b21b35aed69`.
  Changed command/helper modules match the extracted package byte-for-byte.

Prior uncommitted import/completion/windowed-output work and unrelated filesystem
changes were preserved. No system installation, commit or push requested.

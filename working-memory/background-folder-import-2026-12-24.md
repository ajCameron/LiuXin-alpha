# Background folder import — 2026-12-24

Active goal: build background folder import after the wizard, keeping the library
usable, and check concurrency/cancellation/shutdown. Work is in sibling
`/mnt/c/dev/LiuXin-alpha`; the Rust provider goal remains separate.

Implemented in host source, version 0.15.0:
- Windowed wizard submits then returns to the workspace. Plain text still waits.
- `FolderActivity` is polled by the UI loop; managed workers own their database
  connections for scan/copy/read. Core applies one planned book per poll.
- Activity panel includes phase, counts, job logs, reports and per-book outcomes;
  its title keeps phase and books-added count visible while logs scroll.
- `import folder status` and `import folder cancel`; one active import per UI
  session; prompts pause coordinator advancement.
- Accepted command receipts are resolved without repeating submission. Transient
  observation errors stay pending. Apply errors stop without replaying writes.
- Cancellation waits for authoritative job completion. Closing stops scheduling,
  requests cancellation, and retains/reports receipts when cancellation cannot
  be confirmed. A pending accepted worker may finish; no later phase is scheduled.
- Core `ingest.folder.refresh` reconciles worker writes and loads new stores.
- `ingest.metadata.apply` accepts book_offset/book_count/expected_plan_digest;
  returns next_book_offset/plan_complete/plan_digest. Original full-plan behavior
  remains the default. Per-slice reports are separate in the coordinator.
- UI refresh preserves selection; completed work and original source files stay.

Evidence so far:
- Initial wizard/coordinator/windowed regressions: 65 passed.
- Metadata-apply and workspace/coordinator regression suite: 54 passed.
- Source real PTY wizard passed, including `list agents` while importing,
  imported book appearing, and clean quit. Artifact directory:
  `/tmp/liuxin-background-windowed-p16elyy7`.
- Real cached-catalogue import/copy/read test passed, then strengthened to edit a
  title during import. The edit survived remaining applies.
- Real cancellation tests and actual Core shutdown reached cancelled terminal
  state without scheduling metadata. Their initial integrity-check assertion used
  raw SQLite without required text-index functions; test fixed with
  register_search_functions. Rerun is currently in progress below.
- Ruff and diff whitespace checks passed before latest progress additions;
  repeat final check after all edits.

All verification and packaging work is complete. Historical exec handles
83916 (focused tests), 51906 (build), 54247 (package/source checks), and 41834
(packaged PTY) are terminal; do not poll or restart them.

Helpers prepared in /tmp: background-core-edit.py (ALREADY APPLIED; do not rerun),
background-fix.py, background-more-tests.py, background-polish.py,
background-integration-strengthen.py, background-integrity-fix.py,
background-progress.py, background-extra-unit.py, background-release.py (all
already applied; several append tests so do not rerun).

No commits, pushes, or installation. Preserve unrelated dirty host/Rust changes.

## Final source checks

Final focused suite completed: **62 passed** (178.09 s), covering real cached
imports with simultaneous reads and title edits, cancellation and actual Core
shutdown during a copy, integrity checks with the registered SQLite functions,
folder import policies, wizard handoff, pending receipts, replay prevention,
preview counts, metadata cursor advancement, modal prompts, and selection refresh.
Ruff and `git diff --check` both pass on the final source.
Build and test sessions are complete.


## Completed artifact and audit

- Built `dist/deb/liuxin-alpha_0.15.0_amd64.deb`, amd64, version 0.15.0.
- SHA-256: `70f3bd46fb0ff98080510bccb2f4fa1f87eba1ae3712424610cefa671931deca`.
- Build log: `/tmp/liuxin-0.15.0-build.log`.
- Twenty checked package source files match final host source byte-for-byte.
  Bundled-runtime list and styled detail smoke tests pass; package report:
  `/tmp/liuxin-0.15.0-package-report.json`.
- Packaged real-PTY wizard passes: confirms background handoff, accepts
  `list agents`, finishes metadata import, shows the imported work, and quits.
  Transcript: `/tmp/liuxin-background-windowed-ri6122a1/transcript.bin`.
  Independently checked byte ordering: handoff at 9882, agent result at 14084,
  import completion at 19604. The other command completed before the import.
- Real integration proves worker execution alongside library queries, a live title
  edit survives later metadata applies, refreshed cached reads show all three
  imported books, verified copies exist, and originals remain.
- Actual running-worker cancellation and Core shutdown both reach cancelled
  ledger state without starting metadata; SQLite integrity checks pass.
- Observation retry, accepted-receipt resolution, no write replay, per-book
  application, next-batch cursor, preview counts, modal pause, and preserved
  selection are covered by the focused tests.

Built and verified, not installed. No commits or pushes. Remaining limitation is
intentional and documented: cancellation keeps committed work; if receipt delivery
is still pending at UI close, cancellation is unconfirmed and that worker may
finish. Its receipt is reported and the coordinator schedules no subsequent phase.

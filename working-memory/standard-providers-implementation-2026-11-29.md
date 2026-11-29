# Standard Providers delivery — 2026-11-29

User instruction: implement the agreed provider expansion and recoverable Core
operations plan. Active worktree `/tmp/liuxin-provider-api-review-20261128`, branch
`provider-api-review`, base `668677c67fa35d567b09b18ec7522dfa0cc4caa9` (previously
pushed Provider API/Gutenberg delivery). Preserve unrelated main-checkout changes
and other worktrees. No public package release or PR is part of this turn.

The private `dev-docs/liuxin_provider_codex_handoff_2026-11-28.zip` in the main
checkout must NEVER enter Git or wheels. Existing ignore patterns remain; no
private implementation was copied. Public calibre reader reuse retains existing
licensing; each external distribution includes its GPL-3.0-only LICENSE.

Implementation:

- Native `local-files` (under `metadata.providers`) and OPDS 1.2/2 (neutral layer).
- Independent Open Library, Google Books, Internet Archive, Wikidata and read-only
  calibre distributions; existing Gutenberg gains managed refresh/cancellation.
- `liuxin-providers-standard` bundles all six external contributions. Installation
  and discovery remain passive; no global activation or source connection.
- Neutral browse API, live cursor semantics, streaming SQLite indexes, strict
  source values, bounded HTTP and available-chunk byte reads.
- `ProviderSources` owns immutable non-secret configuration revisions, env secret
  references, worker re-opening, atomic snapshots and refresh receipts.
- Core `providers.acquire.start` / `providers.refresh.start` use the existing
  journal/outbox/executor. Acquisition is create-only Storage publication with
  source validation, local SHA-256, close-before-publish and destination read-back.
  Retry from byte zero requires retained version/strong-digest evidence. Source
  assertions remain foreign; canonical Work/custom-field/Replica promotion is
  deliberately outside these jobs.

Durable docs: `dev-docs/providers/standard-providers.md` and
`dev-docs/providers/standard-providers-review-2026-11-29.md`. The latter records
results, corrected findings, exact evidence paths and verification limits.

Completed acceptance selections (overlapping, not additive): 253 passed/3 gated
skips in the combined provider/Core suite; 61 passed in the final streaming and
recovery rerun; installed bundle probe passed; Gutenberg installed suite 72 passed
with its live gate skipped; 100k bounded-memory/indexed-query gate passed; isolated
PostgreSQL refresh/acquisition passed and that test server is STOPPED. Open Library
live metadata passed with 3 GETs; no file downloaded. Other public services and
native Windows remain unverified live. No soak or background database is pending.

Scoped mypy covers 43 files with no errors; scoped basedpyright is clean. Broader
Core has baseline-equivalent debt: mypy 38 errors/11 files and basedpyright 26.
Layer direction (2,143 modules) and all 35 cold-import budgets passed. Linux Python
is `/tmp/liuxin-pr-192-venv/bin/python`; fresh installed bundle environment is
`/tmp/liuxin-standard-installed`. Final wheels are in
`/tmp/liuxin-standard-wheels`; copied build inputs exclude private files.

Reviewable delivery split: provider infrastructure/adapters and their direct tests,
then Core durable operations and recovery coverage. The final documentation and
this memory accompany the complete delivery. Further work should start from the
documented verification limits rather than reintroduce implicit promotion,
live calibre database access or automatic remote crawling.

Provider infrastructure/adapters are committed as `038785a9`. The following Core
integration commit completes the delivery and includes the architecture/review
docs. The final 22 documentation checks and 35 cold-import budgets passed after
staging all new documentation targets. Both are local commits on the existing review branch; no push or package
publication has been performed for this implementation turn.

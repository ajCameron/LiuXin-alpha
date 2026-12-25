# Core concurrency torture handoff — 2026-12-24

PR [#258](https://github.com/ajCameron/LiuXin-alpha/pull/258) was promoted from draft
to ready for review, and remains unmerged. Its UI work stays parked.

New work is in sibling host `LiuXin-alpha`, branch
`core-concurrency-torture-20261224`, based on
`ab1fbbecf9e8aa052c08c227e47a7dce0cc7d978`. This adds tests, a runner, documentation,
and formatting scope; no production Core code was changed. The Rust workspace,
`Claude outputs/`, and the dirty data submodule were left alone.

## What was built

- Five adversarial scenarios over real temporary catalogues: same-revision atomic
  batches, simultaneous command replay and ID collisions, rollback storms,
  concurrent permission denials, and shutdown held inside a real transaction.
- Shared Core or two independent Core/database/cache owners; local or HTTP;
  SQLite or SQLite/APSW; all four cache choices are selectable.
- Configurable clients, rounds and seeds; barrier-started actors, bounded joins,
  hard child-process deadlines, diagnostic stack dumps, JUnit/JSON logs, source
  hashes, and retained failing-test catalogues. No skips count as acceptance.
- Existing job wait/cancel, durable storage audit, lifecycle, event delivery and
  HTTP resource-bound regressions are part of the default runner.

[Usage and scope](../dev-docs/core/concurrency-torture.md) and
[versioned evidence](../dev-docs/core/evidence/concurrency-2026-12-24.json).

## Findings

1. **Cross-owner cache visibility is still missing.** With independent
   schema-backed caches, successful commits can be absent from another owner's
   searches or Tag lists. Reproduced through local and HTTP clients, with seeds
   0 and 17. Direct inspection of failed-test databases finds the committed
   Works and Tags, without stray rolled-back rows. Integrity and foreign-key
   checks passed. Uncached independent owners passed all five cases on both
   SQLite drivers. This supports the ownership/invalidation diagnosis; it does
   not certify every persistence path.

   The cache API already documents explicit owner-driven invalidation. The
   tests deliberately impose the stronger desired application contract. The
   [Core boundary proposal](../dev-docs/core/core-boundary.md) identifies this
   gap as CB-03/CB-05: one owner, workers/clients routed through it. Implement that
   ownership boundary or explicitly provide cross-owner freshness; do not add
   test-only cache refreshes to hide the failed acceptance checks.

2. **Tiny HTTP responses can hit a coarse buffer limit.** The isolated
   twelve-client run passed atomicity, retries, rollback and shutdown, but one
   permission-denial request received HTTP 503. `_send_json` reserves 24 MiB per
   response against a 64 MiB aggregate budget, allowing only two overlapping
   reservations even for small replies. This is bounded rejection and a capacity
   problem, not evidence of an authorization bypass. The acceptance test keeps
   the stronger requirement for a structured permission result visible.

3. **Startup timing is sensitive to parallel load.** The existing process audit
   recovery test exceeded its internal 15-second subprocess budget while other
   cells ran; it passed unchanged in isolation. Keep that evidence separate from
   the catalogue failures. The initial twelve-client/eight-round HTTP run also
   hit its 300-second overall deadline during parallel work. It is not a pass
   or proof of a deadlock. Verification was changed to exact paged hydration
   instead of issuing one search for each historical record, and the final
   twelve-client/three-round run completed in isolation.

HTTP authority currently identifies deployment roles, not individual users.
Per-user identities, ownership and auditing remain separate design work. A shared
Core still serializes ordinary dispatch, so these results do not establish
parallel write throughput.

## Executed results

Counts are per run and include repeated scenarios; do not add them into a claim
of distinct test coverage. Initial cells had four new scenarios; later cells
include the fifth (controlled shutdown). The final focused check also exercises
the paged rollback oracle, full exception diagnostics and resource bounds.
A timed-out child without JUnit has zero *reported* tests, not zero executed work.

| Run / cell | Clients/rounds | Passed | Failed | Errors | Skipped | Hard timeout |
| --- | --- | ---: | ---: | ---: | ---: | --- |
| first / SQLite-schema_backed-local-shared-seed0 | 4/2 | 4 | 0 | 0 | 0 | no |
| first / SQLite-schema_backed-local-independent-seed0 | 4/2 | 1 | 3 | 0 | 0 | no |
| first / SQLite-schema_backed-http-shared-seed0 | 4/2 | 4 | 0 | 0 | 0 | no |
| first / SQLite-schema_backed-http-independent-seed0 | 4/2 | 2 | 2 | 0 | 0 | no |
| first / lifecycle-and-jobs | 4/2 | 65 | 1 | 0 | 0 | no |
| independent-uncached / SQLite-none-local-independent-seed17 | 6/3 | 5 | 0 | 0 | 0 | no |
| independent-uncached / SQLite_apsw-none-local-independent-seed17 | 6/3 | 5 | 0 | 0 | 0 | no |
| independent-cache / SQLite-schema_backed-http-independent-seed17 | 4/3 | 2 | 3 | 0 | 0 | no |
| shared-stress / SQLite-schema_backed-http-shared-seed17 | 12/8 | 0 | 0 | 0 | 0 | yes |
| shared-final / SQLite-schema_backed-http-shared-seed17 | 12/3 | 4 | 1 | 0 | 0 | no |
| lifecycle-recheck / audit-process-recovery | -/- | 1 | 0 | 0 | 0 | no |
| final-checks / rollback-denials-and-resource-bounds | 12/3 | 7 | 1 | 0 | 0 | no |

Ruff check/format and `git diff --check` passed. The runner itself was exercised
with a deliberately stuck test (killed at 60 seconds, with a stack dump) and a
skipped test (rejected as non-passing), under
`/tmp/core-torture-runner-check-7gzb6__c`.

The full matrix, native Windows, PostgreSQL, simultaneous writers in separate
processes, long-duration resource growth/fairness and power-loss recovery remain
unrun. The existing mixed-load/large-catalogue soak lane still covers a different
question. The acceptance suite remains deliberately red on the findings above;
no `xfail`, silent retry or skipped backend hides them.

## Reproduce in this WSL environment

The host `.venv` supplies Ruff but its Python is too old for the current SDK.
Use the working Python 3.14 environment for tests:

```sh
PYTHONPATH=/mnt/c/dev/LiuXin-alpha-plugins/src PYTHONDONTWRITEBYTECODE=1 \
  /tmp/liuxin-rust-20261223/venv/bin/python scripts/run_core_torture_tests.py \
  --scope contention --transport http --topology independent \
  --seeds 17 --artifacts /tmp/core-torture-next-run
```

Choose a new artifact directory for every run. Existing `/tmp/core-torture-*` paths
and exact settings are recorded in the versioned evidence JSON. Full traces and
failed catalogues remain there; the JSON preserves summaries, failure excerpts,
canonical rows and source hashes for the handoff.

# Plugin management implementation review — 2026-11-29

The implementation adds a shared administration service inside `plugins.management`.
Core and CLI use the same service; execution, resources and teardown remain with
the existing domain hosts. See [the architecture and operator contract](management.md).
The foundation is [Provider PR #237](https://github.com/ajCameron/LiuXin-alpha/pull/237).

## Reviewed behavior

- Inventory separates installed distributions, contributions and source instances.
  It reads declarations and existing observations without loading entry points,
  initializing plugins, opening source data or probing services.
- Provider enablement is checked before opening and before new operations on an
  already open instance. Contribution disable dominates instance enablement.
  Admitted streams and workflows finish under their existing lifetime contract.
- Source configuration uses bounded packaged schemas, environment references,
  immutable revisions and a shared publication lock. CAS rejects stale edits.
- Durable command intents survive interruption before or after pointer publication.
  Replay returns historical evidence without undoing a newer configuration. A
  definitive conflict closes the pending intent with a retained failed receipt.
- Jobs persist an admission hold without consuming retries or creating an event on
  every poll. Re-enable does not undo operator pause/cancel. Claim fencing prevents
  an expired worker from returning a newer owner's run to the queue.
- Legacy settings retain their process owner. Cross-profile writes are refused;
  customization reads are redacted. Edits refresh settings between preparation and
  application. Older direct legacy writers do not participate in the native source
  publication transaction; simultaneous legacy edits remain a documented limit.
- Native Database, Storage, utility, maintenance and terminal registrations are
  diagnostic here. Their lifecycle controls remain with their domain owners.

## Validation

These selections overlap and must not be added together:

| Check | Result |
| --- | --- |
| Focused acceptance: management, job admission, legacy runtime/config, architecture and documentation | 315 passed, 2 explicit gates skipped |
| Final management regression after legacy concurrency tests | 40 passed, 1 PostgreSQL gate skipped |
| Job claims, recovery and Provider jobs | 42 passed |
| Clean installed standard bundle, outside checkout | Passed; all 8 descriptors, Core reflection/routes, entry-point execution and sockets forbidden |
| Disposable PostgreSQL | 2 passed, including independent-worker hold/re-enable with the original source revision; server stopped |
| Cold import budgets | 35 passed |
| Layer direction | Passed: 2,153 modules, 9 existing reviewed edges, 29 dynamic imports reported |
| Scoped typing | mypy: 16 files clean; basedpyright: no errors |
| Final documentation/contract checks | 50 passed |

A further targeted Core authorization/recovery, CLI and jobs selection passed
215 tests and exposed one environment-dependent ingestion-history test. That test
was reading the nearly full Windows host volume; it now explicitly selects its
temporary fixture volume. Its rerun and the resource-stop regressions passed all
9 tests. Production resource admission was unchanged.

The broad Core/surfaces/Providers/jobs/plugins run reached **969 passes and 5
failures** before stopping at its failure limit. It is not a complete green broad
run. All five failures were in `tests/surfaces/test_text_browser.py`:

- Disk ingestion and extension-filter tests, SQLite and APSW: terminal composition
  lacks the durable jobs ledger required by workflow submission.
- Store sync by ID, SQLite: the terminal payload supplies `job_timeout_s` with a
  value rejected by the number-only endpoint declaration.

Both distinct failure causes were reproduced using their SQLite cases on unchanged
Provider base commit `a5d3a7ba`, in a separate checkout. They predate plugin
management and need a terminal/workflow follow-up. Four existing `jobs.repository`
mypy errors also remain outside the clean scoped typing selection.

## Remaining boundaries

This provides administration and policy, not package installation, arbitrary
unloading, a sandbox or a GUI. Third-party code remains trusted code. A ZIP without
a passive manifest is visible with limited metadata and no inferred disable
controls. Some older bundled imports fail before the shared loader can record an
observation; inventory does not guess their runtime health.

The private Provider handoff ZIP is ignored, untracked and absent from all eight
built wheels. No private implementation was copied into this change.

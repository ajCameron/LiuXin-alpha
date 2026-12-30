# Test cleanup full-suite integration — 2026-12-30

The full suite exposed cleanup running before monkeypatch finalizers, a budget
watcher seeing fake application disk readings, retained scratch expectations that
predated explicit opt-in, and an adopted zombie left until the supervisor exited.
The shared helper now isolates real budget observation, removes case paths after
fixture finalizers, and reaps adopted descendants while the command remains live.
Observer startup failure and abrupt parent exit have regression coverage.

The host pins helper `af5c63bef06d480c896d8176db50679a0001ccf8` and tests the actual
retention contract: default cleanup even after failure and with legacy pytest
retention settings; explicit retention expires within 24 hours and is recoverable.
Nested probe registries remain inside the owning test's scratch. Post-test cleanup
verification now also runs after full-suite, heavy-format, database and concurrency
lanes, including failures. It rejects unfinished runs, residual scratch and recorded
live workers.

## Disk-full lifecycle follow-up

Injected ENOSPC failures exposed partial startup leases and shutdown paths that
attempted bookkeeping before freeing payload. The helper now unwinds failed
admission, releases leases after cleanup errors, and retries final bookkeeping.
A failed progress write cannot prevent payload deletion. Verified worker disposal
can precede a deferred evidence write; pending launch cancellation still must be
durable before deletion. Active leases, foreign owners and legacy records remain
protected. Failed final writes are recoverable while the creator process lives.

Final helper verification passed 77 tests with two Windows-only skips; Ruff and
wheel/sdist builds passed. The verifier reported zero scratch bytes and recorded
live processes. Twenty-two focused regressions cover close/recovery retries,
retention during failed admission, persistent errors, launch cancellation and
preservation of the primary cleanup failure. All 12 fresh helper CI jobs now pass on Linux, Windows and macOS with
Python 3.11 and 3.14.

## Windows file and process ownership

Report-only Windows jobs exposed 35 teardown errors across ingestion, caches and
catalogue tests despite green job conclusions. SQLite's connection context manager
commits or rolls back; it does not close the connection. Thirty-six contexts across
22 test/support/utility files now explicitly close after the transaction exits,
including exceptions. Retained-object probes prevent garbage collection from
concealing an unclosed handle.

The remaining CLI case kept a detached Core owner alive after its test. A native
Windows reproduction passed the test assertion but failed teardown, leaving
4,749,035 bytes of scratch. A host test fixture now owns those launches through
the shared process helper and stops them before deleting their catalogues. It also
redirects discovery records and logs to the test's temporary directory. Application
idle-host behavior remains unchanged. Real child-process regressions cover both
successful and failed tests with a SQLite file held open.

Windows report lanes now run an always-executed cleanup gate. The verifier rejects
recorded case cleanup errors even if final session cleanup later removes the files;
report-only functional failures cannot hide a cleanup failure. Existing unrelated
Windows functional failures remain visible and are not evidence of passing tests.

Native Windows validation passed 44 cases with 18 optional APSW cases skipped.
Seven parallel-worker checks and two additional case-boundary checks also passed.
Each run's verifier reported zero scratch bytes, zero recorded live processes and
no cleanup errors before recovery. Linux passed 96 retention/owner/CLI cases,
60 workflow/verifier checks and 61 direct-context cases; the stronger two-case
boundary regression also passed. Final CI on the follow-up revision is required.

## Standalone end-to-end entry point

A final entrypoint check reproduced a successful 50-book standalone run leaving
65 temporary files (1,077,866 bytes). CI supervised its process, but the documented
direct command did not. The entry point now self-supervises. Default libraries
belong to managed scratch; reports, output and profiles go to managed evidence or
an explicit `--reports` destination. An explicit `--work` continues to preserve
the caller's library. Fixture builders can still import the book helpers without
requiring the testing package.

Stage finalization now closes readers, Core and all started websites on exceptions
and interruption. Servers are registered as each starts, and a failed website
thread start closes its listening socket. CI's large seed catalogue and generated
libraries now live under supervision; only reports are exported. Both end-to-end
jobs and Windows report lanes require cleanup verification even after failure.

Final runner/workflow regressions passed 69 tests. Six native Windows entrypoint
cases verified success/failure, retained reports and explicit-work preservation;
all six managed runs/workers finished with zero scratch and live processes. A real
50-book build/create/sync/metadata/browse workflow passed and its verifier found
zero residue. Final CI on the follow-up revision remains required.

## Metadata concurrency

The PostgreSQL/HTTP shared-library race independently reproduced an RPC timeout.
Native hydrated search planning and materialized Row construction each repeated
schema fingerprint queries outside a shared schema scope. Reuse and validate one
fingerprint for each bounded operation. Lazy iterators retain their existing scope
behavior; RPC and workload timeouts are unchanged.

Before repair the exact eight-client/four-round/seed-zero workload failed in
518.92 seconds. Search planning alone still failed; with both bounded scopes the
same workload passed in 192.54 seconds and all three owned runs completed with
zero scratch. These durations are diagnostic observations, not a controlled
performance benchmark. Focused regressions reject schema changes during planning
and Row construction. Broad concurrency CI remains required.

## Validation and release boundary

- Helper: 77 passed, two Windows-only skips locally; Ruff and wheel/sdist builds
  passed. All 12 fresh Linux/Windows/macOS and Python 3.11/3.14 jobs passed
  on the disk-full follow-up.
- Host cleanup/teardown/process reproductions: 133 passed; retention/xdist: 14 passed.
- Host workflow, verifier and metadata API checks: 108 passed. Row/search and schema
  contracts: 157 passed. An initial run detected a concurrently created Ruff cache;
  the clean rerun passed, and lint now runs without a repository-local cache.
- Torrent default-driver compatibility: 216 passed, 74 opt-in native-engine skips;
  fresh remote checks passed.
- Ecosystem harness: 70 passed; lint and format passed. Identified installer requests
  fix HTTP 403 while preserving tool versions and archive/executable checksums.
  Fresh CI verifies all external engines, including LanguageTool.

The published ecosystem gate now reaches its documented incomplete initial baseline:
124 package artifact entries, three dependency locks and three build-tool locks are
missing, and the private torrent repository prevents a complete public baseline.
Keep those 131 release-readiness blockers visible. This cleanup does not publish
packages or change repository visibility. Full host CI and review remain necessary
before cleanup sign-off; no PR is merged by this change.

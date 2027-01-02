# Core worker recovery follow-up review — 2026-12-25

Status: recorded for later work. Another process is working in the host checkout;
this review does not request commits, PR changes, installation or implementation
in that process. Active work in this conversation returns to the Rust provider.

## Basis and scope

Reviewed the [worker/lifecycle handoff](../../working-memory/core-worker-batches-2026-12-24.md),
[architecture](../core/worker-batches-and-lifecycle.md), gateway implementation
(`core/worker_gateway.py`) and gateway test inventory. The handoff records 139
passing native Windows checks and a passing four-cell SQLite/APSW contention
matrix. Those results were not rerun for this review and do not certify newer
concurrent edits. Findings below are validation gaps and a migration recommendation,
not reproduced corruption defects.

## CR-01 — Exercise the uncertain-commit crash window

Priority: high, before migrating more workflows onto the gateway.

Stable batch identity, claim checks and receipt recovery exist, but the recorded
acceptance does not kill the owning process during a real gateway application.
Add deterministic process barriers before commit and after durable commit but
before acknowledgement. Terminate the owner, reopen the catalogue, recover the
job claim and resolve/retry the same semantic batch with a valid new attempt.

Acceptance: pre-commit failure leaves neither partial book effects nor a committed
receipt; post-commit retry returns the recorded outcome without duplicate effects;
receipt identity stays stable across attempts. Reopened cache state matches durable
rows. Old/expired claims and changed content under the same identity are rejected.
Also interrupt report writing: report failure must not undo or duplicate a committed
book. Retain database/ledger snapshots and process logs on failure. This tests
process crashes; it is not evidence of power-loss durability or general exactly-once
execution.

## CR-02 — Run gateway acceptance against live PostgreSQL

Priority: high, alongside CR-01.

Existing live PostgreSQL ownership checks do not exercise the metadata-book gateway.
Run real book application, duplicate receipt recovery, changed-content refusal,
completion-time cancellation and stale-claim rejection against a disposable schema.
Include two client processes and owner restart, with exact row/relationship and
receipt assertions. Keep tests separate from production databases. A backend without
this run should remain explicitly unvalidated for the gateway.

## CR-03 — Migrate sync-store after the recovery gates

Priority: next implementation increment after CR-01/CR-02.

The metadata-apply pilot submits declarative facts without a worker catalogue handle.
Most remaining workers still use owner-issued private graphs. Use sync-store as the
next substantial workload: scan/hash/provider I/O outside Core, bounded validated
batches into Core, stable identity and current claim checks, publication before
acknowledgement. Preserve progress and cancellation behavior. Exercise simultaneous
browse/search clients and interrupted/resumed work. Do not introduce generic SQL or
arbitrary callback submission.

Nonblocking read snapshots, a general external worker pool, cross-machine discovery,
and shared SQLite across Windows/WSL or network filesystems remain separate scope.
Repository checkpointing/PR work is deliberately deferred at the user's request.

## Follow-up, 2026-12-26

**CR-01 resolved.** `tests/core/test_core_crash_recovery.py` kills a real owning process
at eleven steps, reopens the catalogue and compares it with an uninterrupted run. It also
covers repeated crashes, failed reports, late claims, changed content and random kills
under load. Snapshots, ledgers and process logs are kept when a cell fails.

**CR-02 resolved.** The same tests, and the gateway contract, run on live PostgreSQL in
private databases, including two client processes and an owner restart.

**CR-03 resolved** for `sync store`, in all four modes. Its worker scans without a catalogue
and sends bounded, claim-checked batches of facts; see
[Store synchronisation](../core/worker-batches-and-lifecycle.md#store-synchronisation).
Browsing during a sync, interrupted and resumed syncs, and random kills are covered on
SQLite, SQLite/APSW and PostgreSQL.

**The other workers** are following through
[claimed steps](../core/worker-batches-and-lifecycle.md#claimed-steps-and-lent-stores).
`ingest disk`, remote HTML ingest, Provider jobs, both backup jobs and squashfs publishing
no longer open the catalogue, nor do web ingest and metadata planning since 2027-01-02. The long
storage and database operations [run as Core](../core/worker-batches-and-lifecycle.md#long-operations-run-as-core)
since then.

Moving the saved backup job showed that it had never been able to run through Core on
SQLite. The builder adds its workspace to the plan, and saving progress was then refused
because the plan differed; past that, the first save waited for a lock its own thread held.
Both are fixed, and real backups now run in the tests.

Two slow paths showed up while measuring it, and are fixed with it. The metadata cache
re-read each changed row through a connection of its own, and re-recording a known file
loaded every Replica in the library.

Running them found four defects, all fixed with them:

- With any metadata cache, every book failed with `CacheDirtyError`, by job or by command,
  and the job still reported success. Storage read the shared cache inside the import's
  own transaction. It now reads any open transaction directly.
- On PostgreSQL one book took about 50 seconds, holding Core's lock, because every row
  fingerprinted the whole schema on a new connection: 2,335 times for one book. A metadata
  write now checks once, when it begins, and cache catch-up verifies once, as composed
  reads already did. The same book takes 1.3 seconds and 25 checks. A schema change made
  elsewhere during a write is found by the next read and does not fail the write.
- Beyond sixteen connections the HTTP listener sent a bare 503, so a client could not tell
  a harmless refusal from a failure. It is now structured like the others.
- No CI job ran Core's live PostgreSQL tests. The crash scope does.

Observed, not changed:

- Opening Core with the `database_backed` cache and storage takes over a minute even for a
  tiny catalogue, because it rereads every table once per table. Nothing selects that
  cache by default.

Fixed later the same day: a job which added no book and failed at least one now ends as
failed, not succeeded, and a failed book leaves no receipt, so retrying the job tries it
again instead of repeating the recorded failure.

## Follow-up, 2026-12-30

**Core can be used from many threads and processes at once without damage,** as long as
everything goes through its commands and queries. The evidence since this review:

- Clients [race every kind of metadata edit](metadata-races-2026-12-29.md), and a one-at-a-time
  replay must explain every answer. This, and the crash tests, run in CI on SQLite,
  SQLite/APSW and PostgreSQL.
- What they found was around the lock, not in it: an import using names it had looked up too
  early, two SQLite connections stopping each other, and
  [row numbers used again](../databases/row-numbers.md). All are fixed.
- A Store attached during a refresh of the Store list was unloaded. Core's own commands take
  turns, so only code which used `core.library` directly could meet this. Fixed in #283.

**Limits which remain:**

- Safe is not the same as parallel. Reads wait for writes and for each other. A
  [design](../core/reads-without-waiting.md) for this was agreed on 2026-12-30. Its reader
  processes are built.
- `core.library` still lets code in the same process go around the lock. No surface does, and
  nothing checks that.
- Upkeep of derived data and the delivery of accepted commands still open the catalogue, on
  connections which Core issues.
- On Windows only the end-to-end run is required to pass; the unit tests just report. Nothing
  tests a power cut.

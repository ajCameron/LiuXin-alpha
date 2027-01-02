# Core lifecycle and worker batches

Decision date: 2026-12-24. Extends [catalogue ownership](ownership-and-hosting.md).

## Architecture decision

Keep one catalogue-owning Core per catalogue/schema. Multiple processes talk to
that owner through clients. Thread safety means coordinated admission, domain
transactions and publication, not unrestricted sharing of database/cache objects.

Target: workers obtain detached inputs, perform expensive file/provider work
outside the catalogue boundary, and submit bounded declarative batches. Core owns
validation, claim fencing, transactions and publication. Workers never send SQL,
callbacks or live service objects. Parallel workers do not imply parallel writers.

A Core's own worker submits to that Core. The library UUID does not select it, because
a copied catalogue opened in the same process has the same UUID.

Migrate incrementally. Reviewed metadata-plan application is the pilot, one book
per transaction/submission. Other workers retain their owner-issued private
connections and commit fences until explicitly migrated. Keep the synchronous
metadata application interface compatible.

Reuse Core envelopes, durable jobs and recovery receipts. Batch identity stays
stable across attempts; validate the current claim independently. Reject duplicate
identities with different content. Resolve uncertain responses through recovery,
not blind replay. Cancellation stops further books, not already committed effects.

No new framework in this increment. Pykka could organize actors but does not supply
IPC or durable recovery; FastAPI/Uvicorn could replace HTTP plumbing but each web
worker must not create a catalogue owner; Temporal adds a service and still needs
idempotent effects. Reconsider each separately when operational benefits justify it.

## Lifecycle contract

States are `RUNNING`, `DRAINING`, `CLOSED`, `FAILED`. One cleanup operation serves
all callers. `is_shutdown` remains a request indicator, not completion; use
`shutdown.status` to distinguish them.

`shutdown(timeout_seconds=30)` returns zero only on completion. Timeout must be
finite and nonnegative. Expiry raises `shutdown_timeout` with phase and outstanding
application-request count; cleanup continues. Cleanup failure remains `FAILED`,
raises `shutdown_failed`, and retains the original exception locally. Do not retry
closers automatically: existing service teardown is not generally retry-safe.

Stop durable polling and drain workers without holding the catalogue lock they
need. Then drain application dispatch, close resources and events, and finally
release ownership. Timeout or failure never authorizes takeover or discards live
resources. Operators may terminate a stuck process; there is no automatic kill.

A job wait only observes a job, so it never holds Core open. `jobs.wait` returns the
job as it stands when shutdown starts, and `jobs.result` ends with `core_shutdown`.
A call nested inside an admitted operation belongs to that operation: it is not
refused during draining and takes no second slot. A shutdown requested from inside an
operation starts draining and raises `shutdown_timeout` at once, because it cannot
wait for its own caller.

Explicit lifecycle/session controls bypass catalogue checks and application queue
capacity, not authentication or authorization. Control admission is also bounded.
Liveness reports the process. Readiness uses at most one background probe and a
bounded wait; `probe_pending` identifies an incomplete observation. Probes count
toward application draining. Observed ownership loss fences data operations.

## Client sessions

Lease synchronization is independent of catalogue execution. Attachment and idle
shutdown remain atomic. Expired leases may reattach only to the same verified
instance and configuration. Replacement instances, conflicting configuration and
draining owners are explicit failures. Never automatically replay mutations.

## Metadata application pilot

`ingest.metadata.apply.start` returns an ordinary durable submission receipt. The
interactive folder workflow follows that job rather than running the entire apply
operation on its console request. The original `ingest.metadata.apply` remains
available for synchronous callers.

`workers.batch.submit` accepts only the reviewed metadata-book shape, with library
and ledger identity, run/worker/lease identity, application identity, plan digest,
book position, Store and book. It requires admin authority and a matching active
durable claim. There is no generic SQL/command batch escape hatch. Stable command
identity derives from application identity and book position; attempt identity is
checked separately. Captured book digests prevent a worker substituting a different
book under an accepted plan.

Each batch is at most 256 KiB. Plans are bounded to 16 MiB and 4,096 books; workers
submit serially, with one outstanding book. The owner rechecks claim validity at
the transaction completion boundary and publishes once. Retries resolve existing
receipts. A separate process can bind an existing authenticated Core client to the
worker gateway; starting a general external worker pool remains future work.

The worker reads the plan again and rejects changes after acceptance. Reports and
progress retain per-book outcomes. Report writing happens outside catalogue
transactions, so a report-file failure cannot undo committed books; durable batch
receipts remain the recovery authority.

A book which fails writes nothing and leaves no receipt, so retrying the job tries it
again. A job which added no book and failed at least one ends as `failed` and keeps its
whole result. If any book was added, or all were only skipped, it ends as succeeded and
its summary counts the failures.

## Store synchronisation

`sync store` runs the same way in all four modes: `local`, `rclone`, `wget` and `native`.
The worker walks, hashes or crawls without a catalogue and sends what it found to the
owner. See `core/store_sync_workflow.py`.

- `workers.store-sync.begin` finds or declares the captured job's Store.
- `workers.store-sync.record` takes up to 10 files as plain facts: address, source, size,
  modification time and SHA-256. It records them and a receipt in one transaction, and
  publishes before it replies, so new files are readable while the scan goes on.

The owner takes the Store and its settings from the captured job, never from the worker. It
refuses a stale or cancelled claim, another Store, an address outside the Store, and any
fact a scanner would not produce. It does not read the files again: it trusts the worker's
measurements, as it did when the worker wrote to the catalogue itself.

Ten new files hold Core's lock for a tenth to a fifth of a second. A batch also ends after
1 GiB of hashed content, or after two seconds of a crawl, so files do not wait long.

A batch's identity is its sync request, its position and its facts. After a crash the job
continues by itself: it scans again, and batches already recorded answer from their
receipts. If the Store changed in between, those files are new facts and are recorded as
such.

Two kinds of batch leave nothing behind, not even a receipt:

- One in which a file could not be recorded. The answer names the file, and the worker
  sends the others again without it. A repaired file therefore needs only another sync.
- One which changed nothing. Receipts are kept for good, so repeating a sync of an
  unchanged Store writes nothing.

PostgreSQL catalogues have no `files` table, so only `local` Stores can be synchronised
there. Core refuses the other modes before crawling.

As before, a sync which could not record every file ends as `failed`, with its whole report.
A job run without an owning Core opens the library itself and records through the same code.

`ingest disk` and remote HTML ingest scan in exactly the same way.

## Claimed steps and lent Stores

Other jobs need the catalogue for a few small things between long pieces of work. They ask
for these through `workers.step`; see `core/claimed_work.py`.

- **Each kind of job declares its steps in code.** A step has a name and plain arguments. It
  is not a way to send SQL or name a function, and a job cannot use another job's steps.
- **The owner checks the claim before and after a writing step.** It reads the job's options
  from the captured job, runs the step in one transaction, and publishes before it replies.
  A job which has lost its claim or been cancelled changes nothing.
- **A step is short.** Everybody else waits for it. On PostgreSQL a reading or writing step
  looks only once whether the tables have changed. One which adds a Store still looks often.
- **Steps leave no receipts.** Each may be repeated safely.
- **Stores are lent, not opened.** For file contents, a job asks for a Store by identity. The
  owner checks the claim and lends its own Store, and the job reads and writes there without
  holding Core's lock. This works only inside Core's own process, where durable workers run.

| Job | Steps | Stores |
| --- | --- | --- |
| `ingest disk` with managed copies | choose the destination; plan a copy; record a checked copy | the destination |
| saved backup | load; keep the builder's settings; save progress; register the archive | sources or an output which live in a Store |
| squashfs publishing | list files without a digest; declare the Store and its files; read the plan; record the archive; make the Store usable; register its Replicas | none: it reads local files |
| unsaved squashfs backup | none | the same |
| web ingest | begin or continue a run; record and select links; save progress; note a download; plan a copy; record a checked copy with its receipt; finish | the destination |
| metadata planning | describe the Store; list its files and the known tags; say how names would be stored; look for similar Works | the Store it reads |
| Provider acquisition | none | the destination |
| Provider refresh | none | none |

A managed copy is read back and compared before it is recorded. One left by a lost worker is
found at the same address and used if it matches. A damaged copy is marked corrupt and
reported, and is never overwritten.

A saved backup continues by itself after a crash if nothing was staged yet, if its staging is
owned and every source has a known digest, or if only registering the finished archive
remains. An archive sealed without a record of it waits for a person. Starting a failed
backup tries the failed step again.

A squashfs publication records its archive only if the files chosen for it are still the
same. Once recorded, a crash can only have lost its Replicas, and the job registers them by
itself. Before that, an archive may exist which nothing accounts for, so a person decides.

PostgreSQL catalogues have no `backup_presence_links` table, so Core refuses a saved backup
there before building anything. Unsaved squashfs backups work on every database.

A web ingest which is cut off continues the run it began, without fetching again what it has.
See [its own notes](../ingest/web_ingest_operations.md#ownership-and-validation).

Metadata planning asks many questions at once, and each step answers as many as fit in 50 ms.
The first question in a library may find no index of its names or titles. Core then builds
one over as many steps as that takes, and the job repeats its question until it is answered.
Other clients get their turn in between. An interrupted plan is simply made again.

## Long operations run as Core

Checking, copying, restoring, repairing and emptying Stores, and backing up or tidying the
database, are many short looks at the catalogue with slow work between them. Their jobs are
Core's own code, so they use Core's own library and hold its lock as a command does. They
let go of it while bytes move. See `core/long_operations.py`.

- **`aside()` marks the slow work.** Storage uses it wherever it copies or checks bytes, asks
  a Store how it is, or runs a program. Nothing inside may use the catalogue. For ordinary
  callers it does nothing.
- **`give_way()` lets others in between short pieces of work,** such as planning one file
  after another. It does so at most every 50 ms.
- **Before the lock is free,** what was committed is shown to Core's cache. **After it is taken
  again,** the job's claim, its cancellation and Core's ownership are checked. Anything may have
  changed meanwhile, so storage records only what still fits. A file which somebody else
  added or checked during a check is looked at again, up to three times in all.
- **The lock is kept** inside a transaction, in a call nested in another, and while the
  storage manager's own lock is held. It is also kept while a file is being added, because
  that holds a lock for its very bytes: a client adding the same file would wait for it
  while having Core's lock, and the job would wait for Core. `staying()` marks such places.

Recovering an interrupted ingest now says which file it had to give up. Opening a library for
the job used to settle that first, and the job then found nothing wrong.

Registering a source scans as `sync store` does, and needs no lock for it. Storage audits run
as Core too. All of this works only inside Core's own process.

At 100,000 books, with files missing everywhere:

| | Before | After | Longest wait for others |
| --- | --- | --- | --- |
| Plan a repair of 100 files | 42 s | 0.4 s | 42 → 0.4 s |
| Plan emptying a Store, 100 files | 8.3 s | 0.7 s | 8.3 → 0.7 s |
| Repair 100 files | 19 s | 2.2 s | 0.6 → 0.1 s |
| Check 100 copies | 20 s | 4.6 s | 0.8 → 0.1 s |
| Reconcile | 26 s | 8.7 s | 0.8 → 0.2 s |

Most of that is from no longer reading every record to pick a few.

**What still opens the library for itself:** upkeep of derived data (`core/maintenance_jobs.py`)
and the delivery of accepted commands to the job list, on connections which Core issues. So do
jobs which run where no Core owns the library.

## Acceptance and boundaries

Cover controls during ownership loss/saturation; lease expiry/idle races;
concurrent, timed-out and failed shutdown; and duplicate, stale and cancelled
batches through local and HTTP clients. The pilot worker must not open catalogue
connections. Record platform-specific acceptance separately from portable tests.

Recorded 2026-12-26: killing the owner at each step of a real application, and the gateway
contract itself, pass on SQLite, SQLite/APSW and live PostgreSQL. See
[crash recovery](concurrency-torture.md#crash-recovery). Not run on Windows.

This is not full worker migration, lock-free snapshots, distributed discovery or
certification of shared SQLite across Windows/WSL/network filesystems. Lifecycle
changes do not imply a catalogue schema migration.

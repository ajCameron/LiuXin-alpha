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

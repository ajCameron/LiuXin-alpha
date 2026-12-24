# Catalogue ownership and automatic local hosting

Persistent application sessions now attach to one owning Core. `SurfaceCoreSession.open(database_path=...)`
finds or starts a detached loopback HTTP owner. Closing a terminal releases its client lease; it does
not shut down other terminals. An explicit remote endpoint continues to use the existing transport.
`embedded=True` selects an explicitly owned in-process session, as used by `core serve` and one-shot catalogue initialisation.

## Ownership and connections

`create_core` and direct `CoreRuntime` construction both enforce ownership. SQLite and APSW share
an OS lock next to the resolved catalogue (`<catalogue>.core.lock`); symlinks resolve to that same
identity, hard-linked catalogues are refused, and replacement/removal of an owned file fences
further access. Lock files are never removed during normal release. A process crash releases the
OS handle. Non-persistent test/embedded facades have no file ownership requirement.

PostgreSQL ownership is scoped to the actual database and schema. A contender must acquire an
exclusive session advisory lock before becoming owner. It then holds a shared lifetime lock; every
issued SQL connection holds another shared lock and verifies the original owner's backend PID.
This is deliberate: the existing drivers use fresh connections for transactions. If the control
connection disappears while a transaction is completing, those issued handles still prevent a new
owner from passing exclusive admission. The lost owner cannot reconnect itself or admit new work.
Closing a borrowed database's Core removes only Core's connection hooks and lock counts.

Workers retain **private connections issued by their owner**, rather than sharing the primary
handle. This adapts the original single-connection proposal to the existing driver contracts.
Their database units take the Core commit lock, including maintenance units which bypass ordinary
CRUD wrappers. Cancellation/claim validity is checked at entry and before completion. After a
unit completes, the owner reconciles its metadata cache and Store configuration registry before
another client enters. Unchanged Store facades keep their identity; publication does not probe
backends or run ingest recovery. Hashing, scanning, copying and provider I/O remain outside these
transaction boundaries. Queries can wait behind an active database unit; this is not a new
lock-free snapshot implementation.

Shutdown stops durable polling, finishes its active handler, and drains every issued worker graph
and admitted application call before closing services or releasing ownership. Callers wait at most
30 seconds by default: `shutdown_timeout` means draining continues, not that resources were released.
`shutdown.status` distinguishes `RUNNING`, `DRAINING`, `CLOSED` and sticky `FAILED` cleanup.
Queued durable work remains in its existing ledger.
Workflow job payloads and command receipts retain their existing formats. Domain workflow adapters
use an owner-controlled service view instead of constructing another Core.

The Rust provider also honors Core's completion fence and transaction boundary. No Rust native
binary rebuild is needed for these Python adapter changes.

## Discovery and client lifetime

Discovery and credentials are private to the current OS account. The directory is
`$LOCALAPPDATA/LiuXin/core-owners` on Windows and `~/.cache/LiuXin/core-owners` otherwise;
`LIUXIN_CORE_RUNTIME_DIR` can select an explicit private directory. POSIX directories must have
mode 0700. Windows directories receive a protected DACL granting the current account full access.
Readiness records are published atomically after the Core and HTTP listener are ready.

Records carry catalogue identity, protocol version, a random owner-instance ID, a loopback endpoint
and a bearer token. Attachment verifies the instance and ownership-time option fingerprint.
Conflicting cache, storage, maintenance or configuration options are rejected. PostgreSQL owners
without an explicit job ledger use a private ledger beside their discovery record.

Client leases renew every ten seconds and expire after thirty seconds. Expired leases recover only
against the same verified instance and configuration. Lifecycle/session controls have independent
bounded admission and do not acquire the catalogue lock or probe ownership. The owner exits after five
minutes with no live leases, admitted requests, active worker graphs, or running/runnable jobs.
Future scheduled jobs remain durable until the next owner starts. Idle shutdown and attachment
share a dedicated session lock so an attachment cannot race an already accepted idle shutdown.
Startup waits at most sixty seconds. A stale readiness file never authorizes takeover: every
starter must acquire the catalogue's authoritative lock. Mutations are never automatically replayed
on a replacement owner.

Automatic discovery is local to one machine/account. A PostgreSQL catalogue owned elsewhere must
be reached through an explicitly configured endpoint. Installed providers remain available to the
detached process; callers using process-local provider registrations should use explicit embedding.
Foreground `core serve` remains explicitly owned and does not use the idle timer. Legacy one-shot
CLI/library helpers acquire ownership and refuse an already-open catalogue instead of opening an
independent writer.

## Response capacity

Twelve application HTTP requests share sixteen socket slots, reserving four slots for controls
after authentication and parsing. At most one shutdown RPC may wait, leaving the other reserved
slots for status, health and lease calls. This does not bypass the total socket cap or promise availability
against arbitrary slow unauthenticated sockets.

JSON responses are encoded into private temporary files before headers are sent. The wire format,
eight MiB response limit, and structural checks remain intact. Encoding and transmission use small
reserved buffers; mapping workspaces grow through the shared 64 MiB budget. Temporary storage is
bounded by the response limit and the server's sixteen admitted requests. Files and reservations
are released on success, invalid values, disconnects and deadlines.

Real exhaustion produces a bounded JSON 503 with `Retry-After: 1`. A response representation which
exceeds wire limits produces `response_limit`. Twelve tiny concurrent permission denials no longer
need twelve maximum-size response reservations. Transmission has a thirty-second total deadline.

## Validation

The historical failure evidence remains in [concurrency-torture.md](concurrency-torture.md).
The torture runner's `independent` topology now asserts that a second Core is rejected and gives
clients independent adapters/listeners attached to the same owner. Separate-process automatic
attachment is exercised by `test_core_ownership.py`, including native Windows execution.
Live PostgreSQL tests additionally exercise control-connection loss with an issued handle still
alive. Tests cover commit cancellation, rollback, cache and Store publication, worker draining,
option conflicts, leases, crash release and bounded HTTP responses.

Raw database users outside Core's ownership protocol are not coordinated by this mechanism. No
legacy catalogue conversion is added. See the [working-memory resolution note](../../working-memory/core-concurrency-resolution-2026-12-24.md) for exact commands,
results and remaining validation limits.

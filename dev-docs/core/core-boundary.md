# Core boundary

For the 2026-12-24 implementation decisions and staged worker migration, see
[worker batches and lifecycle](worker-batches-and-lifecycle.md). The historical
proposal below is not an implementation-status checklist.

Proposed **2026-11-30**, for agreement. Three decisions were made the same day
(see [Decided](#decided)) and three questions remain (see
[Questions to settle](#questions-to-settle)). Nothing here is implemented yet;
[Where `main` stands](#where-main-stands) lists what has to change.

## The principle

- **Core is a black box**, as far as possible.
- **Inside Core, code may use Core's own data structures directly.** That
  includes the threads Core runs itself.
- **Everything outside Core talks to Core** through its client API. That holds
  whether the caller is in the same process, another process or another machine.
- **Core is thread-safe.** Any number of callers, on any threads or in any
  processes, can use it at once. None of them can corrupt it or see a
  half-finished change.

## Inside and outside

| Inside Core | Outside Core |
| --- | --- |
| `CoreRuntime` and the services it composes: LibraryServices, the Library, Catalog, the metadata API, the caches, the storage manager, the database driver and the job manager | Every surface: the terminal, the CLI, the web surfaces, the Tkinter GUI and remote HTTP clients |
| Threads Core starts: HTTP request threads, event delivery, and jobs on the in-process (`serial`) backend | Job workers in other processes |
| | Plugins and Providers, even when loaded into Core's process (see question 1) |
| | Scripts, examples and other programs |

Tests may reach inside Core to test it. Offline tools are question 2.

## Rules

1. **Outside code holds a Core client, never a Core object.** Locally that would
   be an adapter that exposes only the client protocol. Remotely it's the HTTP
   client, under the [transport permissions](transport_permissions.md).
2. **Outside code doesn't open the catalogue, the caches or the database,** and
   that includes job workers. It asks Core. The one exception, for now, is file
   contents: a worker may read or write a Store's files directly, through a handle
   Core issues for those files.
3. **Writes happen inside Core.** A worker that finds changes returns them as data:
   a plan, observations or a result. Core applies them. The ingest metadata dry
   run and apply step already work this way.
4. **Writes are named operations,** such as "attach this file to this Item", not
   generic row edits. The generic row commands stay as an admin tool, behind admin
   authority.
5. **Long operations run as Core jobs** that commit in bounded steps, so no
   caller waits behind a whole import.
6. **Core reports progress as events.** Outside code subscribes rather than
   polling.
7. **One Core owns a catalogue at a time.** A running Core stops a second one
   from starting, on SQLite and PostgreSQL alike. Other processes connect to the
   running Core.
8. **Inside Core, code follows Core's locking rules.** Internal code may touch data
   structures directly, but there is no back door that skips the locks.

## Decided

On **2026-11-30**:

1. **Workers don't open the catalogue.** They take their inputs from Core and hand
   their results back, and Core writes them. A worker gets a Core client only if
   it must ask something mid-run.
2. **File contents, tentatively.** A worker may read or write a Store's file
   contents directly, through a handle Core issues for named files. This is an
   efficiency compromise: sending large files through Core would be slow. Core
   still decides which files are touched and keeps all the records. To be
   revisited.
3. **One Core per catalogue.** A running Core stops a second one from starting,
   on SQLite and on PostgreSQL. One owner is much easier to reason about, so
   several Cores on one PostgreSQL catalogue are not planned.

## What thread-safe means here

- Any entry point can be called from any thread, and from other processes through
  a client, at the same time.
- Writes run one at a time, in bounded units. SQLite allows only one writer
  anyway, and the write lock is never held for a whole import.
- Reads don't wait for writes. They see the catalogue as of the last committed
  write, never a half-applied one.
- Core's own threads follow the same rules.

Today Core is thread-safe by doing one thing at a time. One re-entrant lock
serializes every command and almost every query, and only job waits and results
skip it (see [job waiting](../jobs/core-wait-dispatch.md)). That is safe, but a
long command blocks everything else until it finishes.

## What we take from VLC

VLC's architecture is a good model for most of this. It is a long-lived core that
several front ends drive at once. Its media library, an SQLite catalogue filled
in the background, has already hit the problem we are designing around.

**What we take:**
- **A core with one public API.** VLC keeps its internals (libvlccore) behind
  libvlc, the one API that every front end and embedding program uses. That is
  Core and its client protocol.
- **Front ends attach to one running core,** and several can run at once: the
  Qt GUI, the web interface and the remote-control interfaces all drive the
  same player. Here that is one Core, with the terminal, the web surfaces and the
  GUI attached together.
- **One instance.** In VLC's single-instance mode, a second launch hands its
  request to the running VLC and exits. That is CB-05: a second Core is refused,
  and its caller connects to the first.
- **Plugins chosen by what they can do,** with a priority score when several can.
  The Provider work in #237–#239 already has this shape.
- **Threads owned by the core,** with defined hand-offs between stages. Here
  those are Core-owned jobs.

**The warning:** VLC's media library found that heavy background writes during
indexing delayed the reads its interface needed. The fix was to give the
interface's get and list requests priority over the indexer's writes
([vlc!207](https://code.videolan.org/videolan/vlc/-/merge_requests/207)). Ingest
running while someone browses will hit the same thing. That is why writes go in
bounded steps and why reads that don't wait (CB-06) are part of the plan.

**What we don't take:**
- **Plugins in the core's process with full access to its internals.** In VLC a
  faulty demuxer takes the whole player down, and file parsers are where most of
  its security bugs have been. LiuXin also parses untrusted archive files, which is
  why its readers run in worker processes. Plugins should get a restricted client
  even when they are loaded into Core's process; that is the proposed answer to
  question 1.
- **Untyped shared state wired together with callbacks.** VLC's objects carry
  string-named variables with callbacks attached. That is hard to follow and
  prone to lock-ordering bugs. Core keeps named operations and typed events.
- **A single instance that only forwards "open these files",** over a different
  channel on each platform. Clients of a running Core need the whole client
  protocol, over one transport.

## Where main stands

As of 2026-11-30:

| Area | Today on `main` | What changes |
| --- | --- | --- |
| Local clients | `core_client(runtime=...)` returns the `CoreRuntime` itself, so whoever holds it can reach Core's internals. CORE-05 left this open. | A restricted local adapter. **Done 2026-12-01:** it returns a `LocalCoreClient` (see the [refactor plan](refactor-plan-2026-12-01.md)) |
| Who owns a catalogue | Each terminal or CLI session that opens a database builds its own Core over it (`SurfaceCoreSession.enclose_legacy_database`). Two sessions mean two Cores and two caches, and nothing stops this. | One owning Core; a second can't start, and other processes connect to the first |
| Job workers | Scans, imports, backups and Provider jobs ask Core to [read and write for them](worker-batches-and-lifecycle.md). Squashfs publishing, web ingest and the long storage operations open the catalogue in the worker process and write to it. The ingest metadata dry run opens it to read. The owning Core's cache sees those writes only when it next catches up from the [change log](../databases/change-log.md). | Workers get inputs from Core, return results, and Core writes them |
| CLI | The CLI's storage audit and ingest-run commands open `LibraryServices` directly; the audit also writes Store and file registrations. | Both go through Core |
| Generic writes | The web read-write surface writes through `admin.row.create/update/delete` in 7 places. There is no named operation to attach a file to an Item; #234's apply step updates the `files` row itself. | Named operations |
| Long operations | Some still run inside one command that holds the lock; [CORE-02](next_tasks.md) lists the rest. #234's apply step is one. That's why the metadata stream's loop (#235) lives in the terminal. | Core write jobs |
| Concurrency | One command lock | Snapshot reads and bounded writes |
| Events | In-process `subscribe` exists. Remote delivery with gap recovery is in the #226 stack. | Progress events from long jobs |

The open #226 and #237–#239 stack changes several of these parts of Core: the
native metadata API, durable workflows, event delivery and scoped plugin
clients. This doc describes `main` and should be checked again once that stack
lands.

## Proposed work, in order

- **CB-01, Core write jobs with progress.** Long writes run on a Core thread,
  commit book by book or batch by batch, release the lock in between, and publish
  progress events. The first users would be the ingest metadata apply step and
  stream; this also covers CORE-02's remaining long operations.
- **CB-02, named operations for generic writes.** Start with attaching a file to an
  Item, then the web surface's `admin.row` writes.
- **CB-03, workers stop opening the catalogue.** Done for `sync store`,
  `ingest disk`, remote HTML ingest, backups and Provider jobs. Next are squashfs
  publishing, web ingest, metadata planning and the long storage operations.
  Each returns what it found, and Core applies it through a CB-01 job. The ingest
  metadata dry run changes too. Its worker would read the files and return their
  facts, and Core would do the name matching and planning. That fits Work
  matching moving out of ingest.
- **CB-04, a restricted local client.** This closes CORE-05. Surfaces, the CLI and
  plugins get the adapter instead of `CoreRuntime`.
- **CB-05, one Core per catalogue.** Core holds a lock for as long as its process
  runs. For SQLite that's an operating-system file lock beside the catalogue; for
  PostgreSQL, a session-level advisory lock. Both are released if the process
  dies, so a crash leaves no stale lock. A second Core refuses to start and says
  which process holds the catalogue. Inside the owning process, Core's own
  threads reuse the owner rather than taking the lock again.
  - Connect-or-start comes next: the terminal and CLI find the running Core and
    use it. Until then, a second session on the same catalogue is refused.
  - This depends on CB-03. Today's workers open the catalogue and would be
    refused, so the lock is enforced once they've moved, or with a temporary
    allowance for workers Core itself started.
- **CB-06, reads that don't wait.** Serve read queries from a committed snapshot
  while a write job runs. This needs a cache design that lets readers continue
  during a catch-up. VLC's media library needed the same thing (see
  [What we take from VLC](#what-we-take-from-vlc)).
- **CB-07, boundary checks.** An import rule that stops surfaces, workers and
  plugins importing LibraryServices, the database or the caches, added to the
  [layer-direction ratchet](../architectural_reviews/layer-direction-ratchet.md).

## Ownership implementation update (2026-12-24)

CB-05 and automatic local connect-or-start are implemented; see
[ownership and hosting](ownership-and-hosting.md). CB-03 currently uses private
worker connections issued and fenced by the owner, with database units serialized
through Core and cache/Store publication before the next client. It does not yet
replace every worker database operation with a returned-facts protocol. CB-06's
nonblocking read snapshots remain separate work. One-shot initialisation and
legacy offline helpers take the same exclusion guard.

## Questions to settle

1. **Plugins and Providers.** Are they outside Core even when loaded into its
   process, so they only ever get a scoped client? Proposed answer: yes, for the
   reasons in [What we take from VLC](#what-we-take-from-vlc).
2. **Offline tools.** Should restore, upgrade and recovery tools take the same
   ownership lock, and so run only when no Core is running? Or should they always
   go through a Core in a [maintenance mode](../databases/maintenance-modes.md)?
3. **Thread-safe.** Is "one writer at a time in bounded steps, and reads never
   wait" the target? Or should writes run in parallel where PostgreSQL allows it?

## What this changes in other docs

Decision 1 replaces a narrower rule in two places: the
[caches review](../architectural_reviews/caches-review-2026-11-26.md) and the
[embedded metadata](../ingest/embedded-metadata.md) doc. Both say that writes stay
in the process that owns the cache and that workers only read. Now workers don't
open the catalogue at all. Those docs change when CB-03 changes the workers.
CORE-05's open question is settled by rule 1, in favour of a restricted local
adapter.

Return to [Core](README.md).

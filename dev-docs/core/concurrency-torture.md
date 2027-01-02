# Core concurrency torture suite

This is a correctness acceptance lane for the multi-client Core target. It is
intentionally separate from the existing population/latency/soak lane in
`scripts/run_core_long_tests.py`. A failing cell is evidence, not an expected
failure to hide with `xfail`.

## Run it

Use the host's Python 3.14 environment and installed plugin SDK:

```sh
python scripts/run_core_torture_tests.py --artifacts /tmp/core-torture-smoke
python scripts/run_core_torture_tests.py --profile stress --seeds 0 1 2 \
  --backend all --cache all --timeout 1800 --artifacts /tmp/core-torture-stress
```

The artifact directory must be new. Smoke uses four clients and three rounds;
stress uses twelve clients and twenty-five rounds. `--clients`, `--rounds`, and
`--seeds` override these. Inputs and small scheduling delays are seeded; OS
scheduling is not reproducible from a seed alone.

The default matrix uses SQLite, schema-backed caching, local and HTTP clients,
and both topologies. `--backend`, `--cache`, `--transport`, and `--topology` select
individual cells or `all`. `--scope contention`, `metadata`, `lifecycle`, `crash` or
`sync` runs only the chosen group for focused follow-up, as does `gaps`; the default runs all six. The backends are
SQLite, SQLite/APSW and PostgreSQL. PostgreSQL, and therefore `--backend all`, needs
`LIUXIN_TEST_POSTGRES_URL` for a role which may create databases: each test gets a
private one with a random name, and only those are dropped. A missing driver or server
fails rather than silently reducing coverage.

Each cell has a separate child process and a hard deadline (`--timeout`, default
300 seconds, including fixture setup). Pytest emits thread dumps for a long test;
the parent kills a child that exceeds its deadline. On POSIX it kills the child's
process group. Windows currently kills the immediate child only. A passing cell
must execute tests, exit successfully, and contain no skipped, failed, or errored
tests. Any failed cell makes the runner exit nonzero; later cells still run.

Artifacts include a JSON summary, per-cell stdout/stderr and JUnit XML, source
hashes, and failing-test catalogues retained under each cell's work directory.
The repository's pytest retention policy may remove passing-test catalogues.
Tests use disposable catalogue copies and loopback servers, never a user's
library. Direct pytest invocation skips the storms unless `LIUXIN_CORE_TORTURE=1`;
use the runner to get the hard deadline and retained evidence.

## Watching the locks

Core's lock is what makes one connection safe for every thread. A statement which runs
without it hardly ever does visible harm, so no storm can be relied on to find it. Instead,
every test in `tests/core` watches each statement, and fails if Core ran one on the shared
connection without the lock, or changed anything without it on a connection of its own. See
`tests/support/core_lock_watch.py`. Statements which a test runs by itself don't count.

Every torture cell also watches in which order Core's locks are taken. It fails if two of them
are taken in both orders, and not always by somebody who had Core's lock first. Two threads
could then wait for each other for ever, even if they didn't this time. See
`tests/support/core_lock_order.py`, which the runner loads before LiuXin. Opening and closing a
library don't count, as nobody else has it then.

## Invariants

- Many clients observe the same Work revision and submit atomic Work-plus-Tag
  batches. Exactly one wins each round; losers must report a revision conflict,
  with no stray Tags. Every client must then see the winning state.
- Simultaneous deliveries of one command ID produce exactly one record. Reusing
  that ID with different input must fail without a second effect. Durable outcome
  queries and a new runtime must recover the same result.
- Successful creates race batches that fail on their second operation. Failed
  batches and their replays leave no records, and cannot roll back another
  client's successful transaction.
- A read-only HTTP deployment must return structured permission denials when
  clients try to execute or replay a writer's command. A 503 is an availability
  failure of this stronger acceptance target, not an authorization bypass.
- A real write is held inside its transaction while shutdown starts. Shutdown
  must wait for it, new work must be rejected, and a fresh connection/runtime
  must find its committed receipt without duplicating the effect.
- Two Works always change in one batch while clients read them. No reader may see them
  disagree, see an older value than it saw before, or miss a write which was already
  acknowledged when it asked.
- An administrator adds custom fields, changing the schema, while other clients read
  and write.
- Clients send a command and drop the connection. Repeating its ID gives one effect.
- More callers than the listener serves insist until they succeed. Every refusal says
  `capacity_exhausted` and has no effect.
- After closure, SQLite integrity and foreign-key checks must pass.

The runner also includes the existing job-wait, durable-storage-audit, service
lifecycle, event-delivery, and resource-bound tests. Those provide deterministic
cancellation, lease/ownership, blocked-wait, observer-overflow, admission limits,
and shutdown interleavings;
the new catalogue storms complement them.

## Racing metadata edits

`--scope metadata` runs `test_metadata_races.py`, on every backend, over local and HTTP
clients, with one seed in CI. `--cache all` adds a Core without a cache and the numpy one.

**One order explains everything.** Clients make random edits to a few hot records, of every
kind Core records: Works and the levels below them, credits, Tags, Series, vocabulary trees,
merges, custom fields, preferences, batches and the older `catalog.*` and item routes. They
read while others write, and the cache is reloaded meanwhile. Then `tests/support/core_replay.py`
runs the same commands alone, on a fresh copy, in the order the catalogue recorded them:

- every answer and refusal must be the same;
- every read must match a moment between when it was asked and when it was answered;
- an edit token which was accepted must stand for what the record still said;
- both catalogues must end with the same rows, apart from times and random names;
- a refusal must be one that another client's edit explains, not an internal error.

`--readers` gives the library both [reader processes](reads-without-waiting.md#the-readers), in
`contention` and `metadata`, on any of the databases. Clients then browse and search more, and the replay
judges the readers' answers like any others.

So a stale cache, a torn read, a lost update or half a batch fails, without a rule written
for each. To see it work, replace `CoreRuntime._command_lock` with a `nullcontext()`.

**Beside clients:**

- Code which shares the library in process, without Core's lock, reads and writes it.
- An import adds books while editors rename and delete the authors, Tags and Series it uses,
  delete its books and change where covers go. Every book is added once, whole.
- Everyone promotes the same online record, and someone deletes the result. One Work is made.

After each of these, a new Core which has remembered nothing must give the same answers.

What it found is in the
[findings](../architectural_reviews/metadata-races-2026-12-29.md).

## Crash recovery

`--scope crash` runs `test_core_crash_recovery.py`. The owner is a separate process with
its own HTTP server and durable worker. `tests/support/core_crash.py` stops it at a named
step, the parent looks at the catalogue through its own connection, and then kills it.
The next owner must finish the job, and the result is compared with a run which was never
interrupted: every row on SQLite, and every book, link and row count on PostgreSQL, whose
sequences keep the gaps a rollback leaves.

- The kill points are: before delivery, before delivery is acknowledged, before a book is
  submitted, inside a half-written book, before its receipt, before and after the real
  commit, before the worker hears back, inside a half-written report, and before and
  after the job is marked finished.
- Before the commit there is no trace of the book or its receipt; after it there are both.
  A receipt is never rewritten. The dead worker's claim is refused when it comes back.
- A job which keeps killing its owner stops after four attempts and waits for a person.
- A report which cannot be written neither undoes nor repeats a book.
- Two worker processes and many threads submit the same books under one live claim: each
  goes in once and every caller hears the same answer. Nine kinds of wrong claim or
  changed content are refused.
- Five processes race to replace a dead owner; one wins.
- An owner is killed at random moments while clients write and an import runs. Every
  acknowledged write survives; every other one either happened once or did not happen, and
  its ID says which.
- Clients start, watch and cancel imports of the same files together. Only whole books
  remain, and one later run supplies exactly the rest.

`--scope sync` runs `test_store_sync_crash_recovery.py`, which does the same for
`sync store`, over a real folder and over a real local web server read by the native HTML
crawler. The owner is killed before a
batch is sent, half-way through its files, before its receipt, around the commit, before
the worker hears back and after the job is finished. It is also killed at random moments of
a 400-file sync while clients browse. Whole batches remain each time, and the next owner
finishes with every file recorded once. Two syncs of one Store and an import also run
together. The same scope kills the owner during folder imports with managed copies and
during saved backups and squashfs publishing, at each step they ask of it. PostgreSQL covers the folder only, as remote Stores need SQLite's `files` table.

A test ends a dead worker's lease by editing the ledger, in place of waiting a minute.
Killing a process does not test power loss.

On PostgreSQL the `crash` scope also runs Core's other `test_*_postgres_live.py` files.

## Interfering in the gaps

A job lets go of Core's lock while it copies or checks a file, and between its steps. A storm
only hits such a gap by luck. `--scope gaps` runs `test_gap_torture.py`, where somebody does one
thing in one chosen gap of one job.

- **Fifteen kinds of job:** checking, copying and bringing back files, making backups, emptying
  a Store, reconciling, auditing, registering, syncing and importing folders, downloading a
  website, planning a metadata import, and backing up files and the database.
- **Thirteen things to do meanwhile:** add the same file, check, remove or forget it, spoil it or
  delete it from the disk, reopen, remove, rename or lock a Store, edit metadata, cancel the job
  or take its claim away. Closing Core is a test of its own.
- **Nobody may have to wait** for the job in a gap, and nothing they ask for may fail.
- **Then the catalogue and the files have to agree:** every copy recorded as good is there and
  whole, no good copy is called missing or damaged, no file lacks a record unless the job was
  stopped or the file given up, and no file lost its last good copy. The cache must know all of
  it.
- **Asking again has to finish the job,** unless what it was about is gone. A backup which was
  finished but not recorded is not overwritten; asking for it again says so.
- **A storm** at the end does all of it at once, with a real worker.

One gap for each pair, chosen by the seed, makes about 240 tests and takes some ten minutes.
With 130 rounds or more every gap is used, about 2,300 tests. PostgreSQL takes 20 seconds to
open a library, so there each job meets two of the thirteen.

`GAPS` lists how many gaps each job has. A test fails if a job has fewer, because it then holds
everybody up for longer than it did.

## Required check

The `Core Concurrency Torture` job in the
[Tests workflow](../../.github/workflows/tests-on-push.yml) runs on every push and
pull request, once per scope, and `Tests Passed` requires all six. It covers both
topologies on SQLite, SQLite/APSW and PostgreSQL, over local and HTTP clients, with eight
clients and four rounds. Its logs, JUnit files and failing
catalogues are uploaded even when it fails.

Elsewhere these tests skip themselves, so the full suite does not run them twice.

## What the topologies mean

`shared` gives every client its own adapter to one Core and database connection.
`independent` first checks that a second Core over the same catalogue is refused,
then gives clients separate adapters, or separate HTTP listeners, on the owner. See
[ownership and hosting](ownership-and-hosting.md). Neither uses separate processes; the
crash scope and `test_core_ownership.py` do.

HTTP tokens identify deployment roles, not individual people. This suite checks
authority separation; it does not establish per-user identity, record ownership,
tenant isolation or auditing. Passing shared cells do not establish parallel write
throughput either: ordinary dispatch uses one command lock.

## Response capacity

Under load, concurrent permission denials used to return HTTP 503, even with four
clients: each reply reserved 24 MiB of a shared 64 MiB budget, so a third overlapping
reply was refused however small it was. Replies are now encoded into a bounded
temporary file before their headers are sent, and reserve only the memory they use.
The wire format and the 8 MiB response limit are unchanged.

The listener serves twelve application requests at once over sixteen connections, and
does not queue the rest. Exceeding either limit returns a structured 503
`capacity_exhausted` with `Retry-After`: nothing ran, so repeat the same command ID. A result over the wire limits returns `response_limit` with its
`command_id`, because the command may have committed.

## Progress and shutdown

The runner's lifecycle group includes `test_shared_core_progress.py`: job waiters during
shutdown, abandoned HTTP waits, more callers than dispatch slots, slow providers and Stores,
nested calls while draining, and worker publication.

## Not covered yet

Native Windows, long-duration fairness and resource growth, and power-loss recovery.

Keep the existing large-catalogue load and soak suite for capacity and latency
measurements.

Return to [Core](README.md).

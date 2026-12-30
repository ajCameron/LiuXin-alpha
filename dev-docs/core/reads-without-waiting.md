# Reads that don't wait

**Agreed 2026-12-30.** This is CB-06 of the [Core boundary](core-boundary.md). [Steps](#steps)
says what is built. The numbers are from a prototype which was thrown away.

## The design

Core keeps its one owner and its one lock for writes. Beside it, Core runs one or two **reader
processes**. Each has its own read-only connection and cache, and answers questions about the
catalogue. Nobody who browses or searches then waits for an import, an edit or someone else's
search.

If a reader isn't there, the owner answers as it does today. So readers can only make Core
faster: without them it is slower, and never wrong.

**Decided on 2026-12-30:**

1. **An open SQLite library uses a write-ahead log.** While it is open there are two more files
   beside it. On a clean close it goes back to one file.
2. **Core runs the extra processes by default** for a library on a local disk, once the last step
   below is done. Until then it is a setting, and off.

**Core may move to Rust or Go one day.** For now the aim is a correct Python version which can be
tested. The torture tests talk to Core through its clients, so they can judge another version too.

## Why

Of Core's 152 queries, 147 hold the lock which every command holds. So a page of 50 books, which
takes under 0.1 s, waits for whatever came first:

| Holding the lock, 100,000 books | For |
| --- | --- |
| A search, once warm | 0.5 s |
| The first search | 3.4 s |
| Works containing some text | 0.8 s |
| `storage.repair.plan` for 10,000 files, 10,000 books | 31 s |

At a million books a search takes about 6 s.

## What was measured

A client asks for pages while another is busy. 100,000 books, two processors, Python 3.14,
SQLite with a write-ahead log. Typical time for a page, in ms:

| The other client | Today | A thread with its own connection | A process |
| --- | --- | --- | --- |
| nothing | 65 | 43 | 37 |
| finds works containing some text | 811 | 92 | 37 |
| searches, nothing remembered | 412 | **795** | 43 |
| edits a title, again and again | 79 | 166 | 38 |
| makes 100 edits in one command | 127 | 111 | 39 |

- **The lock is not the only thing in the way.** Every transaction, even a read-only one, also
  takes a lock of the `Database` object. Reading outside Core's lock alone gained nothing.
- **Threads are not enough.** Python runs one thread at a time, so a page got slower beside a
  search, not faster.
- **A process is hardly affected by anything.** 95 of 100 pages took no more than 51 ms.

The readers had no cache, and only said that they were done; sending 50 books back will add a
little. PostgreSQL and Windows were not measured.

### Why SQLite needs the write-ahead log

With SQLite's usual journal, nobody can commit while anyone reads. An editor changes titles while
another process reads for about 2 s at a time:

| Journal | An edit, typically | At worst |
| --- | --- | --- |
| Usual, nobody reading | 36 ms | 61 ms |
| Usual, beside the reader | **2,074 ms** | 2,590 ms |
| Write-ahead, beside the reader | 35 ms | 82 ms |

With the usual journal, two connections in one process also stopped each other for 5 s at a time,
and some edits failed with "database is locked". PostgreSQL has no such problem.

## How it works

1. **The owner receives every request,** as now. It checks permissions and the payload, and
   hands a catalogue read to a reader. Clients see no difference.
2. **The reader opens a snapshot,** brings its cache up to date from the
   [change log](../databases/change-log.md) inside it, and answers from that. Looking for changes
   takes 0.3 ms.
3. **The owner passes the answer on.**

**What a client may rely on.** The snapshot begins after the request arrives. So a read sees every
write which was acknowledged before it was asked, whoever made it, and never half of one. That is
what the torture tests require today.

**Which queries move.** About 70: `browse`, `catalog`, `schema`, `tree`, `rows`, `relations`,
`custom-fields`, `search.global` and most of `metadata`. A route must be declared to be a
catalogue read; anything else stays. These stay with the owner:

- what asks a Store, a Provider, a job or a plugin;
- `invoke`, which can call anything;
- any read inside a command, which must see its own changes.

**Two readers,** since each does one thing at a time: one for quick pages, one for searches.
Either starts when it is first needed. A reader opened 100,000 books in 0.9 s and a million in
2 s, and took 85 MB. A search keeps copies of what it looks at, so that memory moves from the owner
to the search reader. If the owner has to search as well, both have copies.

**When things go wrong:**

| What happens | Then |
| --- | --- |
| A reader dies or is stuck | The owner answers that request, and starts another reader. |
| Readers keep dying | The owner answers everything, and `health` says so. |
| The schema changes | Readers are replaced. |
| The owner dies | Its readers see their pipe close, and exit. A new owner can start. |
| Core shuts down | Readers finish or are stopped before the catalogue is released. |

A reader's connection cannot write. Readers get their connections from the owner, as
[workers do](ownership-and-hosting.md#ownership-and-connections), so they do not weaken the rule of
one owner.

## The write-ahead log

- **On before Core's first command, and off when it closes.** A closed library is one file, as
  now, and one which was only browsed hasn't changed at all. After a crash the extra files (`-wal` and `-shm`) belong to the library, and must be kept
  with it until it is next opened. The same is true of today's journal.
- **As safe as today.** SQLite's `synchronous` setting stays at `FULL`, so a finished write
  survives a power cut as before.
- **Not on a network drive.** Write-ahead logging needs shared memory, which these don't have.
  There, and wherever turning it on fails, Core works as it does today. SQLite can't always tell,
  so there is a setting.
- **It may not grow without end.** A long read stops SQLite from tidying the log, so a reader's
  snapshot has a time limit.
- **The cache has to change first.** Today it forgets what it read in a snapshot when there is a
  write-ahead log. With the log on, a client got through 19 searches in 8 s, where it had managed
  124. A cache which has caught up inside the snapshot can keep its answers.

## Steps

Each is a pull request which is useful alone and can be undone. The first two are built.

1. **[Write-ahead log](../databases/write-ahead-log.md).** *Built 2026-12-30.* On before the first
   command, off at close, with the setting; the cache keeps its answers.
2. **[One reader, for `browse` only](#the-first-reader).** *Built 2026-12-30.* Behind a setting,
   off. This has all the difficult parts: starting, falling back, dying and shutting down.
3. **The other catalogue reads,** and the second reader.
4. **On by default,** after the checks below.

Separately:

- `storage.repair.plan` and `storage.store.evacuate.plan` should do their counting outside the lock,
  as `storage.status` does.
- `database.summary` had not finished after two minutes in a library of 10,000 books, holding the lock. It
  counts the view `duplicate_candidates`, which compares every book with every other. The
  terminal's `summary` command does too. They should count tables only.

## The first reader

Turn it on with `settings reader_processes 1` in the terminal, and open the library again.

The query `health` then has a `reader` part: its state, how many answers it gave, how many it left to Core and
why. It answers `browse.categories`, `browse.category.items`, `browse.works` and `browse.work`.

A page of 50 from 100,000 books, no cache, two processors. Typical time and the slowest but one of 20, in ms:

| Meanwhile | Without | With |
| --- | --- | --- |
| nothing | 49, 53 | 29, 32 |
| a search for a word anywhere | **9,403**, 10,085 | 28, 30 |
| a search by tag and title | 1,048, 1,334 | 29, 35 |
| one new book after another | 68, 97 | 28, 39 |

Adding a book took 15 ms without and 14 ms with. The reader took 0.5 s to start, and 78 MB.

- `core/reader_process.py` is the process. It uses the same `browse` functions as Core. For each
  request the driver's main connection is replaced by the snapshot's, so that everything comes
  from one version. If anything still reads elsewhere, the request is refused and Core answers.
- `core/catalogue_reader.py` is Core's side: starting, asking and giving up.
- A route says that a reader may answer with `by_reader=True`. A plugin which replaces the route
  doesn't, so its own version is used.
- **Core answers by itself** while the reader starts, for every mistake in a request, inside a
  command or an open transaction, and for a program with a read source of its own.
- **Nothing before the reader may wait for a lock.** Even `services.read_source` takes the
  database's, and with that in the way a page waited 9 s for a search after all.
- It has no cache yet. `browse` doesn't need one.
- There is none for PostgreSQL, a network drive, or a library which may not have a write-ahead log.

`tests/core/test_catalogue_reader.py` kills, stops and outdates it.
`scripts/run_core_torture_tests.py --readers` has the replay judge its answers.

## Done when

- At 100,000 books, 95 of 100 pages take under 100 ms beside each of: a search, a text scan, an
  import and a repair plan. Edits are no slower than now.
- The [torture suite](concurrency-torture.md) passes with readers on, on SQLite, SQLite/APSW and
  PostgreSQL. The one-at-a-time replay must explain every answer that a reader gives.
- Killing a reader during a request loses no request. Killing the owner leaves no reader behind.
- After a clean close there is one file. The log stays bounded during a long import.
- The end-to-end run passes on Windows with readers on.

## What was considered instead

- **Reads without the lock, in threads.** Measured above.
- **Python without its global lock.** It would make threads enough, but every extension LiuXin
  uses would have to support it. Worth another look later; the rules above would stay.
- **A cache which keeps old versions for readers.** It removes the wait for the cache, not for
  Python, and it is the hardest to get right.
- **Several writers.** SQLite allows one. On PostgreSQL it would give up the one order which the
  torture tests check everything against.

Return to [Core](README.md).

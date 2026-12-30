# Reads that don't wait

**Agreed 2026-12-30.** This is CB-06 of the [Core boundary](core-boundary.md). [Steps](#steps)
says what is built, and [The readers](#the-readers) how it works today. The measurements before
that section are from a prototype which was thrown away.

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

**Which queries move.** 72 of 152: `browse`, `catalog`, `schema`, `tree`, `rows`, `relations`,
`custom-fields`, `search.global`, most of `metadata`, `database.summary` and
`maintenance.duplicates.find`. A route must be declared to be a catalogue read; anything else
stays. These stay with the owner:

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

Each is a pull request which is useful alone and can be undone. The first three are built.

1. **[Write-ahead log](../databases/write-ahead-log.md).** *Built 2026-12-30.* On before the first
   command, off at close, with the setting; the cache keeps its answers.
2. **One reader, for `browse` only.** *Built 2026-12-30.* Behind a setting, off. This has all the
   difficult parts: starting, falling back, dying and shutting down.
3. **[The other catalogue reads, and the second reader](#the-readers).** *Built 2026-12-30.* Still
   off.
4. **On by default,** after the checks below.

Separately:

- `storage.repair.plan` and `storage.store.evacuate.plan` should do their counting outside the lock,
  as `storage.status` does.
- `search.global` fails unless it is told which tables to search. It can't read those without IDs,
  such as the lists of link types. It was found while comparing answers, and is no different
  with readers.

## The readers

Turn them on in the terminal, and open the library again:

| Setting | Beside Core |
| --- | --- |
| `settings reader_processes 0` | Nothing. This is the default. |
| `settings reader_processes 1` | One process for **pages**: whatever is quick. Core searches by itself. |
| `settings reader_processes 2` | Another as well, for **searches**: whatever looks through a whole table. |

There are two because each does one thing at a time, and nobody who turns a page should wait for
somebody else's search. `browse.works` and `rows.query` count as searches when they are asked to
find some text.

The query `health` has a `readers` part. For each it gives the state, how many answers it gave,
how many it left to Core, and why.

### What they gain

100,000 books, the `schema_backed` cache, two processors. Typical time in ms:

| What is asked | Meanwhile | Without | With both |
| --- | --- | --- | --- |
| A page of 50 | nothing | 47 | 44 |
| | a search by tag and title | 79 | 46 |
| | a search for a word anywhere | **455** | 57 |
| Ten Works in full | nothing | 145 | 155 |
| | a search by tag and title | 379 | 151 |
| | a search for a word anywhere | **610** | 184 |
| A new book | nothing | 49 | 37 |
| | a search by tag and title | 110 | 41 |
| | a search for a word anywhere | **445** | 36 |

Without any cache a search for a word takes 9 to 19 s, and a page beside it took as long. With the
readers it takes about 40 ms.

**Memory** moves from Core to the search reader: Core 130 MB, pages 104 MB and searches 567 MB,
where one Core had 641 MB. Both were ready after 3 s.

### How they work

- [`core/reader_process.py`](../../src/LiuXin_alpha/core/reader_process.py) is the process. It
  collects the routes which are declared for it, and calls the same functions as Core does.
- **Everything comes from the request's own snapshot.** While a request runs, the snapshot's
  connection stands in for the driver's main one. Whatever opens another gets the same one lent,
  and whatever wants a snapshot joins this one. If the real main connection is used all the
  same, the answer is thrown away and Core answers.
- **Nothing is remembered from an older version.** The cache
  [catches up](../caches/change-log-catch-up-2026-11-26.md#who-calls-it) inside the snapshot. A
  Catalog and the other services are made anew after every commit, since they remember things
  such as custom fields. New or changed tables need a new process.
- [`core/catalogue_reader.py`](../../src/LiuXin_alpha/core/catalogue_reader.py) is Core's side:
  starting, asking and giving up. A page may take 60 s and a search 10 minutes.
- **Core answers by itself** while a reader starts, for every mistake in a request, inside a
  command or an open transaction, and for a program with a read source of its own.
- **Nothing before the reader may wait for a lock.** Even `services.read_source` takes the
  database's, and with that in the way a page waited 9 s for a search after all.
- Readers have a cache if their Core has one, always `schema_backed`. An answer's `source`,
  `consistency` and `generation` describe the reader's.
- There are none for PostgreSQL, a network drive, or a library which may not have a write-ahead
  log.

### Adding a query

Register it with `by_reader="pages"`, or `"searches"` if it may take more than a moment. Do that
only if it reads the catalogue and nothing else: no Stores, jobs, Providers, plugins or settings
of the running program. Then add a question for it to
[`tests/support/catalogue_questions.py`](../../tests/support/catalogue_questions.py); a test fails
until there is one. A plugin which replaces a route is always answered by Core.

### How they are tested

- `tests/core/test_catalogue_reader.py` compares every route's answer with Core's, each time just
  after a write. It also kills, stops and outdates the readers.
- `scripts/run_core_torture_tests.py --readers` has the replay judge what they answer while others
  edit. It has caught a reader which answered one version late, and one whose cache didn't
  always catch up.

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

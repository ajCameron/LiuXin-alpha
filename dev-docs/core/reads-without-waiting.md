# Reads that don't wait

**Agreed and built on 2026-12-30.** This is CB-06 of the [Core boundary](core-boundary.md). To see
how it works today, go to [The readers](#the-readers). What comes before is the design and the
reasons for it, with measurements from a prototype which was thrown away.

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
2. **Core runs the extra processes by default** for a library on a local disk. Since the last step
   it does, [once somebody has had to wait](#when-they-start).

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
little. PostgreSQL was [measured later](#on-postgresql); Windows was not.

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

Each was a pull request which is useful alone and can be undone. All are built.

1. **[Write-ahead log](../databases/write-ahead-log.md).** *Built 2026-12-30.* On before the first
   command, off at close, with the setting; the cache keeps its answers.
2. **One reader, for `browse` only.** *Built 2026-12-30.* Behind a setting, off. This has all the
   difficult parts: starting, falling back, dying and shutting down.
3. **[The other catalogue reads, and the second reader](#the-readers).** *Built 2026-12-30.*
4. **On by default.** *Built 2026-12-30,* after [the checks below](#was-it-worth-it).
5. **[Readers for PostgreSQL](#on-postgresql).** *Built 2026-12-31.*

Separately:

- `storage.repair.plan` and `storage.store.evacuate.plan` should do their counting outside the lock,
  as `storage.status` does.

## The readers

Nobody has to turn them on. The library setting `reader_processes` changes how many there are, from
the next opening:

| In the terminal | Beside Core |
| --- | --- |
| `settings reader_processes auto` | Both, [once somebody has had to wait](#when-they-start). This is the default. |
| `settings reader_processes off` | Nothing. |
| `settings reader_processes 1` | One process for **pages**: whatever is quick. Core searches by itself. |
| `settings reader_processes 2` | Another as well, for **searches**: whatever looks through a whole table. |

With `1` or `2` they start at the first question and stay.

There are two because each does one thing at a time, and nobody who turns a page should wait for
somebody else's search. `browse.works` and `rows.query` count as searches when they are asked to
find some text.

The query `health` has a `readers` part. For each it gives the state, how many answers it gave,
how many it left to Core, and why.

### When they start

On `auto`:

- **They start when somebody has waited 0.1 s for Core,** to read or to write. Whoever is alone
  with a library, and every short `liuxin` command, never has any.
- **Whoever is waiting to read gets the first answer there is,** from Core or from the new reader.
  So even the first wait is seconds, where a search of a million books takes a quarter of a minute.
- **They end after 10 minutes without a question,** and their memory goes back.
- **The one for searches needs room for its cache.** Searching copies about half the size of the
  library's file into it, and Core may hold as much already. So it starts only if as much memory is
  free as the file is large. On PostgreSQL the size of its tables counts. If not, Core searches, `health` says why, and pages still don't wait.
  Without a cache it needs little, and always starts.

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
- There are none for a SQLite library on a network drive, or one which may not have a write-ahead
  log.
- What differs between the two databases is in
  [`core/reader_snapshots.py`](../../src/LiuXin_alpha/core/reader_snapshots.py), and nowhere else:
  how to tell versions apart, how to notice new tables, and which connection to use.

### On PostgreSQL

Everything above holds there too: the same routes, settings and promises. These are different:

- **Each reader keeps one connection** and uses it for every request, since opening one takes
  longer than most reads. In `pg_stat_activity` it is called `liuxin-alpha reader`. So a library
  whose readers are running has two connections more. Between requests they are idle, with no
  transaction open.
- **A snapshot has a name there,** `pg_current_snapshot()`. The same name means that nobody has
  committed anything, so whatever is remembered is still right. After a new name the reader checks
  what the tables look like, which takes 4 ms.
- **They can't write.** The server refuses it for the whole session.
- **A lost connection needs a new reader.** Core answers the request which noticed.
- **A killed reader's search ends on the server too,** within about 2 s, or after 10 minutes if the
  server can't look out for that.
- **Passwords stay private.** The process is told how to connect through its pipe, so nothing
  shows up in a list of processes or in `health`. It never asks for one: a password which was
  typed into Core is in its environment, which its readers inherit.
- **They may start for somebody who is alone.** Core looks for jobs every two seconds, and holds
  its lock for about 0.15 s while it does so (0.03 s on SQLite). Whoever asks just then has waited
  long enough to start them.
- **A long search keeps old rows from being cleaned up** until it is done, as any long read does on
  PostgreSQL.

100,000 books on the same machine as the server, two processors, the `schema_backed` cache.
Pages of 50, typical and for 95 of 100, in ms:

| Meanwhile | Without | With both |
| --- | --- | --- |
| searches by tag and title | 205, 454 | 135, 229 |
| a search for a word anywhere | 462, 707 | 120, 189 |
| new books, 30 at a time | 309, 550 | 141, 195 |
| a repair plan, which took 75 s | not run | 154, 198 |

On `auto` they are as fast as with `2`. Without any cache a page takes 61 to 66 ms.

So nobody waits for anybody there either, but pages were slower than on SQLite: half of a page's
time was PostgreSQL sorting all titles. Since 2027-01-01 there is
[an index for that](browsing.md#on-postgresql), which the table above doesn't include.

### Adding a query

Register it with `by_reader="pages"`, or `"searches"` if it may take more than a moment. Do that
only if it reads the catalogue and nothing else: no Stores, jobs, Providers, plugins or settings
of the running program. Then add a question for it to
[`tests/support/catalogue_questions.py`](../../tests/support/catalogue_questions.py); a test fails
until there is one. A plugin which replaces a route is always answered by Core.

### How they are tested

- `tests/core/test_catalogue_reader.py` compares every route's answer with Core's, each time just
  after a write. It also kills, stops and outdates the readers. It does all of that on PostgreSQL
  too if `LIUXIN_TEST_POSTGRES_URL` names a server.
- `scripts/run_core_torture_tests.py --readers` has the replay judge what they answer while others
  edit. It has caught a reader which answered one version late, and one whose cache didn't
  always catch up.

## Was it worth it

What was asked of it before it became the default, and what was found on 2026-12-30.

**95 of 100 pages take under 100 ms** beside each of these. Two processors and 8 GB. Times in ms,
typical and for 95 of 100:

| Meanwhile | 100,000 books, `2`, cached | 100,000, `auto`, no cache | A million, `auto`, no cache | A million, `auto`, cached |
| --- | --- | --- | --- | --- |
| searches by tag and title | 46, 75 | 27, 29 | 53, 68 | 114, **200** |
| a search for a word anywhere | 45, 56 | 27, 31 | not run | 74, **134** |
| new books, one after another | 45, 50 | 27, 30 | 52, 59 | 70, 88 |
| a repair plan | 45, 51 | 32, 40 | not run | not run |

The two in bold are over. There Core's cache took 4.8 GB, there was no room for another, and Core
searched by itself on one of the two processors.

- **Edits are no slower.** See [What they gain](#what-they-gain).
- **The log stayed at 4 MB** while books were added without a pause and pages were read. A closed
  library is one file.
- **The torture suite passes with readers on,** on SQLite, SQLite/APSW and, since the next day,
  PostgreSQL.
- **Killing a reader loses no request,** and killing Core leaves no reader behind.
- **The end-to-end run has them on,** on Linux and Windows: `run_end_to_end.py --readers 2`.

Not measured: speed on Windows and macOS.

## What was considered instead

- **Reads without the lock, in threads.** Measured above.
- **Python without its global lock.** It would make threads enough, but every extension LiuXin
  uses would have to support it. Worth another look later; the rules above would stay.
- **A cache which keeps old versions for readers.** It removes the wait for the cache, not for
  Python, and it is the hardest to get right.
- **Several writers.** SQLite allows one. On PostgreSQL it would give up the one order which the
  torture tests check everything against.

Return to [Core](README.md).

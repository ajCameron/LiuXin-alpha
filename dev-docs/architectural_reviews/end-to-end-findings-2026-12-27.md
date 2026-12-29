# What the first end-to-end run found

Date: **2026-12-27**. Found by [`run_end_to_end.py`](../hacking/testing/end-to-end.md),
which was written to profile Core and to run every kind of job in sequence. Everything
below was present on `main` at `dc54982c`.

## Fixed with it (#267)

**Broken everywhere**

- A library could not be opened again after one web ingest, with a snapshot cache. The
  ingest's own records have text identities; the caches key rows by integers. Such tables
  are now read from the database.
- Starting an HTTP Store counted its files, which for a website means crawling it. Stores
  start with the library and with many jobs. `startup()` now only asks whether the site
  answers; `probe()` still counts.
- One offline Store stopped every audit, and catalogue upkeep.
- `database.vacuum` was offered, but no database implemented it.

**Slow, while holding Core's lock**

| What | Before | After |
| --- | --- | --- |
| `metadata.search`, 1,100 books | 7 s | 0.25 s |
| `browse.works`, 73 Works | 8 s | 0.17 s |
| Import with managed copies | 155 ms per file at 3,300 files, growing | 49 ms per file, measured at 1,100 |
| Start of any job | up to 2 s | at once |

They share a shape: work done for each row which grew with the catalogue or the schema. A
search checked the schema version for every link; a page of Works rebuilt the column map of
every table for every relation; each copy walked the whole destination Store to ask whether
it was writable. None shows at 50 books.

**Broken on Windows:** see [working on Windows](../hacking/windows.md).

## Decisions

Both made by the maintainer on 2026-12-27.

1. **Restoring a lost file puts it back in the Store it was lost from.** Until now repair,
   restore and recreate all refused, because the place was already recorded.
   Done: [how it works](../storage_and_backup/storage_api.md#putting-a-lost-copy-back).
2. **The metadata cache may be eventually consistent.** A bulk import need not bring it up
   to date after every book.
   It proved unnecessary: see
   [CACHE07](../caches/next_tasks.md#cache07-make-an-imports-cost-independent-of-the-librarys-size).

Also asked for: **a very large artificial library**, to profile against. The long-running
Core tests already build a million Works, but bare ones, without the authors, Items, Assets
and Replicas whose links are what costs.
[This one](../hacking/testing/end-to-end.md#a-very-large-library) has them.

## What the very large library found

Measured on two cores with 7 GB, with 60 books imported into each library.

| | 10,000 books | 100,000 books |
| --- | --- | --- |
| Open the library | 51 s → 9 s | out of memory → 61 s |
| Memory once open | 1.25 GB → 0.37 GB | out of memory → 2.9 GB |
| Import one book's metadata | 18.5 s → 0.10 s | → 0.12 s |

**Browsing**, done since: `browse.works`, the categories and `storage.files.list` read whole
tables to show one page, so a row budget refused them above 10,000 rows. The database now
picks the page ([how](../core/browsing.md)). A page of 50 Works takes 34 ms at 100,000 books,
and took 1 s at 2,000.

**Searching**, done since: `metadata.search` followed the links of every Work in Python, which
took 25 s at 100,000 books. It now [searches back from the matches](../caches/searching.md)
in about 0.6 s.

**Planning an import**, done since: this was listed as "the first match in a large library",
which was wrong. Building the match indexes takes about 3 s of it. The rest was paid by
every plan, not only the first: each job opens its own library, which decoded every stored
file's record twice, and then decoded every copy again to list one Store's files. The
database now answers those questions from plain columns. At 100,000 books:

| | Before | After |
| --- | --- | --- |
| Plan 50 new books, the first time | 34 s | 6 s |
| List a Store of 100,000 files, for each batch | 28 s | 0.6 s |
| Longest wait for a reader meanwhile | 15 s | about 1 s |

The same work found **a possible deadlock**. A plan job held a match index while it waited
for Core's lock, and a Core command holding that lock could want the same index. The index
is now never held while waiting ([rules](../catalog/catalog-matching-policy.md)).

A plan also started **a whole process for each EPUB without a cover**, to draw one with
PyQt5. That took about 0.1 s a book, and without PyQt5 it could never work, so it is now
tried only where PyQt5 is installed.

**Opening a library**, done since: rows stay in the database until something needs a whole
table. Opening 100,000 books went from 71 s and 2.9 GB to 4 s and 0.1 GB
([how](../caches/rows-on-demand.md)). Browsing one book takes 70 ms and exporting one 85 ms,
as they did from memory. A search copies only the columns that it looks at
([how](../caches/searching.md#what-a-search-copies)): the first takes about 3 s, later ones
0.5 s.

**Covers on an EPUB's first page** were lost, with only a log entry, when LiuXin's scratch
folder didn't exist yet. It is now made when needed. PNG covers found that way were also
labelled as JPEG.

**Starting a job** held Core's lock for 0.7 s at 100,000 books, and longer in a larger
library, to look through every storage record for old formats. Core has already done that
when it opens, and nothing else may write to the library meanwhile, so its jobs now rely on
it. They hold the lock for 0.03 s, whatever the library's size.

## What a million books found

Measured on 2026-12-28 with
[`profile_large_library.py`](../hacking/testing/end-to-end.md#side-by-side-up-to-a-million-books),
on 2 CPUs with 8 GB of memory. Times are medians.

| | 10,000 | 100,000 | 1,000,000 |
| --- | --- | --- | --- |
| Open the library | 3.4 s | 4.4 s | 28 s |
| The first search | 0.6 s | 4.4 s | 54 s |
| Search for a common word | 0.09 s | 0.6 s | 5.9 s |
| Search for an author | 0.04 s | 0.06 s | 0.4 s |
| Browse the first page | 49 ms | 47 ms | 79 ms |
| Browse Works with a Tag | 67 ms | 116 ms | 637 ms |
| Open a book | 16 ms | 17 ms | 35 ms |
| Change a title | 60 ms | 56 ms | 69 ms |
| Plan an import of 50 books | 3.8 s | 8.7 s | 74 s |
| Add those 50 books | 14 s | 15 s | 25 s |
| Longest wait for a reader, during an import | 0.4 s | 0.4 s | 2.6 s |
| Most memory | 0.4 GB | 0.8 GB | 5.8 GB |

Browsing, opening and editing hold up. **Fixed with it:** opening read the record of every
file ever stored, to find the unfinished ones. It now asks only for those, which took
opening a million books from 41 s to 28 s, and let planning an import fit in 8 GB.

What grows with the library:

- **`storage.status` failed from 10,000 books.** It assessed policy Asset by Asset, and listed
  every problem in one answer, which outgrew what Core may return. **Fixed on 2026-12-29:** it
  takes 25 s at a million books, and [holds nobody up](../storage_and_backup/storage-status.md).
- **Opening** spends most of its time looking for storage records of older formats.
- **A search** copies whole columns and links into memory the first time, about 2.5 GB at a
  million books, and each search for a word goes through all of them.
- **Planning an import** builds the match indexes for the whole library, about 1.4 GB, once
  each time Core starts.

## Still open

- **Connections:** nearly every read and write opens one, and SQLite takes about 11 ms to
  read this schema (217 tables, 719 triggers) each time. Reusing connections would help
  every stage.
- **The default Store** is the first one registered, even if it is read-only. Anything
  stored without naming a Store then fails.
- **The `database_backed` cache** reloads itself for each attribute read, and takes about
  80 s to open an empty library. It is not the default.
- **PostgreSQL catalogues have no `files` or `backup_presence_links` tables**, so remote
  Store sync, saved backups and squashfs publishing are refused there.
- `test_real_wget_registration_and_acquisition` fails now and then: `wget` reports no data
  from the test's own server.

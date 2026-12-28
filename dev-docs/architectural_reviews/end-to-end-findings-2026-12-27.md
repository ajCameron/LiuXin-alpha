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

Still open, most important first:

- **The first match in a large library** reads every title and identifier: 30 to 40 s
  at 100,000 books, during which others wait up to 19 s.
- **Opening 100,000 books takes a minute** and 29 KB of memory for each. A million would
  need about 29 GB, so that size needs rows left in the database.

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

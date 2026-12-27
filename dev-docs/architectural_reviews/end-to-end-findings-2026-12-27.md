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
   Tracked as [STOR07](../storage_and_backup/next_tasks.md#stor07-put-a-lost-file-back-where-it-was).
2. **The metadata cache may be eventually consistent.** A bulk import need not bring it up
   to date after every book.
   Tracked as [CACHE07](../caches/next_tasks.md#cache07-let-bulk-writes-run-ahead-of-the-cache).

Also asked for: **a very large artificial library**, to profile against. The long-running
Core tests already build a million Works, but bare ones, without the authors, Items, Assets
and Replicas whose links are what costs.

## Still open

- **Metadata import:** about 1.4 s per book at 1,100 books, and growing. In the profile,
  59% is the cache catching up, 24% waiting for readers and about 7% the write. (CACHE07)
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

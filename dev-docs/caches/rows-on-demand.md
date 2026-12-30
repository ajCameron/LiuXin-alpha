# Leaving rows in the database

The default cache, `schema_backed`, used to copy every table into memory when a library
opened. At 100,000 books that took a minute and 2.9 GB, and a million would have needed
about 29 GB. It now copies nothing until something needs a whole table.

| 100,000 books | Before | Now |
| --- | --- | --- |
| Open the library | 71 s | 4 s |
| Memory once open | 2.9 GB | 0.1 GB |
| Memory after browsing, exporting and searching | 2.9 GB | 0.6 GB |
| First search | about 1 s | 3 s |
| Later searches | 0.9 s | 0.5 s |

## How a question is answered

Each table and each link view is in one of two states:

- **Deferred.** The rows are in the database. A question about particular rows is one
  indexed query. The last 20,000 answers for each table are kept.
- **Held.** Every row is in memory. The first use of an attribute holding every row, such as
  `_rows_by_id`, reads the table; that is all `__getattr__` in
  [`first_use.py`](../../src/LiuXin_alpha/caches/cache_plugins/schema_backed/first_use.py) does.
  Being asked for more than 10,000 rows together also does it.

Browsing, exporting and searching never hold a table. A search copies only
[some columns](searching.md#what-a-search-copies).

Code which is about to ask for many rows should call `gather(ids)` first, which reads them
together. `CacheQueryEngine` does so for pages and related rows.

## Keeping answers right

- **Changes.** A deferred table is read as it is at that moment, so there is nothing to bring
  up to date. The change log names the rows that changed, and their kept answers are dropped.
  A held table is repaired row by row, as before.
- **Seeing newer rows.** A deferred table can show a change that another process committed a
  moment ago, before the cache has caught up. Held tables show it after. Eventual consistency
  was agreed for this cache on 2026-12-27.
- **A transaction that writes.** Its rows may be undone, so whatever is read in one is
  forgotten when it ends, with any query result worked out from it.
- **A read-only transaction.** On PostgreSQL, and on SQLite with a write-ahead log, it can
  see an older version than the cache has caught up with. Whole tables are then read on
  another connection. When it ends, SQLite's change log tells whether the cache has moved on
  meanwhile. If not, the answers are kept; if so, or on PostgreSQL, they are forgotten. With
  SQLite's usual journal nobody can commit meanwhile, so everything is kept. `ReadScope` tells
  these apart.
- **Link types.** Whether a view is one-to-many can depend on the links themselves. A deferred
  view asks the database whether any row at either end has two.

`tests/databases/caches/test_rows_on_demand.py` compares a cache holding everything with one
holding nothing, and `..._postgres_live.py` does so on PostgreSQL.

## The other caches

- `database_backed` was meant to leave everything on disk, but rebuilt the whole in-memory
  cache on every read. It is built on `schema_backed`, so it now leaves rows in the database
  too. It still rebuilds its tables' descriptions for each read, about 1.3 s, so
  `schema_backed` is the better choice for a large library.
- `numpy_vectorized` still copies everything when it opens.
- The separate Rust cache, `LiuXin-alpha-rust`, copies everything as well. Its own benchmark
  found it 2.1 times slower to load than `schema_backed`, with 2.3 times the memory.

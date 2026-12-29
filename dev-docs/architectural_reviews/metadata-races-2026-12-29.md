# What racing metadata edits found (2026-12-29)

Found by `--scope metadata` of the
[torture suite](../core/concurrency-torture.md#racing-metadata-edits), which checks that some
one-at-a-time order explains every answer clients get.

**Core's lock does its job.** No lost update, torn read, half-applied batch or stale cached
answer was found through Core's own commands, on SQLite, SQLite/APSW or PostgreSQL. The faults
were beside it.

## Fixed

- **An import lost books, or made an author twice, while someone else edited.** It looks names
  up in an index, which was caught up only inside each book's own transaction. There it can
  read only new rows. A Tag renamed during the import was not found, so making it again was
  refused and the book failed; a renamed author was made a second time. In one run 36 of 40
  books were lost. The index is now caught up before a book if anyone else has written.
- **The same index missed rows with a reused number.** SQLite gives the number of the newest
  row to the next one, once it has been deleted or rolled back.
- **On SQLite, a job could fail or an edit be refused, now and then.** Reading a table's rows
  looked its column types up on a second connection, with the first read still open. A writer
  about to commit waits for open reads and lets no new one start, so the two waited for each
  other for 5 s, and either could be told "database is locked". In a new library's first
  reads, that was about 1 in 300 while others were writing. It now takes one read at a time.
- **That job then failed with only a Store's UUID as its message.** It had gone on without the
  library's Stores. It now stops, and says why they couldn't be read.
- **PostgreSQL: older commands and all queries checked the schema on every lookup.** One
  `metadata.series.replace` made 1,864 checks and held everyone up for 11 s; it now takes
  0.6 s. A merge took up to 13 s, now 0.4 s, and a page of Works 4 s, now 0.1 s.
- **`catalog.field.write-one` could give a Tag to one Work only.** The schema numbers Works
  within each Tag, and this writer always started from 1. The second Work was refused.
- **Without a cache, authors came in reverse order,** and someone who was both author and
  editor was listed twice. Caches had both right. Tags and other links are reversed too.
- **A typed list of new names was stored back to front,** since each new link goes above the
  others. "Gothic; Horror" now stays in that order.
- **A record which another client had just deleted was reported as `handler_error`,** like a
  fault in Core. The code is now `row_not_found`.

## Not fixed: SQLite gives a deleted record's number to the next one

Ann opens *Emma*, Work 7. Bob deletes it and adds *Dracula*, which becomes Work 7. Ann tags
Work 7, and *Dracula* is tagged "Austen".

- An edit which sends `expected_revision` is refused, so clients should send it.
- An edit without one lands on the wrong record. So does a Tag or Agent number.
- PostgreSQL never reuses a number.

SQLite's `AUTOINCREMENT` prevents it, but every main table would have to be declared that way,
in new catalogues and by a migration of existing ones.

## Smaller, not changed

- Tags and Series of equal priority come in a different order from a cache than from SQL.
- A Work takes one comment. A second `metadata.text.add` is refused with a database message.

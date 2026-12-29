# Row numbers are never given out twice

**Decided on 2026-12-29:** once a row has been deleted, its number is not used again. This
holds for every table which numbers its own rows, in new and existing SQLite libraries.
PostgreSQL always worked this way.

## Why

SQLite numbers a new row one above the highest it can find. So after the newest book was
deleted, the next book got its number. An edit still on its way to the deleted book then
changed the new one, and nothing reported it. The same went for authors, Tags and everything
else that is named by its number. The [race tests](../architectural_reviews/metadata-races-2026-12-29.md)
found this.

Now such an edit is refused with `row_not_found`. Sending `expected_revision` is still the way
to notice that a record has changed since it was read.

## How

Tables are declared `INTEGER PRIMARY KEY AUTOINCREMENT`, which makes SQLite keep the highest
number each has given out. All of it is in `databases/row_numbers.py`.

- **New libraries:** the generator applies it last, to every table made before. The SQL files
  keep saying `INTEGER PRIMARY KEY`, and a table added there later is covered too.
- **Tables made later:** the code which makes them must say `AUTOINCREMENT` itself. One that
  doesn't is put right when the library is next opened.
- **Existing libraries:** changed when next opened, before anything else uses them. Workers of
  a running Core rely on Core having done so.
- **Left alone:** tables whose one row has a fixed number (`CHECK (id = 1)`), tables with text
  keys, and the tables inside a full-text index.

## Changing an existing library

`AUTOINCREMENT` changes a table's definition, not how its rows are stored. So the stored
definitions are edited in place (`PRAGMA writable_schema`), instead of copying 163 tables and
rebuilding their 719 triggers.

- **Time:** 0.1 s for 10,000 books and 3.5 s for a million, once.
- **Safety:** the new definitions are first tried on an empty database, and must give the same
  columns. After the edit they are checked again. All of it is one transaction, so a failure
  or a crash leaves the library as it was.
- **Numbers deleted before:** the [change log](change-log.md) knows them, and they stay out of
  use as well. Numbers deleted before a library had a change log can't be known.
- **If it can't be done,** because the library is read-only or in use, the library still opens,
  a warning is logged, and the next opening tries again.
- **Older versions of LiuXin** can still open a changed library. The schema revision stays 1.

## Worth knowing

- A number first used in a transaction which is then undone is used again. Nobody else can have
  seen it.
- Numbers have gaps, and are not a count of anything.
- Creating a book takes as long as before: about 25 ms either way.

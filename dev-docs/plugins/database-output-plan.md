# Database output plugins: first implementation plan

Reviewed **2026-12-08**. **Proposed, not implemented.** The maintainer confirmed
that `DBOutputPlugin` is intended for generating database dumps in different
forms and identified a SQLite dump as a useful first implementation.

> **PRE-ALPHA — EXPERIMENTAL SOFTWARE**
>
> The SDK is not suitable for production use or irreplaceable data. This plan
> defines work still required; the current placeholder is not an export service.

## Purpose and boundary

Keep `DBOutputPlugin` as a required database-output extension family. The current
[placeholder](../../src/LiuXin_alpha/plugins/builtins/db_output.py) has no methods,
loader, registry or executable implementation. It must not be classified as
retired simply because it is empty.

The first proposed format is **SQLite SQL text** (`.sql`, UTF-8): a restorable
schema/data dump. A binary `.sqlite` database snapshot is a separate output format
that can later use the existing backup primitive. Catalogue exports select/render
book records; database dumps preserve database structure and stored values. Keep
those authoring contracts distinct.

The SDK should own a small generic authoring contract, passive format declaration,
options/result types and a borrowed dump-source protocol. The host should own
source admission, read-session lifetime, selection/registration, cancellation,
destination policy and final publication. Concrete exporters may live in their
own packages; merely installing one must not silently execute it.

## Existing foundations

- The extracted `DatabaseDriverAPI.sql_dump()` already describes SQL iteration.
- The [SQLite driver](../../src/LiuXin_alpha/databases/database_driver_plugins/SQLite/databasedriver/__init__.py)
  and [APSW compatibility driver](../../src/LiuXin_alpha/databases/database_driver_plugins/SQLite_apsw/databasedriver/__init__.py)
  implement it through [the shared SQLite serializer](../../src/LiuXin_alpha/databases/database_driver_plugins/SQL/databasedriver/sqlite_dump.py).
- Existing tests cover [storage-value fidelity](../../tests/databases/test_driver_value_preservation.py)
  and [transaction/backup ownership](../../tests/databases/test_driver_plugin_sqlite_safety.py).
- `direct_backup()` is the existing binary SQLite backup route. It must not be
  confused with a textual SQL dump or advertised as PostgreSQL support.

The current `sql_dump()` borrows the primary connection and **includes its pending
writes**. Exhaustion, early close and sink failure do not commit or roll back that
connection. Callers serialize its use; a stable multi-statement snapshot requires
an explicit caller read transaction. The export host must choose the source view
deliberately instead of treating a bare iterator as a committed snapshot.

## Proposed contract and execution

1. **Authoring contract.** Define an SDK base/protocol with a stable format selector,
   media type and suffix, explicit supported source capabilities, and an export
   method receiving a typed borrowed source and writable binary sink. UTF-8 SQL
   encoding belongs to the SQLite exporter. Avoid an untyped application object
   or exposing Core construction as a plugin requirement. Final names and method
   signatures should be fixed during implementation, before examples are published.
2. **Source view.** Default to a consistent committed view supplied by a dedicated
   host-owned read session where supported. Never silently commit or discard work
   on the caller's primary connection. If an isolated view cannot be supplied
   (including some in-memory configurations), return a clear unsupported result
   or require an explicit caller-snapshot mode. Report which view was exported.
3. **SQLite implementation.** Consume the source's SQL iterator incrementally,
   encode statements with deterministic separators, and close the iterator on
   success, cancellation and write failure. Preserve ownership of borrowed
   connections and sinks. Reuse the existing serializer's fidelity rules; do not
   substitute generic stringification or claim arbitrary SQL-dialect conversion.
4. **Publication.** Let the host write to an owned staging file, finalize it, then
   publish according to an explicit collision policy. Default to refusing an
   existing destination. Failure must not replace an existing good dump or leave
   a partial file advertised as successful. A plugin writing to a caller-supplied
   stream cannot promise rollback of already written bytes.
5. **Result and diagnostics.** Have the exporter report format and bytes written;
   the host adds source backend/view and returns a completion result only after
   it has finalized publication.
   Keep progress/cancellation separate from completion. Do not claim physical-file
   identity, external ebook-file inclusion, or attached/temp schema coverage:
   the existing serializer exports SQLite's main schema and stored rows.
6. **Integration.** Provide explicit host registration and an invocation path
   accepting output format and destination. Keep the old import usable through
   an SDK re-export or tested adapter. No package publication is part of this work.

## Acceptance checks

- An independently installed exporter imports its authoring contract from the
  SDK and runs through the real host registration/invocation path.
- Restore the emitted SQL into a fresh disposable SQLite database and compare
  schema, indexes, views, triggers, sequence state, hidden row identities and
  representative values: Unicode, embedded-NUL text, BLOBs, nulls and numerics.
- Exercise supported virtual-table restore requirements explicitly; unsupported
  modules, collations or functions must produce a clear limitation/failure.
- Verify the chosen snapshot under concurrent commits. Test uncommitted primary
  changes separately so the default cannot accidentally export caller-private work.
- Simulated disk-full/write errors, cancellation and generator failure preserve
  caller transaction state and existing destinations; owned staging resources are
  cleaned up according to the documented failure policy.
- Reject unsupported backends and options before publishing output. Confirm
  SQLite SQL text and binary backups remain distinct formats/capabilities.
- Add reStructuredText docstrings, a runnable export/restore example and a focused
  guide before marking the inventory row extracted and operational.

This is the first-priority follow-up in the [class inventory](class-inventory.md).

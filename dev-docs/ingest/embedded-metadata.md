# Reading embedded metadata at ingest

Started **2026-11-27**. The step has two halves: a dry run that plans the books,
and an apply step (added 2026-11-28) that writes a reviewed plan. A stream
(also 2026-11-28) runs the two in small batches, adding books as they are read,
with no review in between. This is the first caller for
[ING01](next_tasks.md#ing01-define-candidate-to-write-receipts).

## What it does

`sync store` registers each of a Store's files as a hashed Digital Asset with a
Replica in that Store, but no Item is linked to those Assets, so no Work,
Expression, Manifestation or Item exists for them yet. Ingest treats each Asset
with a readable Replica in the Store as one file: its `file_id` in a plan is the
Asset ID, and its storage key is the Replica's key. An Asset whose bytes appear
at several keys is one file, at its first key in sort order. The dry run reads
each unlinked file's embedded metadata and plans the books it would add, without
creating anything:

```text
ingest metadata <store_id|store_name> --dry-run [--extensions epub,mobi]
    [--limit <n>] [--max-file-mb <n>] [--report <path>] [--background] [--json]
```

The command submits the Core command `ingest.metadata.plan`, which runs the
`run_ingest_metadata_plan_job` worker. The worker writes the full plan as JSON. By
default it goes to `ingest-plans/metadata-plan-store-<id>-<UTC time>.json` beside
the catalogue. The job result holds the summary, the plan's path and a sample of
ten books and ten failures.

The apply step writes a plan, after you've reviewed it:

```text
ingest metadata <store_id|store_name> --apply <plan.json> [--limit <n>]
    [--report <path>] [--json]
```

It submits `ingest.metadata.apply`, which runs in the Core process (see
[Applying a plan](#applying-a-plan)).

A stream does both without stopping for review (see [Streaming](#streaming)):

```text
ingest metadata <store_id|store_name> --stream [--extensions epub,mobi]
    [--limit <books>] [--batch <files>] [--max-file-mb <n>] [--report <folder>]
    [--no-progress] [--json]
```

The command needs exactly one of `--dry-run`, `--apply` and `--stream`.

To try it in the terminal UI, sync a Store, then plan and apply a sample before
doing everything:

```text
sync store 1 to-db
ingest metadata 1 --dry-run --limit 50 --report plan.json
ingest metadata 1 --apply plan.json
```

Or stream a few books, look at them, then stream the rest:

```text
ingest metadata 1 --stream --limit 20
ingest metadata 1 --stream
```

On a remote read-only Store, such as a wget or rclone HTTP Store, each file read
is a download through the Store's own rate limit. Start with `--limit`, and
narrow with `--extensions` if only some formats matter.

The code lives in [`ingest.embedded_metadata`](../../src/LiuXin_alpha/ingest/embedded_metadata):

| Module | Job |
| --- | --- |
| `models` | Frozen plan records, flags and decisions; JSON projection |
| `reading` | File selection, reading through the Store, normalisation |
| `plan_source` | What a plan asks of Core, in [short steps](../core/worker-batches-and-lifecycle.md#claimed-steps-and-lent-stores): the Store's files, the known tags, how names resolve, similar Works |
| `planning` | Name resolution, the Work check, grouping formats, duplicates within the run |
| `runner` | One Store or one batch of folders end to end, plan file, job result |
| `applying` | Loading a plan, re-checking it, writing each book, the apply report |
| `run_log` | The line-by-line run log beside each plan and apply report |

The stream's loop is in the terminal command,
[`ingest_metadata_stream`](../../src/LiuXin_alpha/surfaces/terminal/commands/ingest_metadata_stream.py).

## Steps

1. **Select.** Take the Store's `files` rows without an Item, folder by folder,
   in key order within each folder. A folder is always taken whole: `--limit`
   stops only between folders, so a book's formats are never split between two
   runs. Count the rest by reason: `already_attached`, `extension_filtered`,
   `no_metadata_reader`, `earlier_folder` (a stream's earlier batches) or
   `over_limit`.
2. **Read.** Open each file through its Store and call the metadata readers.
   - A remote read-only Store downloads each file through its own rate limit.
   - A stream that can't seek is copied to a temporary file first.
   - Files over the size limit (512 MiB by default) are not read.
   - A failure is recorded against its file and never stops the run.
   - An OPF whose spine names no manifest item holds metadata only: it
     describes the book beside it rather than being a format of it. An OPF with
     a spine (an unpacked OEB or EPUB) is still read as a book.
   - A `.zip` that holds standalone books (EPUB, PDF, plain text…) is a
     container: mixed ingest expands it, and its members are planned from its own
     Store. So the archive itself is skipped and counted as `archive_container`.
   - A `.zip` that is one book (HTML pages with their resources, or only images)
     is read as a format. If the ZIP reader finds no packaged ebook inside, the
     archive's main member is read instead: an OPF, else the largest HTML page
     (added 2026-12-06).
   - Calibre's `metadata.opf` is used as its folder's **metadata source** (see
     [Calibre libraries](#calibre-libraries)). Any other metadata-only OPF is
     skipped and counted as `metadata_sidecar` (added 2026-12-06).
   - Readers are forgiving, so a cut-off file can still yield metadata. A cheap
     structural check then looks for damage: a ZIP-based format's central
     directory and member bounds, a PDF's `%%EOF` marker, a MOBI/AZW/PDB record
     table, or an empty file. Damage is recorded on the format as `damage` and the
     book is flagged `file_damaged`, but it is still planned. The check doesn't
     decompress anything, so damage inside an intact archive can pass (added
     2026-12-06).
   - The readers' own error logs are muted for the run, since the plan records every failure.
   - Tags already in the catalogue are passed to the readers, for keyword splitting.
3. **Normalise.** Apply the agreed boundary rules (see below).
4. **Group.** Files in the same folder with the same title, authors and languages
   are formats of one book. In a calibre book folder every file is a format of
   the one book, whatever its embedded metadata says. Languages compare by the catalogue row they resolve
   to, so `en` and `eng` agree. The richest format comes first: EPUB, then AZW3,
   MOBI and so on. It supplies the book-level values.
5. **Match.** Use Catalog's read-only matchers: the Work matcher for the book,
   Agent matching for authors and the publisher, and exact lookups for tags,
   series and languages. Each distinct name is looked up once per run.
6. **Plan.** Make one planned book per group, with a decision for every name and
   flags for review.

The dry run writes nothing to the catalogue: its tests check that the change
log does not move. Opening a catalogue used to rewrite the id-0 sentinel rows in
`series` and `agents` every time. That added four change-log entries per open, so
each job worker's open looked like a change. Now they are written only when
missing or wrong.

## Rules (agreed 2026-11-25)

- **A book is always new.** If the Work matcher finds a match, an ambiguity or a
  conflict, the book is flagged `possible_duplicate_in_catalogue` but still
  planned as new. A reviewable duplicate is safer than a wrong merge.
- **Names reuse only a unique match.** Authors, the publisher, tags and series
  resolve to `reuse` (with the row id) on a unique match, or `new` when nothing
  matches. An ambiguous match gives `ambiguous` (with the alternatives), and the
  book is flagged `ambiguous_name`.
- **Languages are never created.** A code that isn't seeded is `unknown`, and
  the book is flagged `unknown_language`.
- **Dates at the boundary.** Calibre's undefined date (year 101) is dropped and
  flagged `undefined_date_dropped`. Dates are converted back to calendar dates
  through LiuXin's safe local zone, the same zone the readers used to parse them.
- **Missing values.** A placeholder or missing title becomes the file name, with
  underscores read as spaces; this is flagged `title_from_filename`. Placeholder
  authors are dropped; a book left with none is flagged `no_authors`.
- **Identifiers.** Record identifiers (`uri`, `uuid`, `calibre`) say which file
  or record this was, not which Work. They are not offered to the Work matcher.
  Nor is an identifier whose value is malformed, such as an ISBN with a bad
  checksum: the matcher would raise and the book would go unchecked (fixed
  2026-12-06).
  - A Manifestation holds only some schemes: ISBNs, `asin`, `uuid`,
    `calibre_uuid`, `oclc`, `handle` and `local-call`. The values are checked too
    (an ISBN's checksum, for example).
  - `mobi-asin`, `amazon` and calibre's `amazon_xx` forms are stored as `asin`,
    but only when the value is shaped like an ASIN (ten letters and digits).
    Calibre writes the book's UUID as the MOBI ASIN when it has no real one, and
    that is not stored as an ASIN.
  - Any other identifier, such as `goodreads`, `google`, `doi` or `issn` on a
    format, or a bad ISBN, is flagged `identifiers_not_stored` and reported when
    the plan is applied. It never fails the book (added 2026-12-05).

Other flags:
- `possible_duplicate_in_run`: the same title, authors and languages appear in
  another folder of this run.
- `formats_disagree`: a book's formats carry different dates, publishers,
  identifiers or series.
- `match_error`: a lookup raised an exception.
- `identifiers_not_stored`: a format carries identifiers its Manifestation
  can't hold (see the rules above).
- `file_damaged`: one of the book's files looks cut off or broken (see Read
  above); its format's `damage` says why.
- `metadata_from_sidecar`: the book-level values come from calibre's
  `metadata.opf`, not from the files.
- `embedded_metadata_differs`: a format's own title or authors differ from the
  `metadata.opf` beside it.

## Calibre libraries

Calibre keeps each book in a folder of its own, `Author/Title (id)`, with the
book's files, a `cover.jpg` and a `metadata.opf`. That OPF is calibre's record of
the book: what its owner curated, and usually better than the metadata embedded
in the files, which calibre doesn't rewrite on every edit. So for these folders
ingest follows calibre: the folder is one book, and `metadata.opf` supplies its
values (added 2026-12-06).

- **Recognising one.**
  - A `metadata.opf` with no spine entries is calibre's when it lies inside a
    folder tree whose root holds calibre's `metadata.db`.
  - A book folder copied out of a library still counts if its `metadata.opf`
    carries calibre's markers: its namespace, a `calibre:` meta entry such as
    `calibre:timestamp`, or a `calibre` identifier.
  - Mixed ingest registers every file, so both `metadata.db` and `metadata.opf`
    are in the Store. `sync store`'s default extensions leave them out.
- **Planning.**
  - The book's title, authors, languages, tags, series, publisher, date and
    description come from `metadata.opf`, and so does the Work check.
  - Each format keeps its own embedded values in the plan, for review.
  - The plan records the sidecar as the book's `metadata_source`.
- **Applying.**
  - The Work and the description come from the source.
  - Its date goes on every format's Manifestation.
  - Its identifiers are added to each format's own, under the same identifier
    rules as any other.
- **A `metadata.opf` with no book file beside it** has nothing to describe. It is
  skipped as `metadata_sidecar`.
- **`cover.jpg` is not stored yet.** Only a cover inside a book file is
  [saved](#covers).

## Known limits

- **Partial dates can't be recovered.** The readers fill a missing month and day
  from the day of reading: a `dc:date` of `1818` read on 27 November becomes
  1818-11-27. Such dates are flagged `date_may_be_partial`, but the precision is
  lost. The real fix is for the readers to keep the original date text and its
  precision. That is metadata work, which is on hold.
- **Matching no longer grows with the catalogue (2026-12-17).** Work, name,
  tag and identifier matching used to read and score every row for each book.
  The apply step's file check also read every Replica. So an ingest's cost
  grew with the square of the library. Matchers now find their candidates
  through indexes kept current from the change log (see
  [Candidate selection](../catalog/catalog-matching-policy.md#candidate-selection)).
  The file check reads only the planned Asset's Replicas. Core builds the
  indexes once, in short steps, and then catches them up. Every plan asks Core,
  so all share them, on PostgreSQL too.
- **Only the primary format's tags and credits are used.** Other formats are
  read and kept in the plan, but their tags aren't merged into the book's.

## Applying a plan

The apply step writes what the plan describes, so what you reviewed is what gets
written. Before applying, you can edit the plan:
- change a book's `"action"` from `"create"` to `"skip"` to leave it out;
- set a name's `"decision"` to `"reuse"` with an `"entity_id"` to pick the row
  for an ambiguous match.

It runs in the Core process, which owns the cache, not in a job worker. If Core
was opened without a storage manager (the terminal is, unless given
`--enable-storage-manager`), the first apply loads the catalogue's Stores into one
the database owns, without starting any. Each book is one `metadata.batch`. Any failure rolls back that whole book and the run
continues with the next. On success the cache reconciles once, from the change
log.

### Checks before each book

- **Files.** Each file's Asset must still have a readable Replica in the plan's
  Store at the same storage key, and no linked Item. Otherwise the book is
  skipped, so applying a plan twice skips what the first run attached. The Item
  links are written inside the book's transaction, so a failed book leaves none.
- **Reused names.** A name planned as `reuse` must still exist, or the book is
  skipped.
- **New or ambiguous names.** These are looked up again. A unique match is
  reused; this is usually a row an earlier book in the same run created, so a new
  tag is created once. Otherwise a new row is created, following the rule that a
  reviewable duplicate is safer than a wrong merge.
- **Languages.** A language that isn't seeded is reported, never created.

`--limit <n>` stops after `n` books are created. The remaining books are reported
as `not_attempted`, so a large plan can be applied in runs.

### What it writes

| From the plan | Written as |
| --- | --- |
| The book | One Work (title, sort title, creator sort) and one Expression (first language) |
| Each format | Its own Manifestation (ebook, format, publication year and date) and Item (digital, with source path and Store name), and its file's Asset linked to the Item as its `primary_payload` |
| Authors | `aut` credits on the Work, in file order |
| Publisher | `pbl` credit on every Manifestation of the book |
| Identifiers | On each format's own Manifestation |
| Tags, series | Linked to the Work |
| Description | A comment on the Work, as the file holds it (often HTML) |

A date flagged `date_may_be_partial` stores only its year.

Links carry the origin `ingest.embedded_metadata`.

### Covers

The cover inside a book is saved as an image and linked to the book's Work and to the
file it came from. When several formats have one, the first format's is used.

The library setting `cover_store` says where covers go:

| Value | Where |
| --- | --- |
| `book` (used when nothing is set) | The book's own Store. If that is read-only, the default Store. If that is read-only too, the library's only other writable Store. |
| `default` | The default Store. |
| A Store's name or UUID | That Store. |
| `off` | Nowhere. |

In the terminal, `settings` shows it, `settings cover_store default` changes it and
`settings cover_store --reset` puts it back. Other clients use `preferences.set` with the
key `cover_store`. Core refuses a Store that the library doesn't have.

The default Store is the first one attached, until somebody chooses another, and that
choice lasts only until Core closes. So when several Stores can be written to and the
default can't, name one in the setting.

- **A cover that can't be saved** doesn't stop its book. The report lists it as not stored,
  with the reason.
- **Between the plan and its application**, covers wait in `ingest-plans/covers` beside the
  catalogue, named by their SHA-256. Each is deleted once its book is added. So Core never
  opens a book again while others wait for it.
- **A plan that is never applied** leaves its covers there. They can be deleted, but then
  that plan can only add its books without them.
- **Books with the same cover** share one file and one image.
- **If the file moves** to another Store, Core finds it there by its SHA-256.

Books added before covers were saved don't get theirs. Neither do books in a PostgreSQL
catalogue, which has no tables for images yet: the report says so, and the book is added.

### Not stored yet

These are reported per book under `not_stored`:
- **Series positions.** The native series model links Works to series without
  volume numbers.
- **Second and later languages.** The Expression takes the first.
- **Identifiers a Manifestation can't hold.** Each is reported as
  `identifier: <scheme>=<value> (<reason>)`, with the reason `no place on a
  Manifestation`, `not an ASIN` or `invalid value`.

### The report

The full report goes beside the plan, as `<plan>.applied-<UTC time>.json`, unless
`--report` names a file. For each book it records:
- the outcome and reason;
- the new Work, Manifestation and Item ids;
- the files attached;
- the names created;
- what wasn't stored.

The terminal shows a summary and the skipped or failed books.

### Run logs

Each dry run and each apply also writes a run log beside its plan or report, with
the same name and the extension `.log.jsonl`:
`metadata-plan-store-1-<UTC time>.log.jsonl`, or
`<plan>.applied-<UTC time>.log.jsonl`. The terminal shows its path as `log`.

The plan and the report say what to write and what was written. The log says what
happened, in order, as it happened. Each line is one JSON object with the UTC
time (`at`) and an `event`, and it is flushed as soon as it is written, so a run
that is killed or crashes still leaves everything up to that point.

| Event | Written | Holds |
| --- | --- | --- |
| `plan_started` | When reading starts | Store, files chosen, the folder started after, files skipped before reading |
| `reader_log` | Whenever a reader logs a message | The file being read, level, message, and a traceback (last 4,000 characters) if there is one |
| `file_read` | After each file | The file, its size, `seconds`, and `read`, `skipped` or `failed` with the reason or error; a read file adds its title, notes, damage and role |
| `plan_stopped` | If the dry run is interrupted or fails | The last file started, and the error |
| `plan_finished` | After planning | `read_seconds`, `match_seconds` and the plan's summary |
| `apply_started` | When applying starts | Plan, Store, books planned, `--limit` |
| `book` | As each attempted book's transaction ends | The book's full result, as in the report, and `seconds` |
| `apply_stopped` | If the apply is interrupted or fails | Books done so far, and the error |
| `apply_finished` | At the end | `seconds` and the report's summary |

The readers log a message, often with a traceback, for every file they can't
read. Those messages stay off the console, as before, but are now kept in the
log against the file being read, beside the `file_read` line that records the
failure.

To find slow files, sort the `file_read` lines by `seconds`. To see what an
interrupted apply created, read its `book` lines: running the plan again skips
those books, because their files are attached.

A line reaches the operating system as soon as it is written, but isn't synced
to disk. It survives the process being killed, not the machine losing power. A
book whose transaction finished just as the process was killed may be in the
catalogue without its `book` line.

Measured on 300 books against 300 existing Works: about 0.2 s per book, flat from
the first books to the last. Profiling shows about 60% of that is opening database
connections: every write read its normalized-identity declarations through a new
connection, about 13 per book. The cache catch-up is about 15%. #236 reads the
declarations on the open transaction instead, which brings the apply step to about
30 ms per book.

## Streaming

A stream adds books as it reads them, with no review step. Writes stay in the
process that owns the cache, and job workers only read, so a stream alternates
the two halves in batches:

1. A read job plans the next whole folders, starting after the last batch's
   folder, until it has at least `--batch` files (50 by default).
2. Core applies that batch's plan, exactly as `--apply` would.
3. Each book is printed as it is added, along with any unreadable files.

Everything the apply step checks is still checked, and the dry run's rules
still decide what is written: a book is always new, and names reuse only a
unique match. Review flags such as `possible_duplicate_in_catalogue` are
reported, not waited on. Each batch matches against the catalogue as it stands
after the batches before it, so a book found in two folders is still flagged
as a possible duplicate when the folders fall in different batches.

`--limit <n>` stops after `n` books are added; the rest of that batch is
`not_attempted`. Running the stream again continues with what is left, since
attached files are not read again. Unreadable files are reported once per
stream and retried by the next one. Interrupting a stream (Ctrl-C) stops it.
Books already added stay, and the book being written is rolled back. The
summary leaves out the interrupted batch, whose apply report isn't written.

The command waits for the whole stream, like `--apply`, so `--background` is
refused. Each read job is a durable workflow, so it needs a Core that owns the
catalogue and its jobs ledger; `--job-backend` accepts only `durable`, and
`--job-timeout-s` applies to each read job. If a read job fails, the stream stops and says after which folder; the summary of what was
added is shown first.

Every batch's plan and apply report are kept, in
`ingest-plans/metadata-stream-store-<id>-<UTC time>/` beside the catalogue, or in
the folder `--report` names: `batch-0001.json`, then
`batch-0001.applied-<UTC time>.json`, and so on, each with its run log
(`batch-0001.log.jsonl`, `batch-0001.applied-<UTC time>.log.jsonl`). An
interrupted batch's apply report isn't written, but its run log is. The terminal shows each book as
it lands, then totals for the stream: books added, outcomes, review flags,
names created and values not stored.

### Cost

Measured on 200 one-file books in 100 folders, against 100 existing Works:

| Run | Per book |
| --- | --- |
| Dry run, then apply | 0.18 s |
| Stream, `--batch 100` | 0.22 s |
| Stream, `--batch 50` (the default) | 0.26 s |
| Stream, `--batch 25` | 0.30 s |

Each read job costs about 1.5 s to start and open the catalogue. These figures
were measured before read jobs became durable workflows and files native Assets.

At scale (2026-12-17), 4,000 generated one-EPUB books were streamed in batches
of 250, before and after the matching indexes and the narrowed file check:

| Per book | Before: empty, then 3,750 Works | After: empty, then 3,750 Works |
| --- | --- | --- |
| Matching (plan) | 0.5 ms, then 170 ms | 5 ms, then 10 ms |
| Writing (apply) | 155 ms, then 200 ms | about 23 ms throughout |
| Whole stream | 1,126 s | 176 s |

Before, the stream's cost grew with the square of the library: an estimated 37
hours for 100,000 books, and months for a million. Now matching a title costs
milliseconds even against a million Works, and writing doesn't grow with the
catalogue. Reading real files costs more than these small EPUBs; dry-run a
sample and check the run log's `file_read` times.

Return to [ingest](README.md).

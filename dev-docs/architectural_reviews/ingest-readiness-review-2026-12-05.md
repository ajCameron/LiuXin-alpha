# Ingest readiness review — 2026-12-05

Status (updated 2026-12-06; see the [IR01–IR03 follow-up](#follow-up-2026-12-05-fixes-for-ir01ir03) and the [IR06 follow-up](#follow-up-2026-12-06-ir06)):

- **IR01–IR03 resolved** on branch `ingest-trial-fixes-20261205`, stacked on this review. CI green; not merged.
- **IR06 resolved** on branch `ingest-irritants-20261206`, stacked on that branch. Validated locally; not merged.
- **IR04 resolved** on branch `ingest-opf-sidecars-20261206`, stacked on the IR06 branch. Validated locally; not merged.
  - Calibre's `metadata.opf` is no longer a format.
  - In a recognised calibre library, it supplies its folder's book-level values (decided 2026-12-06; see the [IR04 follow-up](#follow-up-2026-12-06-ir04)).
- **Once merged:** trials can grow past a few thousand files. Mixed ingest's cost per file no longer grows with the catalogue, and the IR01 and IR02 workarounds below are no longer needed.
- **IR07 resolved** on branch `ingest-isbn-match-20261206`, stacked on the IR04 branch. Validated locally; not merged.
- **IR05 resolved** on branch `ingest-zip-books-20261206`, stacked on the IR07 branch. Validated locally; not merged.
- **Scale (2026-12-17)** on branch `ingest-scale-fixes-20261217`. A 4,000-book run showed matching and writing cost growing with the catalogue, from five per-book full reads: Work titles, Agent names, tag values, identifiers, and every Replica in apply's file check. Matchers now select candidates through indexes kept current from the change log, and the file check reads only the planned Asset's Replicas. Both are now flat. See [Candidate selection](../catalog/catalog-matching-policy.md#candidate-selection).
- **Logging before larger trials (2026-12-09)** on branch `ingest-metadata-logging-20261209`, stacked on the IR05 branch. Not merged. The metadata step had no log of its own. Each dry run and apply now writes a run log beside its plan or report: every file read, with its time and the readers' messages, and every book as its transaction ends. See [Run logs](../ingest/embedded-metadata.md#run-logs).
- **All seven findings now have fixes on branches.**

As first written:

- **Ready for small, supervised trials:** a few thousand files per catalogue, with the workarounds below.
- **Not ready for archive-scale runs:** mixed ingest's cost grows with the square of the number of Assets (IR03).
- **Open:** all six findings. None is fixed in this pass.

The review covers `main` at `814a59c5`, after #243 merged. It asks one question: can the ingest path be pointed at real material yet? It doesn't cover the open #242 (Core refactor step 2) or #245 (Provider promotion), and it doesn't cover PostgreSQL. The [embedded metadata guide](../ingest/embedded-metadata.md) and the [mixed-ingest runbook](../storage_and_backup/mixed_ingest_operations.md) stay authoritative for how the commands work. This review records what happened when they were run.

## Method

- **Tests.** `tests/ingest` gave 163 passed and 11 skipped. The skips need mount privileges, loop devices and squashfs-tools. `tests/storage/ingest` and the four CLI ingest and init files (`test_cli_ingest_mounts`, `test_cli_ingest_resources`, `test_cli_ingest_sources`, `test_cli_init_ingest`) gave 77 passed and 4 skipped, also for squashfs-tools.
- **End-to-end trial.** The commands an operator would run, against a throwaway system root:

  ```text
  liuxin init ROOT
  liuxin ingest SRC --system-root ROOT --preflight-only
  liuxin ingest SRC --system-root ROOT
  # terminal, --system-root ROOT --command '…':
  ingest metadata <source store> --dry-run --report plan.json
  ingest metadata <source store> --apply plan.json        # then again, to check it skips
  ingest metadata <container store> --stream
  ingest metadata <source store> --stream
  liuxin ingest SRC --system-root ROOT                    # again, to check it adds nothing
  ```

  The source tree held these:
  - all 46 files of `LiuXin_alpha_data/md_test_books`, flat in one folder;
  - two unzipped calibre fixture libraries (`01_minimal`, `04_unicode_chaos`);
  - a folder with one byte-identical copy and one renamed copy of an EPUB;
  - a truncated EPUB, an empty MOBI and a text file named `.pdf`.

  In total, 59 files, 6 top-level containers and 24 members.
- **Scale check.** 600 generated EPUBs, two per folder in 300 folders, each with a title, author, language, ISBN, subject, date and publisher. The mixed ingest was profiled with `cProfile` on a 120-file subset. The same 120 new files were then timed into an empty catalogue and into the 600-Asset one.

No Python 3.14 interpreter could be reached. Everything ran under 3.13, on a copy of the tree with two changes. PEP 758 `except A, B:` clauses were parenthesised, and `from __future__ import annotations` was added in place of PEP 649. Timings are relative evidence from one development container, not latency targets. CI on 3.14 is the authoritative test run.

## What holds

- **Mixed ingest.** Preflight, the verified recursive read-only bind mount, the run lock, and the human and JSONL logs all worked.
  - Containers were expanded into their own read-only Stores.
  - The RAR, with no extractor installed, was reported as a non-fatal issue.
- **Repeat runs add nothing.**
  - A second `liuxin ingest` of the same tree created 0 Assets and 0 Replicas.
  - Re-applying a plan skipped every book whose files were already attached, and named the Item each was attached to.
- **Unreadable files** are reported per file and never stop a run. That covered the empty MOBI, the fake PDF, the RAR and two ZIPs with no readable book.
- **Planning** behaved as documented: grouping formats by folder, `possible_duplicate_in_run`, `formats_disagree`, `title_from_filename`, `undefined_date_dropped`, language reuse across `en`/`eng`, and unicode and RTL paths and titles.
  - Byte-identical files at three keys were one Asset, planned once at its first key.
- **Apply.** 23 of 24 books were written: 23 Works and Expressions, 35 Manifestations and Items, and 35 Asset–Item links. The one failure is IR01.
- **The stream** added 600 books in 54 s at the default `--batch 50`: about 90 ms per book, read jobs included. Each batch took 2.4 s for the first, then a flat 4.0–4.5 s up to 600 Works.
  - That is faster than the 0.26 s per book [measured on 2026-11-28](../ingest/embedded-metadata.md#cost), before read jobs became durable workflows.
  - The Work matcher's growth ([known limit](../ingest/embedded-metadata.md#known-limits)) didn't show at this size.

## Findings

| ID | Finding | Severity | Status |
| --- | --- | --- | --- |
| IR01 | Most identifier schemes make the whole book fail at apply | Blocks real collections | Resolved on branch, not merged |
| IR02 | Apply and stream need `--enable-storage-manager`, which nothing says | Blocks first use | Resolved on branch, not merged |
| IR03 | Mixed ingest scans every Asset for each file | Blocks archive scale | Resolved on branch, not merged |
| IR04 | A calibre library's `metadata.opf` is planned as a book format | Wrong records | Resolved on branch, not merged |
| IR05 | Ebook files that are also ZIP containers are catalogued twice | Duplicate records | Resolved on branch, not merged |
| IR06 | Smaller trial irritants | Minor | Resolved on branch, not merged (RAR extractor is environment) |
| IR07 | A bad ISBN makes the dry run's Work check raise | Minor | Resolved on branch, not merged (added in the follow-up) |

### IR01. Identifier schemes fail whole books

**Problem.** [`_attach_manifestation_values`](../../src/LiuXin_alpha/ingest/embedded_metadata/applying.py) (line 639) passes each format's identifiers to `attach_metadata` as the reader returned them. Record identifiers (`calibre`, `uri`, `uuid`) are dropped at reading. Everything else goes through [`normalise_identifier_scheme`](../../src/LiuXin_alpha/metadata/identifiers.py) (line 297), which only canonicalises spelling. The `entity_identifier_scheme_valid_for_entity_type` CHECK ([vocabulary.py](../../src/LiuXin_alpha/databases/database_driver_plugins/SQL/database_generator_frbr/vocabulary.py), line 71) then allows only `MANIFESTATION_IDENTIFIER_SCHEMES` (identifiers.py, line 146) on a Manifestation:

- ISBN spellings;
- `asin`, `uuid`, `calibre_uuid`, `oclc`, `handle`, `local-call`.

Any other scheme raises `IntegrityError`, and the book's whole `metadata.batch` rolls back.

**Reproduction.**
- In the trial, book 6 failed on its AZW3's and MOBI's `mobi-asin`: `IntegrityError: CHECK constraint failed: entity_identifier_scheme_valid_for_entity_type`. Calibre writes `mobi-asin` into almost every MOBI and AZW3 it makes.
- Editing a copy of the plan to give each of six books one identifier failed `goodreads`, `amazon`, `doi`, `google` and `issn`. Only `isbn` was stored.

**Effect.** On a calibre-managed collection, where metadata downloads add `amazon`, `goodreads`, `google` and `isbn` together, a large share of books will fail. The failure repeats on every rerun and stream.

**Suggested fix.**
1. Map aliases to a canonical scheme: `mobi-asin` and `amazon` (and the `amazon_xx` forms) to `asin`.
2. Store only the schemes the Manifestation allows. Report the rest per book under `not_stored` with reason `identifier_scheme`, never failing the book. The dry run should flag them too.
3. Decide separately whether to widen the vocabulary. Candidates are `goodreads`, `google`, `doi` and `issn` on Manifestations, and `lccn`, `openlibrary` and `isfdb`, which the new Providers also produce. That is a schema change.

### IR02. Apply and stream need the storage manager

**Problem.** `ingest.metadata.apply` reads Replicas through `runtime.library.storage` ([program_services/ingest.py](../../src/LiuXin_alpha/core/program_services/ingest.py), line 231). [`Library`](../../src/LiuXin_alpha/library/library.py) (line 152) raises `Storage manager is not enabled for this library instance.` unless the terminal was started with `--enable-storage-manager`. The dry run works without it, because the read job opens its own.

**Reproduction.** These both fail with that message, and the stream adds no books:
- `--system-root ROOT --command 'ingest metadata … --apply plan.json'`;
- `--command 'ingest metadata … --stream'`.

Both succeed with `--enable-storage-manager`. Neither the guide nor the terminal's error mentions the flag.

**Suggested fix.**
- Preferred: enable storage when the selected system has Stores, or when a command that needs it runs.
- Otherwise: refuse up front, with a message that names the flag, and document it in the guide.

### IR03. Mixed ingest scans every Asset for each file

**Problem.** [`adopt_location`](../../src/LiuXin_alpha/storage/storage_manager/mixins/ingest.py) (line 679) calls [`_find_asset_locked`](../../src/LiuXin_alpha/storage/storage_manager/mixins/_support.py) (line 232) twice per file. That method walks `sorted(self._assets)` and compares sizes and digests in Python. `_assets` is the DB-backed mapping, so each step is a `get_asset` row read.

**Measurements.**

| Run | Files | Assets before | Time | Per file |
| --- | --- | --- | --- | --- |
| Trial corpus | 59 | 0 | 4.2 s | 71 ms |
| 120 new files, empty catalogue | 120 | 0 | 8.1 s | 67 ms |
| The same 120 files, 600-Asset catalogue | 120 | 600 | 35.3 s | 294 ms |
| 600 generated EPUBs | 600 | 0 | 93.3 s | 156 ms |

- The profile of the 120-file run shows 14,400 `get_asset` calls from 240 `_find_asset_locked` calls, taking about half the run's time.
- Each existing Asset adds about 0.37 ms per new file.
- **Projection:** about 4 s per file at 10,000 Assets, so about 5 hours for a 10,000-file run. Days for 50,000. A million is out of reach.

**Suggested fix.**
- Look the digest up through an index: size plus SHA-256 in SQL, with the overlap rule kept for other algorithms.
- Then re-measure at 10k and 100k files.

The metadata stream doesn't have this problem (above), so this is the first bottleneck an archive-scale trial will meet.

### IR04. Calibre's `metadata.opf` is planned as a format

**Problem.** The OPF reader reads a calibre book folder's `metadata.opf` like any other file. It is then grouped as a format of the book.

- If its title, authors and languages agree with the book file, the book gets an `opf` Manifestation and Item beside its EPUB.
- If they don't, it becomes a separate book. In the trial, `Minimal Fixture — Ada Example [opf]` was planned apart from the folder's EPUB, whose own metadata differed.
- `cover.jpg` and `metadata.db` were skipped as `no_metadata_reader`.

**Workaround for trials.** Pass `--extensions` with the book formats and without `opf`.

**Suggested fix.** Treat `metadata.opf`, and `cover.jpg` beside a book, as sidecars of the folder's book rather than formats. When present, the OPF could be the folder's preferred metadata source. This overlaps the [Calibre compatibility plan](../calibre_compat/README.md), and is a decision for that plan rather than a reader change.

### IR05. Ebook files that are also ZIP containers are catalogued twice

**Problem.** Mixed ingest expands ZIP-format files, including `.pmlz` and `.txtz`, into their own read-only Stores and adopts their members as Assets. The embedded-metadata step on the source Store also reads the container as a file.

- `zip_md_test_file_3.zip` was planned as a format of a MOBI's book, through the ZIP reader.
- `pmlz_md_test_file_1.pmlz` became its own book.
- Running `ingest metadata` on each container Store then plans the members again.

In the trial, the ZIP's member was byte-identical to an EPUB already attached, so it was skipped. Distinct members would have become second books.

**Suggested fix.** Decide per format whether a file is a book or a container. Either skip expanded containers in the source Store's plan, or skip members of a container that was itself planned as a format, and report which was chosen.

### IR06. Smaller irritants

- **No damage flag.** A truncated EPUB (its first 20,000 bytes) still yielded its OPF and was planned and written as an ordinary book. A `file_damaged` or `partial_read` flag, from a cheap container check, would let review catch it.
- **A misleading failure line.** When a run completes with only non-fatal issues (exit code 1), [`ingest_mount.py`](../../src/LiuXin_alpha/surfaces/cli/storage_commands/ingest_mount.py) (line 93) prints "Read-only ingest exited unsuccessfully; no writable fallback was run." It reads as a failure even though everything was catalogued.
- **Schema warnings on stderr.** Every CLI and terminal invocation prints seven `Warning - … interlink …` lines from [`database_generator.py`](../../src/LiuXin_alpha/databases/database_driver_plugins/SQL/database_generator_frbr/database_generator.py) (lines 1027 and 1316). They bury the real output.
- **Hidden subcommand.** `liuxin ingest` accepts a `formats` subcommand that its help doesn't describe.
- **RAR needs an extractor.** Members of a compressed RAR are indexed but not adopted until `--rar-extractor-exe` is set.

## Follow-up 2026-12-05: fixes for IR01–IR03

Branch `ingest-trial-fixes-20261205`, stacked on this review's branch, which itself starts from `main` at `814a59c5`. All three fixes are validated locally and not merged.

### IR02. Resolved

`ingest.metadata.apply` now asks [`_ingest_storage`](../../src/LiuXin_alpha/core/program_services/ingest.py) for its StorageManager.
- When the library was opened without one, it calls the existing `Database.bootstrap_storage_manager(startup_on_add=False, strict=True)`.
- The database then owns the manager and closes it with itself, and later applies in the same Core reuse it. No Store is started.
- A load failure becomes a `CoreDispatchError` that says why.

The stream applies through the same command, so it is fixed too. The terminal keeps its fast start.

**Test:** `test_apply_loads_stores_when_core_was_opened_without_storage` opens Core with `enable_storage_manager=False`, then runs a dry run and two applies. It fails without the fix.

### IR01. Resolved

A new pure module, [`embedded_metadata/identifiers.py`](../../src/LiuXin_alpha/ingest/embedded_metadata/identifiers.py), sorts each format's identifiers before anything is written.
- Each one is checked as the catalogue would check it: the scheme must be in `MANIFESTATION_IDENTIFIER_SCHEMES` (or be generic `isbn`), and the value must pass `normalise_identifier_pair`. Repeats are dropped.
- `mobi-asin`, `amazon` and `amazon_xx` are stored as `asin` when the value has ASIN shape (`[A-Z0-9]{10}`).
- **Apply:** the rest are listed under `not_stored` as `identifier: scheme=value (reason)` and are never written.
- **Dry run:** the book is flagged `identifiers_not_stored`.

The original trial's MOBI and AZW3 `mobi-asin` values turned out to be calibre UUIDs. They are now reported as `not an ASIN`, not stored as ASINs.

**Test:** `test_identifiers_without_a_place_are_reported_not_fatal` covers `goodreads`, `amazon`, `doi`, a UUID-valued `mobi-asin` and a bad ISBN. Without the fix both books fail; with it, both are created and the right notes are reported.

### IR03. Resolved, plus a second scan

The fix found two whole-catalogue scans per new file, not one.
- `_find_asset_locked` called `sorted(self._assets)`, which loads every Asset, and then re-read each one.
- The live-location check in both `adopt_location` and `_add_replica` loaded every Replica.

A new module, [`database_lookups.py`](../../src/LiuXin_alpha/storage/storage_manager/database_lookups.py), adds `StorageRowLookups` and two mapping subclasses, `AssetRecordMapping` and `ReplicaRecordMapping`:
- `asset_ids_with_digests` reads candidate IDs through the indexed `digital_asset_hash_sha256` column, and `digital_asset_hash_blake3`;
- `replica_ids_at` reads through the unique `(asset_replica_store_id, asset_replica_storage_key)` index.

The manager still applies its full matching rule to each candidate, so results are unchanged.
- The candidate set is a superset of the matches: any match shares at least one (algorithm, value) pair.
- When the evidence includes an algorithm with no mirror column, the lookup returns None and the old scan runs.
- In-memory managers, whose plain dicts have no lookup, also keep the scan.

**Test:** `test_asset_lookup_reads_only_digest_candidates` adds a 41-file tree to a catalogue already holding 40 Assets, one file a byte copy of an existing one.
- It counts Asset record reads and whole-table Replica loads.
- With the fix: 42 Asset reads, and at most 5 Replica loads.
- Without the Asset lookup: 4,802 reads. Without the Replica lookup: 84 loads.

**Measurements:** same container and same generated files as the original.

| Run | Before | After |
| --- | --- | --- |
| 600 generated EPUBs, empty catalogue | 93.3 s | 27.0 s |
| 120 new files, empty catalogue | 8.1 s | 6.1 s |
| The same 120 files, 600-Asset catalogue | 35.3 s | 6.4 s |

Cost per file is now flat in catalogue size at this scale. It still needs a run at 10k and 100k files before an archive-scale claim. The `database_mappings.py` and `database_repository.py` size ceilings in `test_storage_manager_composition.py` are unchanged. The new module has its own ceiling of 150 lines.

### IR07. A bad ISBN makes the dry run's Work check raise

Found while testing IR01.

**Problem.** A format whose only identifier is an invalid ISBN, `123` in the test, makes the Work matcher raise `ValueError: invalid ISBN: '123'`.
- The book is flagged `match_error`, with that reason in its Work check, and is still planned and written.
- But its Work check doesn't run, so a real duplicate would go unflagged.

**Suggested fix.** Offer the matcher only the identifiers that pass `normalise_identifier_pair`.

### Validation

Validation ran under Python 3.13, with the view described in [Method](#method). Failure sets were compared with `main` run the same way.

| Check | Result |
| --- | --- |
| `tests/ingest`, `tests/storage/ingest`, `tests/storage/api`, `tests/storage/api2` | 432 passed, 14 skipped |
| The rest of `tests/storage` | Failures identical to `main`: all squashfs-tools or backup-environment cases |
| `tests/library`, the CLI ingest and init files, and `tests/core` program API and service contracts | 105 passed, 1 skipped |
| Layer-direction and modern import-cycle checks | Pass |
| Doc-link, docstring-ownership and repository-hygiene tests | Pass |
| Docstring audit of the touched files | No new findings |
| mypy, on the touched packages | The same 7 errors as `main` |
| pyright, on the touched files | 0 errors |
| ruff 0.16.5 format and lint | Formatted; the remaining lint findings are all on `main` |

**End-to-end rerun.** The original trial was rerun on a fresh system root, without `--enable-storage-manager`.
- The dry run flagged book 6 `identifiers_not_stored`.
- Apply created all 24 books, with 2 identifiers reported under `not_stored`.
- A second apply skipped all 24.
- A stream over a ZIP Store added its 2 books.

## Follow-up 2026-12-06: IR06

Branch `ingest-irritants-20261206`, stacked on `ingest-trial-fixes-20261205`.

### Damaged files are flagged

The new [`embedded_metadata/integrity.py`](../../src/LiuXin_alpha/ingest/embedded_metadata/integrity.py) runs after the reader, on the stream it already has open. Its checks are cheap and structural:

| Format | Check |
| --- | --- |
| ZIP-based (EPUB, KEPUB, DOCX, ODT, CBZ, HTMLZ, TXTZ, PMLZ, FBZ, ZIP) | The central directory must parse, and every member must lie inside the file |
| PDF | An `%%EOF` marker in the last 2 KiB |
| Palm database (MOBI, AZW, AZW3, AZW4, PRC, PDB) | The record table must be complete, and no record may start past the end |
| Any format | Not empty |

Damage is stored on the format as `damage`, and the book is flagged `file_damaged`. The check never fails a file, and the book is still planned.

- **Trial corpus:** of its 59 files, exactly the 3 broken ones were flagged.
- **Truncations:** the corpus's MOBI, AZW3, PDF, EPUB and DOCX cut to 50% and to 95% were all caught.
- **The trial's own file:** `broken/truncated.epub` is now flagged with `ZIP container is damaged: File is not a zip file`.
- **Limit:** nothing is decompressed, so damage inside an intact archive can pass.

**Test:** `test_damaged_files_are_flagged_but_still_planned`. It fails without the check.

### The read-only launcher explains its exit status

[`ingest_mount.py`](../../src/LiuXin_alpha/surfaces/cli/storage_commands/ingest_mount.py) prints one note per status:

| Exit | Note |
| --- | --- |
| 1 | Completed with issues, preflight not ready, or a failed run; points to the report and `liuxin ingest runs issues` |
| 2 | Ingest never started, and no writable fallback was run |
| 130, 143 | Cancelled; work already recorded is kept, and `liuxin ingest runs resume` continues |
| Anything else | Reported with its code |

A successful run prints nothing.

**Test:** `test_launcher_explains_each_exit_status`.

### The schema warnings: a correction and the causes

**Correction.** The original finding said every command prints them. They are printed only when a schema is generated: `liuxin init`, any new catalogue (tests included), and a fresh PostgreSQL schema. Opening an existing catalogue, ingesting and the terminal print none.

There were two causes in [`interlink_table_requests.toml`](../../src/LiuXin_alpha/databases/database_driver_plugins/SQL/database_generator_frbr/interlink_table_requests.toml):

1. **A duplicated forbidden pair.** `(comments, human_agents)` was declared twice. The second entry was a copy-paste whose rationale named the "org agents sidecar". It is removed; the generator already kept the first.
2. **Six link tables beside a direct FK, on purpose:**
   - `expressions`–`languages`, with `translation` and `comments_in` types;
   - `files`–`folders`;
   - `files`–`stores`, with `primary` and `squashfs_designation` types;
   - `folders`–`stores`;
   - `images`–`items`, with `cover` and `contained_in` types;
   - `languages`–`works`.

   `allow_redundant_links` defaults to true, so these tables exist, and the warning fired on deliberate design every time. Entries can now declare `redundant_with_fk = true`, and the six do. The generator still warns about an undeclared duplicate, and now also about a declaration whose FK edge no longer exists.

**Effect on the schema.** A new SQLite catalogue's 1,272 schema objects are byte-identical before and after. PostgreSQL reads only `interlinks`, ignores the new key, and is unaffected.

**Tests:**
- `test_shipped_schema_generates_without_warnings` fails on `main`'s TOML;
- `test_redundant_with_fk_declaration_quiets_only_real_duplicates`.

### Validation

Under Python 3.13 with the view described in [Method](#method):

| Check | Result |
| --- | --- |
| `tests/databases/test_frbr_*.py`, `tests/scripts/test_verify_wheel_install.py`, `tests/ingest` and `tests/surfaces/test_cli_ingest_mounts.py` | 376 passed, 19 skipped |
| End-to-end rerun on a fresh system root | `init` printed no warnings; the exit-1 run printed the new note; the truncated EPUB was flagged |

## Follow-up 2026-12-06: IR04

Branch `ingest-opf-sidecars-20261206`, stacked on `ingest-irritants-20261206`.

**Fix.** [`embedded_metadata/sidecars.py`](../../src/LiuXin_alpha/ingest/embedded_metadata/sidecars.py) decides whether an OPF is a book or a description of one, by structure rather than file name:
- An OPF is a book when its spine has at least one `itemref` naming a manifest item, as in an unpacked OEB or EPUB.
- Calibre's `metadata.opf` has no spine entries, at most a cover `<guide>` reference, so it is a metadata sidecar.

`read_file` checks each `.opf` before reading it. A sidecar becomes a `FileSkip`, counted in the plan's `files_skipped` as `metadata_sidecar`, and is never planned as a format or a book.

The parse is bounded and safe: no entities, no network, 2 MiB at most. Anything that doesn't parse as a package document is left to the reader, as before.

**Evidence.**
- **Trial corpus:** the plan goes from 24 books to 22, with `metadata_sidecar: 2`.
  - The `01_minimal` folder's EPUB is now planned alone, with no `opf` format.
  - The `04_unicode_chaos` folder holds a `metadata.opf` and no book file, and no longer yields a phantom book.
- **Test:** `test_calibre_metadata_opf_is_a_sidecar_not_a_format` covers a calibre folder (EPUB, `metadata.opf`, `cover.jpg`) beside an unpacked OEB whose OPF has a spine. It fails without the check.
- **Suite:** `tests/ingest` gave 167 passed and 11 skipped.

**Note.** `sync store`'s default extensions don't include `opf`, so this only arose through mixed ingest, which registers every file.

**Decision, 2026-12-06: prefer calibre's sidecar.** Three options were considered:
1. ignore sidecars;
2. prefer the sidecar's metadata for the folder's book, keeping the embedded values for review;
3. record the sidecar as a second, lower-precedence source.

The owner chose option 2 for calibre libraries, and asked for them to be detected automatically. Implemented on the same branch:

- **Detection** ([`sidecars.py`](../../src/LiuXin_alpha/ingest/embedded_metadata/sidecars.py)):
  - an OPF is classed as a book, a sidecar, or a sidecar with calibre markers (namespace, `calibre:` meta, `calibre` identifier);
  - a `metadata.opf` sidecar is calibre's when it is inside a folder tree whose root holds `metadata.db`, or when it carries those markers;
  - other sidecars are still skipped.
- **Planning:**
  - a calibre sidecar is read with the OPF reader, with the role `metadata_source`;
  - its folder becomes one book with all its formats, whatever their embedded titles;
  - book-level values (names, date, description, the Work check) come from the source, and each format keeps its embedded values;
  - the plan records the source as `metadata_source`;
  - flags: `metadata_from_sidecar` on every such book, and `embedded_metadata_differs` when a format's title or authors disagree with it;
  - a source with no readable format in its folder is skipped as `metadata_sidecar`.
- **Apply:**
  - the Work's title, sort strings and description come from the source;
  - its date goes on every Manifestation;
  - its identifiers join each format's own, under the IR01 rules;
  - its unstorable identifiers are reported once.
- **Not stored yet:** `cover.jpg`, which still waits on a cover write path.

**Evidence for the decision:**
- **Trial corpus:** 22 books, all created on apply.
  - The `01_minimal` book is now "Minimal Fixture" by Ada Example, from its sidecar, flagged `embedded_metadata_differs` because the EPUB inside says "Twenty Thousand Leagues…".
  - The `04_unicode_chaos` sidecar, which has no book beside it, is skipped.
- **Test:** `test_calibre_library_books_take_their_metadata_from_metadata_opf` covers:
  - a library root with `metadata.db`, and a book folder with two EPUBs whose embedded titles disagree;
  - a sidecar that supplies the title, author, date, publisher, description, tags, an ISBN and a Goodreads ID;
  - an orphan sidecar;
  - a copied-out folder whose sidecar is recognised by calibre markers.

  The test checks the plan, the Work title, both Manifestations' 1823 year, the ISBN on both, the description, and the Goodreads ID under `not_stored`. It fails when calibre sidecars are treated as plain ones.
- **Suite:** `tests/ingest` gave 168 passed.

## Follow-up 2026-12-06: IR07

Branch `ingest-isbn-match-20261206`, stacked on `ingest-opf-sidecars-20261206`.

**Fix.** `check_work` in [`planning.py`](../../src/LiuXin_alpha/ingest/embedded_metadata/planning.py) now offers the Work matcher only the identifiers whose values pass `normalise_identifier_pair`.
- Unknown schemes still pass, since the matcher accepts them.
- Malformed values of known schemes are left out. That covers a bad ISBN checksum, and also a malformed DOI or UUID, which raised in the same way.
- The book is still flagged `identifiers_not_stored` for those values.

**Test:** `test_a_malformed_identifier_does_not_stop_the_work_check`. It catalogues *Frankenstein*, then plans a copy whose only identifier is ISBN `123`. The copy's Work check now runs and flags `possible_duplicate_in_catalogue`; before, it ended in `error` and `match_error`. The test fails without the fix.

## Follow-up 2026-12-06: IR05

Branch `ingest-zip-books-20261206`, stacked on `ingest-isbn-match-20261206`.

**Decision (owner, 2026-12-06):**
- Single-book formats are a single format and are never expanded.
- Other ZIP files are judged by heuristics, such as whether they contain EPUBs or other book formats.

The existing but unused `is_zip_archive_book`/`is_comic` helpers in `file_formats/compression/compressed_ebooks.py` were the starting point.

**Fix.**

- **Single-book formats are terminal.** Mixed ingest's terminal suffixes now cover every format in `BOOK_EXTENSIONS` except `zip` and `rar`. Before, PMLZ, TXTZ, KEPUB, OEBZIP, AZW4 and others were missing, so their ZIP signature got them expanded.
- **The `.zip` heuristic.** The new `classify_archive_members` (beside the old helpers) decides from member names:

  | Members | Verdict |
  | --- | --- |
  | HTML or XHTML pages with their stylesheets, images and package files, as calibre's ZIP output writes them | One book, not expanded |
  | Only images (a comic, as calibre reads it) | One book, not expanded |
  | Any standalone book format: EPUB, PDF, MOBI, DOCX, plain text, PML and so on | Container, expanded |
  | A nested archive, or anything unrecognised | Container, expanded |

  The first heuristic tried also called a single text file plus images one book. Plain text is a book format in its own right, so a ZIP holding one (Project Gutenberg's `12345.zip`) is a container: expanding it catalogues the text as the book, with nothing lost.
- **Mixed ingest** reads only the archive's central directory, through the existing range reader (`_zip_is_one_book`). An unknown size or unreadable directory keeps the old behaviour. `--expand-ebook-containers` still expands zipped books.
- **The dry run** ([`embedded_metadata/archives.py`](../../src/LiuXin_alpha/ingest/embedded_metadata/archives.py)):
  - a container `.zip` is skipped as `archive_container`, since its members are planned from its own Store;
  - a book `.zip` is read as a format;
  - the ZIP reader only knows packaged ebooks, so when it finds none, the main member (an OPF, else the largest HTML page) is read with the existing readers. The readers themselves are unchanged.

**Evidence.**

| Trial file | Before | After |
| --- | --- | --- |
| `zip_md_test_file_1.zip` (calibre ZIP output: split HTML pages and CSS) | Expanded into its own Store, and a read failure as a format | Not expanded; planned as one book, "20,000 Leagues Under the Sea", from its main page |
| `zip_md_test_file_2.zip` (three `.txt` files) | Expanded, and a read failure as a format | Still expanded; the archive is skipped |
| `zip_md_test_file_3.zip` (one EPUB) | Expanded, and also planned as a format | Still expanded; the archive is skipped |
| `.pmlz` and `.txtz` | Expanded into Stores | Not expanded |

The plan's failures are now only the genuinely unreadable files: the empty MOBI, the fake PDF, and the RAR with no extractor.

**Tests:**
- `test_classify_archive_members`, covering 12 member lists, and `test_main_book_member_prefers_package_then_largest_page`;
- `test_zip_holding_one_book_is_a_format_and_others_are_expanded`, where 2 of 6 archives are expanded;
- `test_a_zipped_book_is_planned_and_a_container_zip_is_skipped`.

The last two fail without their fixes.

**Validation:**
- `tests/storage/ingest`, `tests/ingest`, `tests/file_formats/compression`, the four CLI ingest/init files and the ZIP metadata reader's tests gave 281 passed and 16 skipped;
- the existing nested-container tests still pass unchanged.

**Not covered:** RAR archives. A `.rar` is still expanded when an extractor is available, as before.

## Notes for trials

- Run from a clean `main` checkout or worktree.
- Until IR03 is fixed, keep each trial catalogue to about 2,000 files.
- Until IR02 is fixed, start the terminal with `--enable-storage-manager` for `--apply` and `--stream`.
- Until IR01 is fixed, dry-run first and check the plan's identifier schemes before applying.
- For calibre libraries, leave `opf` out of `--extensions` (IR04).
- Sources are adopted in place into an unmanaged Store, so the source must stay mounted for its Replicas to stay readable.
- Covers, series positions and second languages are reported under `not_stored`, as [documented](../ingest/embedded-metadata.md#not-stored-yet).

Return to [architecture and reviews](README.md).

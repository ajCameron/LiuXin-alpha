# Ingest readiness review — 2026-12-05

Status:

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
| IR01 | Most identifier schemes make the whole book fail at apply | Blocks real collections | Open |
| IR02 | Apply and stream need `--enable-storage-manager`, which nothing says | Blocks first use | Open |
| IR03 | Mixed ingest scans every Asset for each file | Blocks archive scale | Open |
| IR04 | A calibre library's `metadata.opf` is planned as a book format | Wrong records | Open |
| IR05 | Ebook files that are also ZIP containers are catalogued twice | Duplicate records | Open |
| IR06 | Smaller trial irritants | Minor | Open |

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

## Notes for trials

- Run from a clean `main` checkout or worktree.
- Until IR03 is fixed, keep each trial catalogue to about 2,000 files.
- Until IR02 is fixed, start the terminal with `--enable-storage-manager` for `--apply` and `--stream`.
- Until IR01 is fixed, dry-run first and check the plan's identifier schemes before applying.
- For calibre libraries, leave `opf` out of `--extensions` (IR04).
- Sources are adopted in place into an unmanaged Store, so the source must stay mounted for its Replicas to stay readable.
- Covers, series positions and second languages are reported under `not_stored`, as [documented](../ingest/embedded-metadata.md#not-stored-yet).

Return to [architecture and reviews](README.md).

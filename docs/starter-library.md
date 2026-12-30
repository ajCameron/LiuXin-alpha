# Try LiuXin with a public-domain starter library

Updated **2026-12-19**. This guide describes the eight-book collection prepared
on 18 December 2026 for hands-on import, metadata, retrieval and conversion trials.

> **PRE-ALPHA — use a disposable library.** Keep the downloaded originals unchanged
> and experiment with copies. The checks below establish a starting point for
> this collection, not production readiness or coverage of every plugin.

## Get the collection

The prepared collection is a **separate local development artifact**. The books,
catalogue, reports and helper scripts are not bundled with the LiuXin wheel or
this repository, and there is no published collection download at present.
The maintainer's copy is at:

```text
/mnt/c/dev/artifacts/liuxin-hands-on-library-2026-12-18
```

If you have that collection, follow [Open the prepared library](#open-the-prepared-library).
If you do not, use the source table below to gather an equivalent set of books,
keep their notices and hashes, and follow the [local-ingest guide](local-ingest.md)
to register your working copies. A fresh registration does not create the
prepared collection's eight-book catalogue or its helper scripts.

LiuXin needs Python 3.14 or newer and its plugin SDK. Follow the repository's
[local setup instructions](../README.md#local-setup) before using an installed
environment. The collection's `reports/environment.json` records the package
versions used for the original validation.

## Books, formats and source rights

The collection contains **eight works, 14 working files and 13 unique files**, in
English, French and German. The working files total 5,031,988 bytes, approximately
5 MB. There are nine EPUB copies, two TXT files and one each of PDF, MOBI and
HTMLZ; one of the EPUBs is an intentional exact duplicate.

| Work | Author | Language | Formats | Source |
| --- | --- | --- | --- | --- |
| Alice's Adventures in Wonderland | Lewis Carroll | English | EPUB, TXT, HTMLZ, MOBI, PDF | [Gutenberg 11](https://www.gutenberg.org/ebooks/11) |
| Frankenstein | Mary Wollstonecraft Shelley | English | EPUB | [Gutenberg 84](https://www.gutenberg.org/ebooks/84) |
| The Adventures of Sherlock Holmes | Arthur Conan Doyle | English | EPUB | [Gutenberg 1661](https://www.gutenberg.org/ebooks/1661) |
| On the Origin of Species | Charles Darwin | English | EPUB | [Gutenberg 1228](https://www.gutenberg.org/ebooks/1228) |
| Pride and Prejudice | Jane Austen | English | EPUB | [Gutenberg 1342](https://www.gutenberg.org/ebooks/1342) |
| Moby Dick; Or, The Whale | Herman Melville | English | EPUB | [Gutenberg 2701](https://www.gutenberg.org/ebooks/2701) |
| Madame Bovary | Gustave Flaubert | French | EPUB | [Gutenberg 14155](https://www.gutenberg.org/ebooks/14155) |
| Die Verwandlung | Franz Kafka | German | EPUB, TXT | [Gutenberg 22367](https://www.gutenberg.org/ebooks/22367) |

The saved Project Gutenberg catalogue records label each selected work
**“Public domain in the USA.”** The chosen editions are in their original
languages. Preserve their source and licence notices; this collection does not
relicense the files as CC0 or assert worldwide public-domain status. See
[Project Gutenberg's licence guidance](https://www.gutenberg.org/policy/license.html)
when choosing editions or reusing files in another jurisdiction.

The original build used the [Old Dominion University mirror](https://mirror.cs.odu.edu/gutenberg-epub/)
and the [GWDG mirror for Alice's PDF](https://ftp.gwdg.de/pub/misc/gutenberg/1/11/).
Automated fetching should follow Gutenberg's
[robot-access guidance](https://www.gutenberg.org/policy/robot_access.html)
and [mirror list](https://www.gutenberg.org/MIRRORS.ALL). The collection's
`manifest.json` records each exact download URL, size, SHA-256 and original/working
path; `sources/` retains the RDF records. Remote editions can change, so the
saved bytes and hashes define the reproducible fixture.

Original ebook bytes were retained. Alice's HTML ZIP was renamed to `.htmlz`
without changing its contents. Pride and Prejudice uses the smaller text EPUB;
Alice supplies illustrations. The duplicate is a separate copy named
`working-books/duplicate-case/Àlice — deliberate exact duplicate.epub`.
No deliberately damaged files were included.

## What is already in the catalogue

The initial catalogue contains eight Works, eight Manifestations and eight
Items, one for each EPUB. Authors and the three languages were recognised,
and the EPUB import plan had no review flags.

All 13 unique files have managed active copies. The five additional formats
are registered but are not attached to catalogue Items yet; they are available
for later import and metadata-cleanup exercises. The two identical Alice EPUB
source copies share one logical Asset while retaining separate source locations.

There are three separate steps in this build:

1. Register the working directory as an unmanaged Store. This records file
   identities and locations without copying or creating bibliographic records.
2. Read embedded metadata, review the EPUB-only plan, and apply it to create
   the catalogue records and Item-to-Asset links.
3. Create managed active copies in the primary Store. Normal
   `Library.read_file` retrieval selects active Replicas, so unmanaged
   registration alone is not enough for that retrieval path.

The collection's `tools/seed.py` records these steps using the Library and
metadata APIs. It is a build helper for this fixture, **not a reset command**.
The [embedded-metadata guide](../dev-docs/ingest/embedded-metadata.md) explains
planning, review and application for other collections.

| Collection path | Purpose |
| --- | --- |
| `originals/` | 13 unchanged source files; preserve these. |
| `working-books/` | 14 independent working copies, including the duplicate. |
| `library/catalogue.sqlite` | The seeded catalogue. |
| `library/catalogue.baseline.sqlite` | Consistent snapshot of the initial catalogue. |
| `library/store/` | Managed copies used by normal retrieval. |
| `library/liuxin-system.json` | System configuration and Store paths. |
| `app-state/` | Collection-local preferences, configuration and scratch files. |
| `manifest.json`, `SHA256SUMS`, `sources/`, `SOURCES.md` | File provenance, hashes and source notices. |
| `reports/` | Registration, import plans, apply results and validation evidence. |
| `output/` | Destination for experimental exports and conversions. |
| `tools/` | Collection-specific launcher, build and fresh-copy helpers. |

## Open the prepared library

The following commands assume the separate collection is present. Replace the
example paths with its location and the **absolute path** to Python in your
installed LiuXin environment:

```bash
export LIUXIN_TEST_LIBRARY=/path/to/liuxin-hands-on-library-2026-12-18
export LIUXIN_PYTHON=/path/to/liuxin-venv/bin/python
cd "$LIUXIN_TEST_LIBRARY"

python3 tools/liuxin.py status
python3 tools/liuxin.py catalog entity list works
python3 tools/liuxin.py catalog search Alice --table works
```

Expect eight Works in the list and one Alice search result. The wrapper selects
this catalogue and keeps application state in `app-state/`. `LIUXIN_PYTHON`
selects the runtime; the system `python3` merely launches the wrapper. If the
variable is omitted, the wrapper tries the original temporary validation
environment under `/tmp/liuxin-sdk-fixes-20261218/`, which may no longer exist.

The catalogue and manifest contain absolute Store paths. Moving the directory
requires updating those paths; setting the shell variable alone does not relocate
the catalogue's Stores. Keep the original location for the first session.

Start the read-only browser interface:

```bash
python3 tools/liuxin.py serve web --host 127.0.0.1 --port 8766
```

Open the [book list](http://127.0.0.1:8766/tables/works), then stop the server
with Ctrl-C when finished. This is a read-only browsing surface; use the
metadata/file commands for editing exercises. The launcher supplies an explicit
database selector for `serve`, because the tested adapter did not forward the
system-root selector to the web application.

## Run a first hands-on session

1. **Browse and retrieve.** Check all eight titles, their authors and language
   tags. Retrieve an EPUB, then inspect Alice's illustrations and chapter
   navigation, French/German characters, and a longer book such as Moby Dick.
2. **Review other formats.** Inspect `reports/all-formats-plan.json` before
   attaching the additional files. Compare their titles and authors against
   the EPUB baseline and the source records. Do not apply that initial full
   plan to the already seeded library: its create decisions predate the EPUB
   import and could create unwanted duplicate Works.
3. **Edit a disposable copy.** Make fresh copies as shown below. Read embedded
   metadata, change a title or author, write a new output artifact, and read
   it back. See the [metadata CLI guide](../dev-docs/metadata/metadata-cli.md)
   for embedded writes, catalogue edits and output options. Avoid rewriting
   registered source locations in place: their stored digests would describe
   the old bytes until explicitly reconciled.
4. **Convert and export.** Put results in `output/`. Check text, navigation,
   images and metadata in each result. Consult the
   [operational CLI guide](../dev-docs/surfaces/operational-cli.md) and
   `python3 tools/liuxin.py convert --help` for available operations.
5. **Close and reopen.** Repeat the scoped search and file retrieval. Record
   the input filename/hash, package versions, command, expected result,
   observed result and relevant report when something differs.

Conversion, export, metadata editing and coverage of every ported plugin were
**not** part of the completed collection-building checks. Those are the next
hands-on exercises, not claims made by this baseline.

## Repeat with fresh copies

From the collection directory, choose a destination that does not already exist:

```bash
python3 tools/fresh_copies.py /tmp/liuxin-next-import-trial
```

The helper verifies the preserved originals, makes independent copies including
the duplicate, and refuses an existing destination. It does not copy or reset the
catalogue. Use that new corpus for another disposable import trial.

To check the starting working files:

```bash
sha256sum --check SHA256SUMS
```

To rerun the complete baseline retrieval check:

```bash
python3 tools/liuxin.py --script tools/seed.py verify
```

Verification expects exactly eight Works, unchanged original and working-file
hashes, and all 13 unique Assets to be retrievable. It will fail after experiments
that deliberately change those expectations. Preserve `originals/` and make
fresh copies instead of treating every changed checksum as a reader defect.

The baseline SQLite snapshot contains the catalogue, not the ebook files or a
complete system backup. Restore it only with all LiuXin processes using this
library stopped, with the original Store paths and corresponding files still
present. Original and managed copies on the same disk do not constitute a
separate backup.

## Recorded results and known limitations

These are observations from **18 December 2026**, not assertions that later
versions have the same behaviour. Evidence remains in the separate collection's
`reports/` directory.

| Check | Recorded result | Evidence in the collection |
| --- | --- | --- |
| Metadata reading | 13 unique files read; zero reader failures. | `all-formats-plan.json` |
| EPUB plan and apply | Eight books, no review flags; eight Works created. | `epub-plan.json`, `epub-apply.json` |
| Close/reopen and retrieval | All 13 Assets returned their original SHA-256 digests; SQLite integrity passed. | `verification.json` |
| CLI browsing | Eight Works listed; scoped Alice search returned one match. | `catalogue-list.stdout.log`, `catalogue-work-search.stdout.log` |
| Browser book list | HTTP 200 with expected titles; test server stopped afterwards. | `web-check.json` |
| Fresh-copy helper | 14 matching copies; existing destination refused. | `fresh-copy-check.json` |

The full-format plan proposes **12 books for eight source works**. Alice EPUB
and MOBI group together but have differing fields and an identifier that is not
stored on a Manifestation. HTMLZ falls back to its filename and has no recognised
author. The PDF names `Chuck` as author and includes `by Lewis Carroll` in its
title. Plain-text titles retain the Gutenberg heading; Kafka TXT lacks a
recognised author and language. These are useful review cases, not a completed
diagnosis of each reader.

| Observed limitation | Practical consequence |
| --- | --- |
| Unrestricted `catalog search Alice` failed on ambiguous type-vocabulary row identification in `search.global`. | Fixed on 2026-12-30: without `--table` it searches books, people, tags and whatever else people write. |
| `serve` did not forward the system-root selector. | The collection wrapper supplies `--database` for this command. |
| The all-schema web home did not respond within the smoke-check timeout. | Open `/tables/works` directly. The timeout was not a completed performance diagnosis. |
| Storage reports 13 `backup_policy_violation` warnings, one per Asset. | Active copies exist, but backup Replicas are not configured. `doctor` returning `ok: true` does not mean storage has no warnings. |
| The Windows-mounted filesystem reports permissive manifest permissions. | This non-secret test manifest is on a development volume; review deployment permissions separately. |
| The optional Magick wrapper was unavailable and a fallback was used. | Metadata reads passed; image editing and conversion remain separate checks. |

For a concise machine-readable record, see `reports/build-summary.json` in the
collection. Preserve the original reports when recording later results so a new
run is distinguishable from this starting point.

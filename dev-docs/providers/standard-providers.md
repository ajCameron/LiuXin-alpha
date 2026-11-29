# Standard Providers and recoverable acquisition

Implementation decision: 2026-11-29. This extends the neutral Provider API; it
does not replace Catalog, Storage, the metadata cache or legacy metadata sources.

## Distribution and ownership

| Contribution | Package | Scope |
| --- | --- | --- |
| `local-files` | `liuxin-alpha` | Explicit file/sidecar snapshot, embedded/external covers, confined reads |
| `opds` | `liuxin-alpha` | OPDS 1.2 Atom and 2.0 JSON navigation, configured search template, public direct assets |
| `gutenberg` | `liuxin-provider-gutenberg` | Local RDF export snapshot and configured public mirrors |
| `openlibrary` | `liuxin-provider-openlibrary` | Works, editions, authors, identifiers and covers |
| `google-books` | `liuxin-provider-google-books` | Public volumes, covers and advertised public-domain downloads |
| `internet-archive` | `liuxin-provider-internet-archive` | Text-item search and public original/derived file advertisements |
| `wikidata` | `liuxin-provider-wikidata` | Multilingual entities, bibliographic identifiers and source statements |
| `calibre` | `liuxin-provider-calibre` | Explicit read-only library snapshots and selected source files |

`external_plugins/standard` is the `liuxin-providers-standard` metapackage. It
installs the six separate service/compatibility distributions alongside the host.
Installation only makes entry points discoverable; it opens no source and starts
no network access. Individual distributions remain independently installable.
Build the host and plugins from the same checkout during this pre-release phase.
No public package-index publication is part of this change.

`providers.api`, the index and HTTP helpers have no Catalog, cache, database,
metadata, Storage, Core or plugin-host dependency. The local-file adapter lives
in `metadata.providers.files` because it reuses metadata readers. Calibre's
adapter lives in its external package and calls the existing, licensed
`utils.calibre_compat` reader. `plugins.provider_builtins` and
`plugins.provider_sources` are explicitly reviewed application host modules.

Providers preserve source assertions and references. A work, edition, volume,
calibre book and file record are distinct entities. Acquiring an advertisement
does not create a canonical Work, merge an ISBN match, promote custom columns,
or attach a Replica automatically. Storage owns the published destination;
Core records source evidence and the independently observed local digest.

## Managed configuration and composition

`ProviderSources` owns a trusted local component directory. The directory must
be outside the source library. Configuration revisions are content addressed;
snapshots and old revisions are retained. Jobs capture the directory, source ID,
configuration revision, selected snapshot/reference and destination intent.
They never serialize a live provider or arbitrary import target. The installed
entry-point name resolves a trusted factory in each worker.

```python
from contextlib import ExitStack
from pathlib import Path
from LiuXin_alpha.plugins.provider_sources import ProviderSources
from LiuXin_alpha.core.factory import create_core

sources = ProviderSources(Path("/srv/liuxin/provider-state"))
sources.configure("local-books", "local-files", {"root": "/srv/books"})
sources.refresh("local-books")  # Explicit local operation; can also be a Core job.
sources.configure("google", "google-books", {"api_key_env": "GOOGLE_BOOKS_KEY"})

with ExitStack() as owner:
    providers = tuple(owner.enter_context(sources.open(name))
                      for name in ("local-books", "google"))
    core = owner.enter_context(create_core(
        database_path="library.sqlite",
        providers=providers,
        provider_sources_directory=str(sources.directory),
    ))
    page = core.query("providers.search", {
        "provider_id": "local-books", "query": "Austen", "limit": 20,
    })
```

Credentials use environment-variable references such as `api_key_env` or
`password_env`. Workers resolve the reference at execution time. Missing
credentials fail explicitly. Managed configuration rejects literal secret
settings and credential-bearing URLs. OPDS search templates may use a query
value consisting solely of `{searchTerms}`. Acquisition job references containing
URL queries are rejected: callers must select a stable, credential-free source
identity. Selected advertisements are re-resolved in the worker; signed download
locations are never placed in job arguments or acquisition receipts.

Source configuration files are application-owned, not a remote arbitrary-path
API. Refresh accepts a configured source ID, not a caller-supplied library path
or download URL. Changing configuration does not silently retarget queued work.
After a refresh, recompose the application-owned provider context to activate
the new snapshot for browsing. Already-open contexts stay pinned.

Snapshot contributions provide an optional
`ProviderPlugin.refresh(provider_id, options, destination, check)` hook. It builds
an atomic snapshot at the host-selected destination, returns a nonempty content
revision, and calls the zero-argument cancellation/deadline callback between
bounded units of work. It does not activate the snapshot itself. The managed host
owns receipt publication and activation; the normal factory opens the selected
snapshot read-only. Gutenberg refresh reads the configured `rdf_archive` locally;
it does not fetch a replacement catalogue implicitly.

## Source behavior

Local files use existing format readers and same-stem/directory OPF sidecars.
They retain repeated metadata assertions, advertise publication/metadata/cover
roles, and extract embedded covers when the reader supplies bytes. The index is
built incrementally into a sibling temporary SQLite database and atomically
replaced. Failed extraction retains the previous snapshot. Identity and
identifier lookups use indexes; text search is a bounded keyset traversal with
SQLite substring filtering, not a full in-memory materialization.

Calibre defaults to `mode="database"`. Close calibre or use a quiescent export
before refreshing. Nonempty WAL/rollback journals are refused. The adapter opens
the source database only as a confined binary file, copies it outside the source,
checks observable file identity before/after, and reads the copy with the
compatibility reader. Source formats and covers are also read-only. Newer
unsupported schemas and invalid databases fail explicitly. There is no repair,
migration, sidecar writing or automatic fallback. `mode="opf"` explicitly reads
OPF-only collections with path identities, without inventing calibre database IDs.

Custom-column definitions are separate `custom-column` records. Values retain
their foreign label and structured JSON; supported scalars also retain bool,
number and repeated-value types. Definition relations do not create native
custom fields. Raw book rows and series assertions preserve compatibility facts
outside the narrow common metadata projection. Missing format files are reported
as `calibre.missing-file` claims and are not advertised as readable assets.
OPF-only mode retains serialized custom metadata too, with `opf-custom-column`
definitions scoped to the sidecar path; it does not equate definitions from
unrelated exports by label alone.

Confined file reads reject escaping paths and symlinks and verify regular-file
handles. On POSIX this uses directory-relative opens and `O_NOFOLLOW`; Windows
also checks the final opened handle path. Publication-file identity is checked
before and after a stream. Embedded cover bytes are checked against their indexed
SHA-256. These checks detect observable source changes; the application must
still provide a quiescent calibre export. They are not a filesystem snapshot.

OPDS browsing follows only requested navigation and continuation links. It has
no full-catalogue enumeration. Source identities, advertisements and opaque page
continuations persist in a SQLite state file scoped to the configured instance.
Pagination detects repeated URLs and caps traversal at 256 pages; runs of empty
pages also have a per-request bound. A root or collection browse does not launch
a recursive crawl. Search is advertised only when a `search_url` template is
configured. Purchase, borrowing, authentication documents, DRM and indirect
acquisition links are not file-download capabilities. Allowed origins are
explicit; Basic credentials go only to the configured feed origin.

Remote service search/lookup pages use live continuations with no snapshot ID.
They can observe upstream changes between requests. None claims complete-service
enumeration. Open Library preserves work/edition/author relations. Google Books
requires a configured API key, isolates it to API requests, and advertises direct
publication downloads only for public-domain volumes. Internet Archive retains
file roles, sizes and digests, excludes known restricted/private files, and may
use official IA shards named by item metadata. A later HTTP denial remains an
error; an advertisement is not a guarantee of access. Wikidata preserves language,
rank, qualifiers, references and raw assertions, and emits partial dates only
when calendar/precision/uncertainty permit it. Its identifier lookup constructs
SPARQL from a fixed property whitelist and an escaped literal; it accepts no
arbitrary caller SPARQL. It advertises no assets.

HTTP metadata has response-size, finite socket-wait and elapsed-read limits,
identity encoding, per-client rate limiting, bounded redirects and no automatic
retry. Cross-origin redirects fail; credentials are never forwarded to them.
The Core job deadline provides the outer acquisition deadline. A blocking socket
read can take up to its configured timeout before cancellation is observed.

## Durable operations and recovery

| Command | Intent | Remote authority |
| --- | --- | --- |
| `providers.acquire.start` | Selected asset `ref`, existing `store_uuid`, create-only `destination_key`, optional `expected_revision`, positive `max_bytes` (default 1 GiB) | `execute` |
| `providers.refresh.start` | Configured local/calibre/Gutenberg `provider_id` | `admin` and `execute` |

Both use the existing Core command UUID, command journal, transactional outbox,
durable executor, job inspection, cancellation and recovery interfaces. Acceptance
is not completion. Existing per-command identity/conflict rules apply. Workers
reopen the captured library and verify its UUID. Acquisitions serialize by Store
UUID and destination key; refreshes serialize by managed directory and source ID.

Acquisition requires Store create-only publication, atomic visibility and
version-conditioned reads. It opens fresh source and Store contexts, checks the
selected revision when supplied, then streams with a byte budget into Storage
staging. It checks source-advertised size and supported SHA-256/SHA-512/SHA-1/MD5
digests (hex or base64) and always computes a local SHA-256. Unsupported digest
algorithms remain source assertions; they are not reported as verified.

The durable phase sequence is `prepared` → `transferring` → `ready` → `published`
→ `complete`. Source cleanup must succeed before `ready` and before publication.
The ready journal contains the local size/SHA-256; the final receipt follows a
version-conditioned read-back from the Store. A crash after publication but
before a receipt is reconciled by independently reading the destination. Matching
bytes prove the observed destination content, not which process originally wrote
it. A conflicting destination is retained and requires review, never overwritten.

Interrupted transfers restart from byte zero only when the retained source facts
contain a revision or supported strong digest. The worker re-resolves and compares
those facts before restarting. An unversioned interruption, changed source,
changed Store configuration, or conflicting destination requires review. A
completed receipt remains inspectable; replay verifies its destination again.
Cancellation before publication aborts the current staging session. Process death
may leave backend staging files; Storage's explicit maintenance owns their cleanup.

Refresh builds a deterministic operation snapshot and records a separate receipt
before activating it. Replay can complete a lost activation without rebuilding a
completed snapshot, and replay of an older completed refresh does not roll back a
newer active snapshot. Old snapshots remain available to pinned jobs. No automatic
snapshot garbage collection is introduced in this delivery.

## Validation and live gates

Fast coverage lives in `tests/providers`, `tests/core/test_provider_jobs.py`, and
the existing Core command/outbox/recovery tests. It includes malformed identities,
cursor binding, snapshot replacement, partial dates, private/indirect assets,
credentials, read-only calibre evidence, symlink escapes, source mutation,
digest/length/cleanup failures, create-only conflicts, cancellation, and real
subprocess exits at six acquisition boundaries.

The 100,000-record index test has explicit memory and indexed-query assertions:

```bash
LIUXIN_RUN_PROVIDER_SCALE=1 PYTHONPATH=src python -m pytest -q \
  tests/providers/test_indexes.py::test_large_index_bounded_memory_and_query_plan
```

Live tests are separate from ordinary CI. Select exactly one service:

```bash
LIUXIN_RUN_LIVE_PROVIDER_TESTS=1 LIUXIN_LIVE_PROVIDER=openlibrary \
  python -m pytest -q tests/providers/test_live_services.py
```

Install the selected package first. Other selections are `google_books`,
`internet_archive`, `wikidata`, and `opds`. Google additionally requires
`LIUXIN_LIVE_GOOGLE_BOOKS_KEY`; OPDS requires `LIUXIN_LIVE_OPDS_URL`. The subprocess
has a 75-second deadline, at most five GET requests including redirects, 512 KiB
per metadata response, 8-second socket waits, and at most 128 KiB for one advertised
small asset. It does not attempt an asset with unknown/oversized advertised size.
Once opted in, network/authentication failures fail the test; they are not skips.
Gutenberg retains its separate, existing two-request live harness. Never describe
metadata-only live success as a verified file acquisition.

The installed-package check is separate from source-path tests. Build all eight
distributions (host, six external providers, bundle) into one wheel directory,
install `liuxin-providers-standard` into a fresh virtual environment using that
directory, then run:

```bash
LIUXIN_PROVIDER_INSTALLED_PYTHON=/path/to/fresh-venv/bin/python \
  PYTHONPATH=src python -m pytest -q tests/providers/test_distributions.py
```

The probe runs with `-I`, checks all eight contributions and nine configured
instances, rejects network attempts, and inspects installed licence files and
private-handoff exclusion. Run Gutenberg's independent `external_plugins/gutenberg/tests`
against that installed environment as well. Recorded delivery evidence and
remaining verification limits are in [the implementation review](standard-providers-review-2026-11-29.md).

## References and licence

These adapters were written for LiuXin against public interfaces. This change
copies no implementation from the private handoff or upstream calibre archive.
Existing host metadata/calibre readers retain their existing licence/provenance.
Each external implementation ships its GPL-3.0-only licence. The private provider
handoff ZIP remains excluded from Git and all distribution build inputs.

Primary references: [OPDS 1.2](https://specs.opds.io/opds-1.2),
[OPDS 2.0](https://specs.opds.io/opds-2.0),
[Open Library search](https://openlibrary.org/dev/docs/api/search),
[Google Books volumes](https://developers.google.com/books/docs/v1/reference/volumes),
[Internet Archive metadata](https://archive.org/developers/md-read.html),
[Wikibase API](https://www.mediawiki.org/wiki/Wikibase/API), and the existing
calibre compatibility reader/schema fixtures in this repository.

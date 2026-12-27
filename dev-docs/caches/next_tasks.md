# Next cache tasks

Updated: **2026-11-22**. Completed slices and remaining cross-module work.

Preserve the ReadCache/Cache split and shared Catalog write ownership. Optimize measured workloads without inventing another catalogue authority.

## CACHE01. Make invalidation responsibility explicit for every write route

**Implemented and reviewed, 2026-11-18.** The
[write-route/lifecycle review](invalidation-and-lifecycle-2026-11-18.md) records
column, shared-link and owned-row bridges, direct Catalog writes, storage record
and relationship publication, migration failure and transaction ownership.
Immediate and deferred reconciliation retain their distinct error contracts.
Extension-table transactions, replaced Item-target links and migration completion
were repaired; Item-role deletion is atomic. The real SQLite/APSW matrix and
writer read/close concurrency checks join the mandatory regression manifest.

Direct writes outside these cache-aware owners still require explicit dependency
invalidation. This does not add global observation of raw SQL or arbitrary
Catalog methods. The review names those boundaries and the existing destructive
lifecycle/descriptor recovery coverage.

**Outer-transaction follow-up implemented, 2026-11-22.** The metadata adapter and
schema-directed writers now share completion guards across threads and all three
cache backends. Reads, reloads and competing writes reject pending publication;
the owner can continue writing until commit or rollback. Guards cover destination
resolution before SQL work, and borrowed raw units reject before mutation.
Database-before-cache lock ordering also covers reads and reloads before the
owner's first edit. The expanded lifecycle run passed 138 cases with six expected skips;
see the [follow-up review](metadata-followups-2026-11-22.md).

The [2026-11-16 review](../architectural_reviews/caches-review-2026-11-16.md)
provides the first concrete repair slice: CR01 orders native custom-field
publication across reentrant receipt listeners; CR02 makes partial refresh failure
recoverable; CR03 prevents partial invalidation from leaving stale query indexes
behind a READY facade. CR01 is repaired by the native registry; CR02/CR03 were repaired on 2026-11-17
with whole-request validation and dirty full-recovery semantics.

**Review follow-up, 2026-11-26.** The [cache review](../architectural_reviews/caches-review-2026-11-26.md)
repairs CR04 (full reloads now read one committed state through
`macros.read_consistently`, without blocking other writers), CR05 (identity
collisions raise `CatalogIdentityConflictError`), CR06 (exact reuse of another
connection's row refreshes the snapshot) and CR07 (linked Tags, Labels, Ratings and
Agents need `detach=True`). CR08 makes pickers about a hundred times cheaper. 28
regressions join the manifest, which now requires 3,167 cases.

## CACHE06. Publish additions without a full reload

**Done for `schema_backed` (2026-11-27); open for `numpy_vectorized`.** Snapshots
catch up from the catalogue change log instead of reloading every table, and
`schema_backed` re-reads changed link rows by ID, so per-book cost is flat with
catalogue size (about 0.22 s per book at 30 and 300 books). `numpy_vectorized`
still reloads whole tables per change. See
[catching up from the change log](change-log-catch-up-2026-11-26.md). The original problem:
every changed metadata write on a
snapshot backend calls `reload_data()`: about 1.2–1.5 s (`schema_backed`) and
2.1–2.7 s (`numpy_vectorized`) per write on a 20–40 book catalogue locally, growing
with size (CR09). Route writes that only insert rows and links, which is most of
ingest, through targeted `reconcile(...)` of the IDs the writer reports. Keep the
full reload for updates and deletions until each has a proven narrower dependency.
Read a reload through one pinned connection (CR10).

Done when an ingest-shaped workload's per-book cost does not grow with catalogue
size on both snapshot backends, the differential workload and the CR04 interleaving
regression still pass, and a measured comparison is recorded. The chosen
direction, a database-written change log the cache catches up from plus
retirement instead of deletion, is set out in the
[change log and retirement design](change-log-and-retirement-design-2026-11-26.md).
Its decisions were settled on 2026-11-26; phase 1, the change log, comes
first.

## CACHE07. Make an import's cost independent of the library's size

**Done for `schema_backed`, 2026-12-27; open for `numpy_vectorized`.** Eventual consistency
was agreed for this
([decision](../architectural_reviews/end-to-end-findings-2026-12-27.md#decisions)), but
turned out not to be needed: nearly all of the cost was work nobody used. The cache is still
up to date after every write.

| Per imported book | 10,000 books | 100,000 books |
| --- | --- | --- |
| Before | 18.5 s | would not open in 7 GB |
| After | 0.10 s | 0.12 s |

- **A field is worked out when first read.** The schema gives some 2,800 relation fields and
  900 columns. Each was projected at load and repaired after each write, though few are
  ever read. Column indexes are built the same way.
- **Linking a file re-reads that link.** The storage manager asked for every Item–Asset link
  in the library to be reloaded. It now calls `ReadCache.note_linked`, which leaves the
  change log to name the rows. `invalidate` keeps its meaning, for writes the log may not
  hold.
- **Both directions of a link table share one read** and one copy of its rows.
- **Linking to a popular Tag** reads the highest priority, not all of the Tag's links.

If bulk writes should ever outrun the cache after all, `_require_catch_up` in place of
`catch_up` leaves the work to the next read, which still sees everything.

## CACHE02. Define leases for physical cache replicas

**Next; STOR05 and ING02.** Work with storage to pin materialized inputs used by active workflows. Keep this byte-retention contract separate from catalogue snapshot invalidation.

Done when capacity cleanup respects active leases, crash recovery has a bounded expiry policy, and catalogue refresh never deletes physical inputs as an incidental effect.

## CACHE03. Make registry lifetime and collisions deliberate

**Implemented and reviewed, 2026-11-18.** Process-local bindings are immutable;
identical normalized registration is idempotent, and conflicting canonical names
or aliases reject the entire registration. Publication/lookup are locked, while
imports and constructors run outside the lock. Sixteen mandatory tests cover
collisions, concurrent registration/lookup and failures without backend substitution.
See the [registry contract](invalidation-and-lifecycle-2026-11-18.md).

## CACHE04. Reduce legacy overlap using workload evidence

**Following.** Choose one remaining Calibre cache/search adapter and map live consumers, missing capabilities and performance. Keep known-miss versus unsupported behaviour intact.

Done when the selected caller uses one read contract, old imports can be removed, and small correctness checks plus a measured benchmark support the change.

**2026-11-16 implementation:** the [compatibility caller map](calibre-compatibility-review-2026-11-16.md)
was implemented across writers, base/concrete caches, categories, lazy metadata,
legacy search and field adapters. Native field metadata now has its own registry.
See the [current structure](structure.md). This removes old import paths and
repairs CR01. The subsequent [metadata search milestone](metadata-search.md)
repairs CR02/CR03 and adds native predicate execution plus an explicit Calibre
projection adapter. Content FTS, notes, annotations and application providers
remain the named SEARCH02–SEARCH05 follow-ups.

## CACHE05. Implement the bound metadata access service

**Bound adapter implemented, 2026-11-18; extensions validated, 2026-11-19.**
[MetadataAPIInterface](../../src/LiuXin_alpha/catalog/api/metadata_access.py) is
implemented under `caches.metadata` by [MetadataAPI and CatalogCache](metadata-api.md).
`CatalogCache(catalog, cache=core)` supplies the explicit cached composition. It supports native WEMI reads, search, CRUD, compound relationships
and metadata replacement, with detached values and transaction/freshness receipts.
The contract stays in `catalog.api`; no new top-level package is needed.

Its search service now adds typed requests, exact-count reference pages, scalar
sorting, filter/sort discovery and validation. Catalog owns the field/path plan;
the cache engine owns ordering, execution and result provenance. See the
[search contract](metadata-api.md#search-requests-and-pages). Facets, saved searches
and content/note/annotation search remain later slices.

The current extension adds ordered batch hydration, typed WEMI scalar inputs,
atomic edit callbacks, authoritative content preconditions, shared Agent/vocabulary
administration and native custom-field lifecycle/value operations. A native Core
search/display/edit workflow consumes the interface with explicit conflict and
post-commit error receipts. See the [API guide](metadata-api.md) for the completed
192-case regression run, overlapping 39-case current-source follow-up and six
live PostgreSQL passes. All 38 new non-gated cases are mandatory; the manifest now
requires 2,956 cases. This validates the extension, not the whole cache module.

**Core-record coverage expanded, 2026-11-21.** Named vocabulary services, six
exact ensure conveniences, curated and Item identifiers, Notes/Comments/Synopses
and Item annotations now share the same coordinator. Catalog owns serialized
exact reuse and complete Item-owned record validation. Titles remain embedded
WEMI metadata; language constants remain read-only. See the [coverage table](metadata-api.md#core-metadata-coverage).

**Vocabulary trees added, 2026-11-21.** Genre, Subject and Series services now
provide atomic path/nested-tree creation, bounded traversal, branch movement,
sibling ordering and explicit leaf/subtree deletion. Catalog owns hierarchy and
attachment rules; the metadata facade coordinates cached reads and publication.
See [vocabulary trees](metadata-api.md#vocabulary-trees) for the stricter deletion
contract and [gated stress coverage](long-running-tests.md) for deep/wide workloads.

**Metadata ergonomics added, 2026-11-22.** Shared bulk reads, literal picker
queries, hydrated WEMI search pages, Work Tag/Series helpers, role-specific Agent
credits and shared-row edit preconditions now use the same coordinator. Runtime
and static capabilities agree. The [API guide](metadata-api.md) documents the
complete application workflow, source/fallback rules and revision scope. The
long lane includes picker/hydration and membership churn; live PostgreSQL checks
cover the same workflows and independent shared-token writers. Future tuning
should measure shared-table scans, live captures and coarse writer reservations
before adding indexes or changing transaction scope. Validation passed 393 distinct
cases, including all 39 new mandatory cases and five live PostgreSQL cases; the
mandatory manifest now contains 3,069 cases. Full-size stress remains gated.

**Follow-up implementation, 2026-11-22.** Existing PostgreSQL catalogues have an
explicit, transactional [upgrade](../databases/postgres-catalog-upgrade.md), with
nine live regression cases. The metadata long lane is available through the
standard telemetry runner and passes all four modes at full size: 10,000 Tags,
1,000 Works, 12 cycles and 24,000 individual relationship reads per mode. A realistic
workflow benchmark measures scans, live captures, refreshes and independent-writer
reservations. The [follow-up review](metadata-followups-2026-11-22.md) records
completed validation, source fingerprints and remaining performance limits.
Native live captures now load requested identities/populations/routes on
demand. Sixteen capture regressions join the manifest, which preserves 3,139
cases. Both the four-mode smoke and unchanged full soak pass after the user-selected
capture optimization. Next performance work should address population-scanning
pickers, complete relationship-route reads and conservative snapshot refreshes.

Core's generic field-write routing repair is isolated in
[PR #215](https://github.com/ajCameron/LiuXin-alpha/pull/215). It selects the bound
metadata writer and preserves explicitly injected writers, with 214 targeted
passing cases. Land that separate repair alongside the cache work; it is not an
implicit fallback to a different writer after failure.

Next, route more of Core's existing semantic metadata operations through this service,
preserving its transport authorization and public receipt conventions. Do not
silently bypass existing injected service capabilities. Matching and merges retain
their dedicated Catalog services. Measure compound-write full-refresh costs before selecting
narrower dependencies; complete relationship freshness is the correctness baseline.

## Validation and routing

Use [cache tests](../../tests/databases/caches), Catalog writer/retrieval tests and surface read-failure tests. Run large cache benchmarks only for a specific performance question with resource telemetry.

Return to [cache](README.md).

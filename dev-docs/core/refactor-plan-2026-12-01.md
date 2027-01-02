# Core refactor plan

Written **2026-12-01**, after the review of `src/LiuXin_alpha/core` on branch
`core-review-20261201`. It orders the structural work on Core. The
[Core boundary](core-boundary.md) stays the target; this plan says how to get
the code there and where each review TODO fits.

## Where Core stands

**The outer contract is strong.** Every operation goes through one route, and
its single registration drives remote authorization, payload validation, the
recovery policy and events. Remote access is off unless declared. Command IDs
make retries safe. Results go through a bounded wire encoder.
`program_endpoints/` (registrations) and `program_services/` (implementations)
are the pattern to follow.

**The inside is two designs side by side.** The older handler files hold about
7,800 lines between them: `application_api.py` (3,400), `browse_api.py`,
`storage_graph_api.py` and `database_semantics_api.py`. They repeat helpers the
newer code already has. `_sort_value` and `_flatten_text` repeat `CacheQuery`'s
sort and filter rules, so the cached and uncached query paths can drift apart.

**The composition root is untyped and reachable.** `CoreRuntime.library`,
`database`, `catalog`, `cache` and `read_source` are `Any`, and so are the
matching `CoreServices`, `LibraryServices` and `create_core` parameters.
`core_client(runtime=...)` returns the runtime itself, so a caller holding a
"client" can reach Core's internals.

**The generic `invoke` path reaches any public method on hosted targets**, such
as the database. A remote caller needs the explicit `invoke` capability, but
in-process callers face no check. Nothing outside Core's proxies and tests uses it.

**Concurrency is safe but blunt.** One lock serializes nearly every command and
query, and workers open the catalogue themselves. The boundary doc covers both.
(Most workers have stopped since; see [Progress](#progress).)

## The plan, in order

### 1. Type the composition root and hand out a restricted local client

- Annotate `CoreRuntime`, `CoreServices`, `LibraryServices` and `create_core` with
  the types they actually hold: `Library`, `Database`, `Catalog`, `CacheAPI`,
  `StorageManager` and the maintenance and preference types. Where Core accepts
  alternatives, such as a read source that is either a cache or the database, use
  a small Protocol for what Core calls.
- `core_client(runtime=...)` returns `LocalCoreClient`, which exposes only the
  client protocol. This is CB-04 and closes CORE-05.

Done when the type checkers see these types, nothing new fails, and the docs no
longer say the factory returns the runtime.

This comes first because every later step moves code that reaches through these
properties. With them typed, the checker shows what each piece touches.

### 2. Move the older handler files into endpoint and service families

- Split `application_api.py`, `browse_api.py`, `storage_graph_api.py` and
  `database_semantics_api.py` into `program_endpoints/<family>.py` and
  `program_services/<family>.py`. `test_program_service_contracts` counts the
  endpoints, so it catches anything dropped.
- Delete duplicates as each family moves: payload helpers go to `core/payloads.py`,
  `_field` becomes `program_endpoints.common.field`, `_row_values` moves to
  `databases`, and the uncached query rules move next to `CacheQuery`'s evaluator
  (`_cache_query` becomes `CacheQuery.from_payload`).
- Return dataclasses rather than mappings as each family moves, encoded once by
  `wire.py`.
- Rename so that `api` means the client protocols only, in an `api/` package.

### 3. Remove or fence off the generic `invoke` path

Replace any real use with a named operation. Then either delete `invoke_command`,
`invoke_query` and the target bindings, or keep them behind admin authority for
local debugging only.

### 4. Concurrency

Follow the boundary doc: write jobs that commit in bounded steps (CB-01), workers
that stop opening the catalogue (CB-03), and reads served from a committed
snapshot (CB-06). CB-06 is now [built](reads-without-waiting.md).

## Review TODOs by step

| Where | TODO | Step |
| --- | --- | --- |
| `__init__.py` | Absolute imports | Any time; enforce with ruff's TID252 |
| `__init__.py` | Plugin helper package that doesn't need the whole program | After 1: build it on the restricted client (CB-04, CB-07) |
| `acquisition_ranges.py` | Move to utils; make `_version`, `_read_range` and `_receipt` public | 2: the byte reader goes to storage, Core keeps the errors and receipt |
| `acquisition_ranges.py` | Why hash the version | Decided: the token stays opaque at the edge |
| `api.py` | Type `health` | 1, as a typed result |
| `api.py` | Mock in examples; explain "envelope" | Docs: let the audit accept a test pointer; add a glossary to the [Core API](core-api.md) |
| `application_api.py` | Two files named api; the file is too big; business logic in the API | 2 |
| `application_api.py` | Helpers belong in utils or text utils | 2 |
| `application_api.py` | Explain the registration block | Docs, as part of 2 |
| `application_api.py` | Type `_repository` | 2, with `typing.overload` per repository name |
| `application_api.py` | Several catalog match candidates | Open: needs a `candidates` array |
| `application_api.py` | Schema, row and page return classes; too many mappings | 2, family by family |
| `application_api.py` | A class for queries | `CacheQuery` already exists; 2 adds `from_payload` |
| `application_api.py` | Assertion needs a message | 2 |

## Progress

- **2026-12-01:** the review TODOs are committed. A first typing pass cut `Any`
  in Core from 924 to 822. `api.py` explains why Core keeps one generic command
  route rather than a method per operation.
- **2026-12-01, step 1:** `CoreRuntime`, `CoreServices`, `LibraryServices` and
  `create_core` now carry the real collaborator types, and `core_client(runtime=...)`
  returns a `LocalCoreClient`. `Any` in Core is down to 771. Type checker results
  are unchanged apart from one fewer pyright error.

- **2026-12-02, mismatches:** the first four mismatches below are fixed at their
  owners and Core's casts are gone. The Catalog's agent rename and sort repair
  are still cast, as before.
- **2026-12-02, step 2 (moves):** the four older handler files are gone. Their
  routes are endpoint families (`database_semantics`, `storage_graph`, `rows`,
  `catalog_entities`, `storage_files`, `cache`, `browse`) with handler protocols
  and `CoreProgramAPI` aliases; route names, fields and capabilities are
  unchanged. The services split further to stay under the 450-line module bound
  and McCabe complexity 10: `schema_identities`, `trees`,
  `storage_resource_specs`, `storage_resources`, `storage_policies`, `rows`,
  `row_queries`, `row_admin`, `catalog_entities`, `catalog_graph`,
  `catalog_writes`, `browse_rows`, `work_files`, `browse` and `acquisition`.
  Duplicate helpers became the shared ones. `CoreApplicationAPI` is no longer
  exported. The facade test's cap on `program_api.py` rose from 250 to 350
  lines, because it holds one alias per handler (179).
- **Still open in step 2:** `_row_values` moving to `databases`,
  `CacheQuery.from_payload` and the shared predicate rules, dataclass returns,
  `typing.overload` for `_repository`, and the `api/` package rename.
- **2026-12-02, protocols:** `CoreRuntime` and `CoreServices` type the library
  as `CoreLibrary` (`core/collaborators.py`, the members Core calls) and the
  database as `DatabaseAPI`. `LibraryServices` and `create_core` keep the
  concrete classes because they build the graph. The Catalog stays concrete:
  `Catalog` does not satisfy `CatalogAPI` (`db` and the repositories are
  declared as mutable attributes of other types), and `MetadataAPI` and
  `CatalogCache` take the concrete class. Making `CatalogAPI` describe `Catalog`
  is a catalog-package task.

- **2026-12-30, step 4:** imports and `sync store` write in bounded steps (CB-01),
  one Core owns a catalogue (CB-05), and most workers no longer open it (CB-03). Slow
  counting, Provider calls and file reads happen outside the lock. Clients race every
  kind of metadata edit in CI, and imports are killed at each step. Left: web ingest,
  metadata planning and the long operations of `workflow_operations.py` (CB-03), and
  CB-06. The [boundary page](core-boundary.md#where-main-stands) has the current state.
  Step 3, the generic `invoke` path, has not been started.
- **2027-01-02:** web ingest and metadata planning no longer open the catalogue either, and
  the long operations run as Core. That completes CB-03, except for upkeep and delivery.

### Mismatches the checker found

Typing the composition root showed where code and its declared interfaces
disagree. Core fixes its own side; the rest are cast at Core's boundary with a
comment, and belong to the packages that own them:

- **Fixed in Core.** Storage IDs are `NewType`s, but several calls passed plain
  `int`s; they are now wrapped. WEMI levels checked against a set are now read
  with `payloads.wemi_level`, which returns the `WemiLevel` type. Runtime health
  read two private `ReadCache` flags on any cache; it now tolerates other caches.
  `command_recovery` uses `runtime.database` rather than `runtime.catalog.db`,
  which is the same object with a narrower type.
- **Catalog's `DatabaseHandle` requires `metadata_sql()` to return a value**, but
  `Database.metadata_sql()` may return `None` before binding or after cleanup.
- **`MetadataReadSourceAPI.get_row_from_id` promises `SupportsRowMapping`**, whose
  `table` is text, but both built-in read sources return `Row`, whose `table` may
  be `None`.
- **`CatalogCache` needs a `ReadCache`**, but Core accepts any `CacheAPI`.
  `field_writer` already distinguishes the two; `metadata` doesn't.
- **The command journal and outbox take `RowSQLConnection`**, positional rows,
  but `Database`'s transactions hand out `QueryConnection`, whose rows may be
  mappings.
- **Catalog's agent rename and sort repair are typed for validated values** while
  Core deliberately passes raw request values for Catalog to validate.

Return to [Core](README.md).

# External record Providers

Implemented **2026-11-28**. Public contracts live in the plugin SDK, in
`LiuXin_alpha_plugins.providers.api`; the source-neutral implementation lives in
`providers.snapshot`. `LiuXin_alpha.providers` re-exports both. This domain is separate from file-format capability
providers and the legacy metadata Source interface. For a walkthrough of how the
pieces fit together, start with [How Providers work](how-providers-work.md).

Providers describe foreign records, identifiers, claims, relationships and asset
advertisements. Catalog owns canonical identity and curated writes. Providers
optionally open source-specific byte streams. Storage owns durable byte retention,
verified asset identity and replicas. Metadata browsing does not import records
or acquire files. [Promotion](promotion.md) turns one record into a new Work and
Expression through the metadata API, remembering which record made which Work;
files, editions and copies are not promoted yet.

The proposed [metadata enrichment service](metadata-enrichment-service.md)
describes multi-source matching, reviewable field-level proposals and explicit
application through Core. It is a design note, not an implemented Provider feature.

## Application composition

The application passes configured instances to `create_core(..., providers=...)`
or `CoreRuntime(..., providers=...)`. Each runtime captures its own immutable
registry. Registration and description listing perform no source reads and no
plugin discovery. An empty configuration is valid and is the default.

```python
from LiuXin_alpha.core.factory import create_core
from LiuXin_alpha.providers.api import MetadataClaim, ProviderRecordRef, SourceRecord
from LiuXin_alpha.providers.snapshot import SnapshotProvider

source = SnapshotProvider(
    provider_id="my-index",
    snapshot_id="export-2026-11-28",
    records=[SourceRecord(
        ProviderRecordRef("my-index", "title", "42"),
        claims=(MetadataClaim("title", "An external title"),),
    )],
)
core = create_core(library=library, providers=(source,))
try:
    page = core.query("providers.search", {
        "provider_id": "my-index", "query": "title", "limit": 20,
    })
finally:
    core.shutdown()
```

`library` is the application's existing Library facade. The runnable
[snapshot example](../../examples/providers/snapshot_core.py) uses a deliberately
empty database stand-in to demonstrate that Provider browsing needs no canonical
database operations.

Instances are **borrowed**. Their configuring plugin/application owns connection
startup and cleanup, including cleanup when Core construction fails. Core never
calls an injected Provider's `close`, starts a network session, or persists its
configuration. Configure credentials outside descriptions, records and cursors.
External packages and ZIP adapters share the factory contract described below.
The host owns their contexts and passes borrowed instances into Core. Recompose a
runtime to change its configured instance set.

Core serializes named calls to each configured instance, but not across instances,
and does not hold its command lock while a source is read. Direct access via
`core.providers` bypasses transport authority and shares the provider instance;
callers must observe the adapter's own concurrency contract. The synchronous API
requires adapters to bound their own I/O and close resources on every failure
path. Core cannot forcibly cancel an arbitrary synchronous plugin call. Long
acquisition/import work belongs to an explicit job workflow, not metadata queries.

## Installing and composing external plugins

The accepted [package installation direction](../plugins/package-installation.md)
makes PyPI the normal public source and local wheels the Install from file option.
Both use installed-package discovery. A user-facing installer is proposed; the
package composition and optional ZIP bridge below describe current capabilities.

The preferred distribution is an independent Python package with an entry point
in `liuxin.providers`. Its name must match its exported
`plugins.provider_host.ProviderPlugin(name, factory, api_version=1)` specification.
The factory receives `(provider_id, options)` and returns a context manager yielding
one Provider. Keep imports and specification creation passive. Opening the factory
may open source resources; exiting must close them, including on startup failure.

`installed_provider_plugins()` reads package metadata without importing entry
points. Installation does not enable a provider. Explicit `ProviderConfiguration`
objects select enabled instances and adapter-specific options; the host neither
persists credentials nor logs option values. Unselected/disabled package entry
points never load. Ambiguous names across either installation route fail instead
of silently overriding another contribution. Plugins execute as trusted Python
code; neither wheel nor ZIP installation provides isolation.

```python
from LiuXin_alpha.plugins.provider_host import (
    ProviderConfiguration, open_provider_plugins,
)

configuration = ProviderConfiguration("gutenberg", "my-gutenberg", {
    "catalogue": "/srv/sources/gutenberg.sqlite",
    # Mirror roots are optional; omit them for metadata-only operation.
})
with open_provider_plugins([configuration]) as providers:
    core = create_core(library=library, providers=providers)
    try:
        page = core.query("providers.search", {
            "provider_id": "my-gutenberg", "query": "Austen",
        })
    finally:
        core.shutdown()
```

ZIP plugins may expose `provider_plugins()` returning the same specifications.
Pass enabled, initialized adapters as `open_provider_plugins(..., zip_plugins=...)`.
The opt-in `enabled_zip_provider_plugins()` helper uses the existing application
loader and enabled/disabled settings. Package-only composition never starts that
loader. The [Gutenberg package](../../external_plugins/gutenberg/README.md) builds
both formats from one implementation, without vendoring the host namespace.

## Explicit source file access

`AssetProviderAPI.open_asset(ProviderAssetRef)` is optional and advertised by
`ProviderCapabilities.open_asset`. It returns a context manager yielding a
`ProviderAssetStream(asset, reader)`. `reader.read(size)` takes a positive bounded
byte count and returns bytes; empty bytes mean EOF. The context owns closing the
source, including on early exit and failed reads. Seeking, range reads, resumable
downloads and cancellation inside a blocking read are not promised in v1.

Use `core.providers.open_asset(ref)` or `ProviderRegistry.open_asset(ref)` for
checked access. The registry enforces identity, read sizes, declared length at EOF
and stream lifetime; it sanitizes unexpected adapter errors. Unknown source size
is valid. EOF and a matching length do not prove the source digest. Metadata
queries and asset listing do not fetch bytes. Streams are local resources, so no
`providers.open_asset` wire query is registered. Applications must authorize the
acquisition separately. Managed sources use `providers.acquire.start`; see the
[standard providers and recovery guide](standard-providers.md).

The Provider resolves source-specific URLs/authentication. Storage accepts the
stream through its staged-write API and owns publication and local verification.
Core/jobs own orchestration and recovery; Catalog owns any deliberate promotion.
The Gutenberg CLI demonstrates a single selected file written with create-only
semantics. It does not claim resumable jobs or automatic canonical import.

## Identity and source fidelity

`ProviderDescription.provider_id` identifies a **configured source instance**;
`kind` identifies its implementation family. Two snapshots or independent sites
can use the same kind and different instance IDs. The registry rejects duplicate
instance IDs instead of silently overriding one.

`ProviderRecordRef(provider_id, kind, external_id)` identifies one source entity.
A title and publication with the same numeric ID remain different entities.
Relationships such as `published-in` use `RecordRelation`; they do not merge the
records. Search, identifier lookup and enumeration must return references which
`get_record` accepts with the same entity semantics. Sources that change should
use stable instance/record identities, record revisions and snapshot IDs rather
than silently repurposing an existing key.

Provider IDs and vocabulary tokens must already be canonical lowercase tokens.
External IDs, identifier values, locations, claim text and cursor tokens retain
their exact spelling, case and whitespace. Adapters own any source-specific
normalization. Opaque source values cannot contain NUL.

Claims support text, finite numbers, booleans and `PartialDate`. Repeated claims
represent repeated values. `PartialDate(1965, 8)` means month precision, never an
invented day; uncertain/non-calendar dates can remain source text. Optional record
revisions, source URIs and claim citations preserve source context. These are
source assertions, not verified evidence or local metadata revisions.

Asset descriptors can have unknown size and no digest or location. Digest values
retain their encoding (`hex`, `base64` or `opaque`) and case; neither syntax nor
correspondence with bytes is verified. A location is an advertisement, not an open
stream, an authorization grant, or proof of a durable Replica.

## Paging and capabilities

API version **1** provides `get_record`, `lookup`, `search`, `enumerate_records`
and `assets`, plus optional `AssetProviderAPI` streaming. The four paged metadata
operations return `ProviderPage` and accept `limit` and an
optional `ProviderCursor`. Limits must be integers from 1 to 1000; booleans,
coercions and unbounded requests are rejected. The default is 100.

Every page explicitly reports one of:

| Status | Meaning |
| --- | --- |
| `complete` | This request is exhausted for the stated snapshot/observation. |
| `more` | More results exist and `next_cursor` continues the same request. |
| `truncated` | Results are incomplete and no continuation is available. |

An empty complete page is a valid empty result. A continuing page must make
progress and return a cursor. A snapshot-backed page carries its pinned snapshot
ID; a live remote continuation has `snapshot_id=None` and can observe changes
between requests. It must not claim a stable remote result set. `total_hint` is optional; it
does not replace the status. A complete page without a snapshot describes one
observation, not a durable guarantee that a changing source remains exhausted.

Cursor bindings include provider instance, snapshot, operation and exact request
scope. `providers.paging.request_scope` and `check_cursor` supply the shared scope
contract. A source must reject invalid/stale tokens with `ProviderCursorError`,
never restart from the beginning silently. Core checks request bindings and
response consistency; the adapter must check its actual snapshot and opaque token.
Page size may change between requests. Cursors are not credentials or authority.

`ProviderCapabilities` advertises only operations present in the interface.
`BaseProvider` supplies typed unsupported defaults for optional metadata operations;
every adapter must implement passive `description` and exact `get_record`.
`AssetProviderAPI` is a separate optional protocol, without a mandatory method on
metadata-only implementations. There is no
incremental-change capability until a change-feed API is designed and tested.

`SnapshotProvider` supplies all metadata read operations over an explicitly supplied,
immutable record collection. It indexes exact identifiers, orders records by
kind/key, and searches Unicode case-folded substrings in text claims. Search is
a scan of that snapshot; large integrations should use their indexed source
reader. Change the snapshot ID whenever content changes. This provider neither
reads source-specific database formats nor downloads external content.

## Core queries and errors

These transport-stable queries work through local clients and the existing HTTP
client. Results are detached JSON-compatible values; partial dates remain
year/month/day objects, with unknown components represented by null.

| Query | Required payload | Remote authority |
| --- | --- | --- |
| `providers.list` | none | `admin` |
| `providers.describe` | `provider_id` | `admin` |
| `providers.get_record` | `ref` | `execute` |
| `providers.search` | `provider_id`, `query` | `execute` |
| `providers.lookup` | `provider_id`, `identifier` | `execute` |
| `providers.enumerate` | `provider_id` | `execute` |
| `providers.assets` | `ref` | `execute` |
| `providers.browse` | `provider_id`, optional collection `ref` | `execute` |

`ref` is an object with `provider_id`, `kind`, `external_id`. `identifier` has
`namespace`, `value`. The four paged operations additionally accept `limit` and
the previous page's unmodified `next_cursor` object. Anonymous catalogue-read
authority cannot trigger source I/O. The query classification promises no
canonical mutation; it does not imply that external source access is cost-free.

Stable errors distinguish missing instances/records/assets, unsupported operations,
unavailable sources, invalid continuation and adapter contract violations.
Malformed Core payloads use `invalid_payload`. Unexpected adapter exceptions
become `provider_unavailable` without publishing their raw text; the local
exception retains its cause for diagnosis. Explicit `ProviderError` messages
must be safe for clients. Failures do not automatically retry source operations.
`ProviderRecordNotFound` and `ProviderAssetNotFound` carry the requested
reference as a `ref` attribute when the raiser had one; it stays local and is
not part of the message Core returns.

## External plugin boundary and verification

LiuXin ships the rewritten neutral API, registry, snapshot implementation and
Core integration. Source-specific readers, transports and feature implementations
belong in their separate plugin repository. Plugins should use their own Python
package namespace and depend on the host contract, rather than shipping an
overlapping `LiuXin_alpha` package or importing private legacy metadata helpers.
The private handoff archive and extracted material remain excluded from Git.

The first contract is intentionally distinct from the unshipped prototype:
record kinds, configured instance identity, typed claims, bound cursor objects,
paged lookup/assets and explicit completion are part of version 1. There are no
prototype compatibility aliases. The package ships `py.typed`; changes to its
contract must update the version and corresponding adapter tests when breaking.

Validation lives in `tests/providers` and `tests/core/test_providers.py`, including
multi-entity identity, traversal beyond 20 matches, stale cursors, source value
fidelity, malformed adapter output, HTTP authority and borrowed lifecycle.
Dependency direction and cold-import checks explicitly protect this package.

### Initial metadata API verification on 2026-11-28

- Focused Provider, Core integration and handler-contract tests: **90 passed**.
- Broad Provider/Core run: **1,004 passed, 54 skipped**. Its two reported issues
  were a concurrent wheel build triggering the repository-artifact guard, and
  a pre-fix handler docstring already loaded by the running process. Both affected
  cases passed when rerun against the final tree with packaging isolated.
- Architecture checker regressions: **287 passed**. Dependency direction,
  protected import cycles and cold-import budgets also passed.
- Documentation/package-verifier checks passed, including all **16** developer
  documentation link checks. Mypy checked **22** affected source files without
  issues; Basedpyright and the applicable formatting/lint checks passed.
- The built wheel includes the typing marker and byte-matches the Provider and
  Core integration sources. An installed-wheel test opened a real SQLite Core,
  paged and retrieved **37** foreign records, exercised normalized route names,
  and confirmed the canonical Work count remained unchanged before shutdown.

Live PostgreSQL and the separately gated long Core tests were not enabled for
this initial host change. Source-specific plugins were outside that initial
verification scope; no private handoff implementation was installed or packaged.

### File access and independent plugin verification on 2026-11-28

The subsequent Gutenberg implementation exercises optional Provider streams and
the package/ZIP factory contract. The combined Provider, plugin, Core query and
Gutenberg regression suite passed **190 tests**. The final independent package
suite passed **47 tests against an installed wheel**, including catalogue
replacement guards, actual entry-point activation and local HTTP acquisition.
Both counts describe separate runs with overlapping coverage, not additive tests.

The installed smoke test runs outside the source checkout: distribution discovery
opens a configured provider, Core queries its catalogue and the acquisition
example publishes a selected file through FilesystemStore. Tests also exercise
the real ZIP loader, stream cleanup, short reads and publication failure. Sources
and packaged files were compared; both distributions retain separate namespaces.
Mypy, Basedpyright, formatting, dependency-direction and cold-import checks passed.

### Bounded live verification on 2026-11-29

The independent package now has an explicitly gated live test. It requires both
`LIUXIN_RUN_LIVE_PROVIDER_TESTS=1` and an operator-selected generated mirror root.
Each run allows one RDF GET and one advertised text GET, with no redirects or
retries, caps of 256 KiB/2 MiB plus overflow sentinels, 15-second network timeouts
and a 90-second subprocess deadline. It exercises actual installed-plugin
discovery, metadata queries and staged FilesystemStore acquisition. Default test
runs skip this public-mirror case; configuration and network failures after opt-in
remain failures. The [package guide](../../external_plugins/gutenberg/README.md)
contains the exact command and configuration.

Two manual attempts used `https://gutenberg.pglaf.org/cache/epub/`:

- Ebook **1342**: live RDF import, record lookup, identifier lookup, title search,
  enumeration and asset listing succeeded. The text stream then hit its read
  timeout; the complete live test **failed**, and no destination was published.
- Ebook **1**, selected for a smaller transfer: the RDF request hit its TLS
  handshake timeout. The complete live test **failed** before importing metadata.

The gate was left disabled afterwards. Public end-to-end file acquisition is
therefore still unverified; the successful RDF sample establishes only limited
metadata compatibility. A full official-corpus import remains untested. The main
website was not used as a download fallback. Earlier attempts on 2026-11-28
received HTTP 503 from its RDF endpoint and a mirror timeout.

Offline tests cover the gate, request budget, byte caps and the same subprocess
against a loopback mirror, including redirects and stale file sizes. The final
installed-package suite passed **72 tests with 1 gated live skip**. These tests
use original fixture data and do not turn the public network failures into passes.
The final host Provider/plugin/Core and documentation lane passed **161 tests**;
Mypy, Basedpyright, Ruff and the repository formatting checks also passed.

The [ownership decision](../towards_adding_providers.md) records the new Provider role
and distinguishes implemented behavior from future acquisition-job and promotion
work.

Return to [Core](../core/README.md) or the [developer index](../README.md).

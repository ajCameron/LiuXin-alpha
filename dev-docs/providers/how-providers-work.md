# How Providers work

A walkthrough of the Provider system, from a foreign source to Core's queries
and jobs. Written 2026-12-03; updated 2026-12-25 for the plugin SDK, promotion and
Core's locking. The
[Provider guide](README.md) is the reference for each contract, and the
[standard providers guide](standard-providers.md) covers the shipped sources and
recoverable operations.

A Provider is a read-only window onto a foreign source: a web service, an OPDS
feed, a folder of books, a calibre library or the Gutenberg catalogue. It reports
what that source says, as records, claims, identifiers, relations and advertised
files. It never writes the catalogue and never decides that two things are the
same. Catalog owns canonical identity; Storage owns bytes.

```mermaid
flowchart TD
    Sources["Sources<br/>web APIs, OPDS feeds, folders, calibre"]
    subgraph Adapters
        Builtin["Built-in adapters<br/>local-files, opds"]
        External["External packages<br/>six source distributions"]
        Toolkit["Adapter toolkit<br/>remote, index, HTTP"]
    end
    Contract["providers.api contract<br/>records, references, pages, streams"]
    subgraph Host
        PluginHost["Plugin host<br/>entry points, configurations"]
        Sources2["ProviderSources<br/>managed config and snapshots"]
        Management["Plugin management<br/>enable or disable"]
    end
    Registry["ProviderRegistry, inside Core<br/>checks every call and page"]
    Queries["Core queries<br/>providers.* reads"]
    Jobs["Core jobs<br/>acquire, refresh"]
    Storage["Storage<br/>verified bytes"]

    Sources --> Adapters
    Adapters --> Contract
    Contract --> Host
    Host --> Registry
    Registry --> Queries
    Registry --> Jobs
    Jobs --> Storage
```

## 1. The contract: `providers.api`

Everything else is built on [`providers.api`](https://github.com/ajCameron/LiuXin-alpha-plugins/blob/main/src/LiuXin_alpha_plugins/providers/api/__init__.py).
It is part of the plugin SDK, `LiuXin_alpha_plugins.providers`, with the toolkit
and registry below, so a Provider can be built and tested without the application.
`LiuXin_alpha.providers` re-exports the same names for existing callers.

- **References.** `ProviderRecordRef(provider_id, kind, external_id)` identifies
  one thing in one configured source. `provider_id` names a configured instance;
  the implementation family is the description's `kind`. A work, an edition and
  a file record are different references, even when they share a number.
  `ProviderAssetRef(provider_id, external_id)` identifies an advertised file.
- **`SourceRecord`** holds:
  - `MetadataClaim`s: field, value, language, confidence and source URI;
  - `ExternalIdentifier`s, kept as the source spelled them, so an ISBN keeps its
    hyphens;
  - `RecordRelation`s pointing at other references;
  - an optional source revision.

  Dates use `PartialDate`, so "1813" never silently becomes "1813-01-01".
- **`ExternalAssetDescriptor`** advertises a file: role, media type, size,
  digests and locations. Listing assets never downloads anything.
- **Operations.** `ProviderAPI` has `description` (passive, no I/O),
  `get_record`, `lookup`, `search`, `enumerate_records` and `assets`.
  `ProviderBrowseAPI.browse` and `AssetProviderAPI.open_asset` are optional.
  `ProviderCapabilities` says which operations an instance supports, and
  `BaseProvider` supplies typed "unsupported" defaults for the rest.
- **Paging.** Every paged call returns a `ProviderPage` with an explicit status:
  `complete`, `more` or `truncated`. A cursor is bound to the provider,
  operation, exact request and snapshot. `paging.request_scope` and
  `paging.check_cursor` enforce this, so a token can't continue a different
  query. Limits run from 1 to 1000.
- **Streams.** `open_asset` returns a context manager yielding a
  `ProviderAssetStream`, whose `reader.read(size)` returns bounded chunks and
  empty bytes at the end. The context closes the source on every exit.
- **Errors** carry stable codes, and their messages are safe to send to clients.
  `ProviderRecordNotFound` and `ProviderAssetNotFound` also carry the requested
  `ref`, which stays local.

## 2. Adapters and the toolkit for writing them

Adapters rarely implement the contract from scratch. There are four base shapes:

| Base | Use | Used by |
| --- | --- | --- |
| [`SnapshotProvider`](https://github.com/ajCameron/LiuXin-alpha-plugins/blob/main/src/LiuXin_alpha_plugins/providers/snapshot.py) | An in-memory, immutable record set; the reference implementation | Tests, small fixed sources |
| [`build_index` and `IndexedProvider`](https://github.com/ajCameron/LiuXin-alpha-plugins/blob/main/src/LiuXin_alpha_plugins/providers/index.py) | A read-only SQLite snapshot, rebuilt atomically; its snapshot ID is a digest of the content | local-files, Gutenberg, calibre |
| [`RemoteProvider`](https://github.com/ajCameron/LiuXin-alpha-plugins/blob/main/src/LiuXin_alpha_plugins/providers/remote.py) and [`HttpClient`](https://github.com/ajCameron/LiuXin-alpha-plugins/blob/main/src/LiuXin_alpha_plugins/providers/http.py) | Live services: the adapter writes `load` and `search_page`, and the base handles offsets, cursors, pages and opening files | Open Library, Google Books, Internet Archive, Wikidata |
| [`OPDSProvider`](../../src/LiuXin_alpha/providers/opds.py) | Walks a feed one page at a time, keeping state in a small SQLite file | opds |

`HttpClient` only contacts configured origins. It uses finite timeouts and a
response cap, never retries silently and keeps URLs out of its errors.

`local-files` ([`metadata.providers.files`](../../src/LiuXin_alpha/metadata/providers/files.py))
and `opds` ship with LiuXin, registered by
[`plugins.provider_builtins`](../../src/LiuXin_alpha/plugins/provider_builtins.py).
The other six are separate distributions under `external_plugins/`; the
[`liuxin-providers-standard`](../../external_plugins/standard/README.md)
metapackage installs them together.

## 3. The host: how instances get opened

- **Packaging.** A package exports a `ProviderPlugin(name, factory)` through the
  `liuxin.providers` entry point; a ZIP plugin can expose the same specification.
  Installing only makes it discoverable: `installed_provider_plugins()` reads
  package metadata without importing anything.
- **Opening.** `ProviderConfiguration(name, provider_id, options)` enables one
  instance. [`open_provider_plugins([...])`](../../src/LiuXin_alpha/plugins/provider_host.py)
  is a context manager that opens the selected factories and closes them on exit.
- **Managed sources.** [`ProviderSources`](../../src/LiuXin_alpha/plugins/provider_sources.py)
  keeps configuration in a trusted directory:
  - configuration revisions are content-addressed and retained;
  - credentials are environment-variable references such as `api_key_env`, never
    literal values;
  - a plugin's optional `refresh` hook builds a new snapshot, which the host
    activates.
- **Plugin management.** When given an admission callback, the hosts wrap each
  instance in [`GuardedProvider`](https://github.com/ajCameron/LiuXin-alpha-plugins/blob/main/src/LiuXin_alpha_plugins/providers/guarded.py).
  Disabling a plugin then refuses new calls on instances that are already open,
  while a stream that is already open finishes.

## 4. Core

- **Borrowed instances.** `create_core(..., providers=...)` borrows the opened
  instances. Core never discovers, configures or closes them; recompose the
  runtime to change the set.
- **The registry.** Core puts them in a
  [`ProviderRegistry`](https://github.com/ajCameron/LiuXin-alpha-plugins/blob/main/src/LiuXin_alpha_plugins/providers/registry.py), which checks
  every call:
  - the limit and admission;
  - the advertised capability;
  - the incoming cursor's bindings;
  - the returned page's provider, size, item types and snapshot;
  - that a continuing cursor advances.

  Unexpected adapter exceptions become `provider_unavailable`; their raw text is
  never forwarded. File streams are wrapped to enforce the advertised length.
- **Locking.** Source reads run outside Core's command lock, so a slow source delays
  only its own callers. Each configured instance has a lock of its own, so an
  adapter never sees Core overlap two calls.
- **Queries.** `providers.list` and `providers.describe` need `admin` authority;
  `providers.get_record`, `providers.search`, `providers.lookup`,
  `providers.enumerate`, `providers.assets` and `providers.browse` need
  `execute`. All are read-only. There is deliberately no wire query that streams
  bytes. Handlers live in
  [`core/program_services/providers.py`](../../src/LiuXin_alpha/core/program_services/providers.py).
- **Promotion.** `providers.promote.preview` says what a record would become, and
  `providers.promote` creates one Work and Expression from it, once. Core reads the
  record outside its lock, then takes the lock to match names and write. See
  [Promoting a Provider record](promotion.md).
- **Jobs.** Two commands are durable workflows, in
  [`core/provider_workflows.py`](../../src/LiuXin_alpha/core/provider_workflows.py):
  - `providers.acquire.start` streams one selected file into a Store. The worker
    looks up the advertisement again, enforces a byte budget, checks the
    advertised size and digests, computes its own SHA-256 and writes create-only.
    Each stage (`prepared`, `transferring`, `ready`, `published`, `complete`) is
    recorded, so an interrupted job can be recovered.
  - `providers.refresh.start` rebuilds a local, calibre or Gutenberg snapshot and
    activates it, with a receipt so a lost activation can be completed.

## A search, end to end

1. A client sends `providers.search` with `provider_id`, `query` and `limit`.
2. Core's handler calls `ProviderRegistry.search`.
3. The registry checks the limit, admission, capability and cursor, then calls the
   adapter. Core's command lock is not held while it does.
4. The adapter returns a `ProviderPage`, which the registry checks.
5. Core returns the page to the client as plain JSON values.

## What is deliberately missing

Nothing merges a record into an existing Work, creates editions from it, or
attaches an acquired file to a book. That bridge is what the
[metadata enrichment service](metadata-enrichment-service.md) design note
proposes: reviewable proposals, applied through Core.

Return to [Providers](README.md).

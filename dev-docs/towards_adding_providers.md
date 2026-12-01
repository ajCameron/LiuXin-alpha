# Providers, external assets and durable storage

Updated **2026-11-28** to record the implemented Provider boundary and the
Gutenberg integration. This replaces the earlier proposal that prohibited
Provider byte streams. The [Provider API guide](providers/README.md) defines the
current contracts; broader promotion and recovery work remains explicitly future
work below.

## Ownership decision

A Provider describes an external source and, when supported, opens a selected
external asset. It owns source-specific access: source identities, discovery,
metadata claims, format selection, URL resolution, authentication and connection
handling. Providers can be local indexes, database exports or remote services;
network access is not part of the definition.

Storage owns retained bytes, verified DigitalAsset identity, Replicas, placement,
local availability and recovery. An external source does not need a Store facade
merely because it can supply a file. A Provider stream does not become a durable
Replica until the acquisition workflow publishes and records it through Storage.

| Concern | Owner |
| --- | --- |
| Foreign records, identifiers, metadata claims and asset advertisements | Provider |
| Opening a selected source asset and closing its stream | Optional `AssetProviderAPI` |
| Durable byte publication, verification and Replica/Store policy | Storage |
| Canonical bibliographic identities, matching and accepted metadata changes | Catalog |
| Acquisition authorization, orchestration, cancellation and recovery workflow | Core/application jobs |
| Package discovery, selected factory activation and configured Provider lifetime | Plugin/application host |

Source browsing, file acquisition and canonical promotion are separate actions.
A metadata search must not import records, acquire files or create local replicas.
A caller opening an asset must deliberately request that operation.

## Metadata and file capabilities

Every `ProviderAPI` implements passive `description` and `get_record`.
Identifier lookup, search, record enumeration and asset listing are optional,
paged operations with explicit capabilities and completion status. The public
models preserve configured instance identity, source record kinds, opaque IDs,
claims, relationships, revisions and source citations.

File access is a separate optional protocol:

```python
with registry.open_asset(asset_ref) as source:
    while chunk := source.reader.read(1024 * 1024):
        consume(chunk)
```

`AssetProviderAPI.open_asset(ProviderAssetRef)` returns a context containing an
`ExternalAssetDescriptor` and a bounded reader. The adapter resolves only known
source identities and owns connection cleanup. `ProviderRegistry` checks returned
identity, chunk type/size, declared file length and reader lifetime, and translates
unexpected adapter failures. A metadata-only implementation need not implement
this protocol. `assets()` remains a description operation; it never implicitly
opens a file.

The initial stream contract does not promise seeking, ranges, resumable reads,
or cancellation inside a blocking adapter call. Adapters must bound their own
I/O waits. Streams are in-process resources and cannot be returned as Core wire
query results. Existing `providers.*` queries return serializable metadata; remote
acquisition needs its own explicit application command/job.

## Acquisition and publication

The responsibilities fit together as follows:

```text
User/application selects an advertised asset
    -> Provider resolves the source and opens a bounded stream
    -> Application acquisition copies it into a Storage write session
    -> Source reaches EOF and closes successfully
    -> Storage verifies expectations and publishes the destination
    -> Application records the result and, when requested, asks Catalog to promote metadata
```

The Gutenberg example implements the selected-file transfer and staged Store
publication, with a receipt containing source identity and observed SHA-256/size.
It does not implement durable job journals or canonical metadata promotion.
A source error, truncated read or cleanup failure must abort an unpublished
write. Source access does not decide destination paths, overwrite policy, placement
or replica count. Those remain application/Storage decisions.

External sizes and digests are assertions. Missing hashes are legitimate; weak
hashes and source-specific identifiers remain provenance rather than canonical
content identity. A matching byte count does not prove a digest. Stored evidence
must distinguish source claims from locally computed and verified facts.

An `ExternalLocation` is a retrieval hint, not authorization, an open connection
or proof of a durable copy. A Provider can use a reusable HTTP or other transport
client without turning its source into a Store. Existing generic Stores remain
appropriate for configured storage endpoints. An integration package may expose
both Provider and Store facets when it actually offers both responsibilities;
they may share an internal client while retaining separate lifetimes and APIs.

## Canonical identity and promotion

Foreign records describe what a source knows. They are not automatically Works,
Expressions, Manifestations, DigitalAssets or authoritative local identifiers.
A source can expose many millions of records through its own index without
materializing those records in LiuXin's canonical catalogue.

Promotion is a separate, deliberate workflow. It should retain source provenance,
match existing canonical objects before creating new ones, and keep bibliographic
matching distinct from content verification. User selection, acquisition and
cross-source matching may motivate promotion; a search result alone does not.
The current Provider interface supplies evidence for that future workflow without
writing through Catalog or Storage itself.

If a Provider disappears, acquired local assets and their provenance remain
useful. If a Store disappears, source metadata can remain available independently.
After acquisition, local reading and replication use Storage without requiring
the original Provider to remain online. Reacquisition can invoke a Provider again
when the application explicitly chooses to do so.

## Independent plugin packages

Python packages are the preferred distribution. A package exposes a versioned
factory through the `liuxin.providers` entry-point group. Installation alone does
not activate the source. The host lists distribution metadata without importing
plugin code, then loads only explicitly selected configurations. Factories own
startup and cleanup; Core borrows their instances until it shuts down. Multiple
configured instances of one implementation retain distinct provider IDs.

The existing ZIP loader remains an alternative. A ZIP adapter contributes the
same `ProviderPlugin` factory through `provider_plugins()`; enabled adapters can
be supplied using `enabled_zip_provider_plugins()`. Package/ZIP name collisions
fail explicitly. There is no silent override or separate source contract.

Source-specific implementations use their own Python namespace. They do not ship
a second `LiuXin_alpha` namespace or enter the host's neutral `providers` package.
The [Gutenberg package](../external_plugins/gutenberg/README.md) currently lives
under `external_plugins/` with independent packaging, licence and tests, ready to
move into a separate repository. The private handoff ZIP and its extracted
contents remain excluded from Git.

## Implemented example and remaining work

The Gutenberg example imports the official per-ebook RDF tar export into a
source-owned SQLite snapshot, supports local search/lookup/paging and advertises
source formats. Configured mirrors enable explicit file streaming. The CLI
acquires a chosen representation through a staged FilesystemStore write, without
silently overwriting an existing file or importing bibliographic records.
Catalogue refresh publishes a complete new snapshot and refuses unrelated output
files. Existing Providers must be recomposed to use the refreshed catalogue.

Verification covers metadata fidelity, snapshot-bound cursors, installed package
discovery, ZIP loading, source failures, bounded streams and staged publication.
A fresh installed-wheel test composes the plugin with Core and Storage outside
the source checkout. Tests use original RDF fixtures and a local HTTP server.
The public Gutenberg sample returned HTTP 503 and the mirror timed out during
validation; full official-corpus and public-mirror compatibility remain unverified.

These are future extensions, not guarantees of the implemented example:

- Durable, remotely invocable acquisition jobs with restart, cancellation and
  progress reporting.
- Explicit Catalog promotion, cross-source matching and persistent provenance
  workflows.
- Range/resume capabilities and stronger source-version pinning where supported.
- Additional external sources, larger-corpus search benchmarks and richer metadata
  mappings proven against real exports.

The reusable Provider layer remains independent of Catalog, Storage, Core and
plugin discovery. Application hosts connect those domains. This keeps source
access extensible while preserving separate owners for canonical metadata and
durable bytes.

## Standard provider delivery (2026-11-29)

The [standard provider guide](providers/standard-providers.md) records the native
local-file/OPDS adapters, separate service and read-only calibre distributions,
managed configuration revisions, and recoverable acquire/refresh jobs. Source
assertions remain separate from canonical metadata; Storage owns acquired bytes.

# Central plugin registry

Implemented **2026-12-04**. `plugins.registry` owns passive declarations and
atomic discovery snapshots. `PluginManager` projects deployment configuration
and policy into those snapshots. Domain hosts retain execution and resources.

## Public contracts

- `PluginRegistration` contains a frozen `PluginDescription`, an optional
  `ImplementationReference`, and optional descriptor JSON or a bounded error.
  JSON is stored as text; inspecting a schema returns a fresh decoded value.
  Optional `PackageResources` captures installed-file ownership for passive data
  reads, including [manual pages](extensible-manual.md), separately from code loaders.
- `PluginRegistry(sources=...)` performs no discovery until `refresh()`. Sources
  are passive zero-argument callables returning registrations. Importing this
  package never assembles domain hosts.
- `RegistrySnapshot` has a generation and immutable registrations.
  `list(family=..., capability=..., scope=...)` and `describe(id)` inspect them.
  `resolve(id)` returns a deferred reference; only the owning host calls `load()`.
  Resolution is not admission: the host still enforces policy, API validation,
  configuration and lifetime.
- `attach(source)` returns an idempotent `RegistryAttachment`. Closing it changes
  the next refresh and never closes borrowed implementations. Previously returned
  snapshots remain historical descriptions.
- `attach_projection(callback)` transforms discovered registrations before
  publication, in attachment order. Management uses the exclusive `management`
  key: a registry cannot have competing settings owners.

```python
from LiuXin_alpha.plugins.management.service import PluginManager

manager = PluginManager(components_directory)
rows = manager.list(family="provider", scope="deployment")
snapshot = manager.registry.snapshot()
description = snapshot.describe("provider:opds")
reference = snapshot.resolve("provider:opds")  # No plugin import.
```

`PluginManager(registry=...)` adds its configuration/policy projection and retained
`registered=` callback to an explicitly assembled registry. It does not add default
sources to an injected registry. `manager.close()` detaches its projection and
callback without shutting down other hosts; hosts close their own handles.
Closed managers reject further administration and new operation admission.

## Families and owners

| Family | Authoritative declarations | Execution owner |
| --- | --- | --- |
| Package / record Provider | Existing entry points and bounded descriptors | Provider host |
| Surface extension | Bounded `liuxin.extensions` JSON manifests | Declared surface contract, initially CLI |
| Application and legacy file plugins | Generated inventory, ZIP manifests and lifecycle evidence | Application / file runtime |
| Database | Passive driver registry | Database owner |
| Storage | Passive backend descriptors | Storage owner |
| Utility | Declared extensions and observed resolver results | Utility resolver |
| Format | Explicitly attached native format registry | Native format host |
| Source instance | Managed configuration or borrowed descriptions | Provider instance owner |
| Maintenance | Attached runtime declarations, scoped by library | Maintenance runtime |
| Terminal | Registered lifecycle extensions, scoped by session | Terminal browser |
| Legacy | Retained support-status inventory | Existing compatibility owner, if any |

Domain registries retain their registration and selection APIs. Adapters read
their authoritative declarations rather than maintain independent catalogues.
`manager.attach_format_registry(registry, scope=...)` observes already registered
classes without constructing them or probing availability. The host closes the
returned handle. Discovery does not import all possible format implementations.

Core attaches borrowed Provider descriptions and maintenance declarations, then
detaches both on failed construction or shutdown. List and describe use the same
path. Multiple hosts can share a manager; each closes only its own attachments.

The terminal browser uses an in-process Core's registry, an explicitly supplied
`plugin_registry`, or its own session registry when connected remotely. Session
UUIDs distinguish identical extension names. Shutdown and failed startup detach
declarations. A remote server does not discover client-side Python extensions.

## Refresh and failure behavior

Registry lookup reads the last publication and does not imply freshness.
`refresh()` serializes refreshes, runs sources and projections outside the
publication lock, and publishes a complete result atomically. Readers can inspect
the preceding snapshot while refresh runs. Attachment changes during discovery
invalidate the candidate with `registry_conflict`; a subsequent refresh uses the
new sources. Recursive refresh from a source is rejected.

Discovery failure retains the preceding publication and raises. Management never
silently returns it as fresh inventory. Interrupts propagate; ordinary failures
have bounded public messages with the original exception retained as a local cause.
Conflicting identities retain diagnostic rows without actions, and implementation
resolution refuses ambiguity. Invalid descriptors remain visible but cannot be
resolved/configured. Missing optional descriptors retain limited metadata support.
Declared capabilities are not health probes; availability remains unknown until
observed.

Each management operation lazily captures one snapshot and reuses it for nested
lookup and schema validation. Completed command replay does not require discovery.
Existing revision, policy and receipt stores remain authoritative; this registry
adds no persistent database or recovery journal.

Provider discovery reads each existing entry-point group once per snapshot.
Default management discovery also reads `liuxin.extensions` once. Shared package
rows are merged when a distribution contributes through both contracts. See
[surface extension points](surface-extensions.md) for plugin-owned points and
declarative CLI groups/commands.
Inventory, schema inspection and resolution use those captured declarations.
Provider host helpers accept optional `snapshot=` injection; standalone calls
capture only Provider packages. Descriptor ownership and size checks remain in
force. Hosts still validate loaded implementations and admit selected operations.

Refresh does not reload modules, cancel operations, reopen resources or retarget
jobs. Active instances and jobs retain their lifetime and configuration rules.
A snapshot does not pin wheel bytes against an external package update.

## Core, CLI and boundaries

`plugins.list` accepts optional exact `family`, `capability` and `scope` filters,
combined with AND. The CLI exposes corresponding flags. Existing IDs, envelopes
and administrative authority are preserved. Integration does not grant new
enable/disable/configuration controls to diagnostic-only families.

This is the discovery foundation for [package installation](package-installation.md).
[Managed wheel generations](package-generations.md) now provide Core/CLI installation
and upgrades using this discovery foundation. New family entry points, replacement
of domain registration storage, the curated catalogue and ZIP-loader retirement
remain later work. Existing Provider entry points and the ZIP bridge continue to
use their established contracts.

See the [implementation record](../../working-memory/central-plugin-registry-2026-12-04.md)
for validation results. Return to the [plugin index](README.md) or
[management contract](management.md).

# Unified plugin management

Implemented on `plugin-management`, 2026-11-29. The Provider foundation is
[PR #237](https://github.com/ajCameron/LiuXin-alpha/pull/237), based on
`core-review`. This adds administration inside the existing `plugins` package;
execution and resource lifetimes remain with each domain host.
The [central registry](central-registry.md), added 2026-12-04, now supplies shared
snapshots, including explicitly attached native format providers.
Validation evidence and known baseline failures are recorded in the
[implementation review](management-review-2026-11-29.md).

## Ownership and inventory

`plugins.management.service.PluginManager` captures a component directory and an
optional separate Provider source directory. Construction is passive. Inventory
reads installed distribution metadata, bounded JSON descriptors, existing settings
and passive registry declarations. It does not initialize plugins, open source
libraries, connect to services, build Storage backends or resolve credentials.

| Identity / family | Owner | Controls here |
| --- | --- | --- |
| `distribution:…` | Python package inventory | Diagnostic row; managed installations use `plugins.packages.*` |
| `provider:…` | Provider contribution / entry point | Enable, disable, schema |
| `extension:…` | Passive surface contribution; initially CLI commands/groups | Enable, disable; owning groups govern descendant admission |
| `source:…` | Configured or borrowed Provider instance | Enable, disable; managed sources also configure |
| `application:…` | Existing application/file plugin host | Enable, disable, customization where supported |
| `database:…` | Database driver registry | Diagnostic only |
| `storage:…` | Storage backend registry | Diagnostic only |
| `utility:…` | Utility extension resolver | Diagnostic only |
| `maintenance:…` | Attached library maintenance runtime | Diagnostic only |
| `terminal:…` | Registered terminal session extensions | Diagnostic only |
| `legacy:…` | Declared compatibility/retired/unavailable families | Diagnostic only |

Names are percent-encoded inside stable IDs. Distribution, contribution and
instance rows have separate identities and parent relationships. Installed,
desired enabled state, availability and observed runtime state are distinct.
`unknown` means there is no observation; an installed wheel is not proof that a
plugin can initialize. Capabilities describe implementations and may depend on
configuration; live Provider descriptions remain authoritative for execution.

As of **2026-12-04**, rows also report `support_status` and structured, bounded
discovery/initialization/shutdown observations. Missing device/exporter families
and retired interfaces have explicit diagnostic rows. A failed superseded cleanup
does not label a working replacement unavailable. See the
[availability contract](lifecycle-and-availability.md#passive-availability-and-legacy-families).

Duplicate Provider entry-point names are explicitly ambiguous and cannot be
configured. Missing packages retain their configured instances and policy rows.
Damaged source configuration does not hide the rest of the inventory. Older ZIPs
without a passive manifest remain visible with limited metadata. They are not
executed merely to discover whether they can be disabled.

Maintenance declarations attached to a Core database are included without SQL
queries. Standalone composition can supply `registered=` callbacks. In particular,
`inventory.terminal(browser.iter_lifecycle_plugins(), session_id)` describes an
existing terminal registration snapshot. This is process/session inventory, not
discovery of arbitrary extensions running in other processes.

[Surface extension manifests](surface-extensions.md) declare versioned points and
contributions without importing their packages. Malformed manifests have diagnostic
`extension-manifest:…` rows. The owning surface validates command grammar and point
relationships; valid passive metadata alone leaves runtime availability unknown.

Bundled application declarations are generated without executing code by
`scripts/build_plugin_inventory.py`. Regenerate `bundled.json` when declarations
change; disabled inheritance is preserved. Essential conversion/profile plugins
do not acquire disable controls merely because they appear in the list.

The layer checker permits the inventory adapter's specific import of the passive
Storage backend registry. Other plugin-to-Storage imports remain forbidden. Neutral
policy and description modules do not depend on Core, jobs, Storage or surfaces.

## Policy and lifetimes

Provider overrides live in `<components>/plugins/management.sqlite`. Reads of an
absent policy do not create files. A contribution disable dominates instance
enablement. Defaults preserve existing explicitly configured Provider use;
installing a wheel still does not construct a source instance.

Core injects admission into its Provider registry. Standalone hosts explicitly
pass `admission=manager.policy.require` to `open_provider_plugins`, or open through
`manager.sources`. The neutral Provider API does not consult process globals.
Guarded instances check every new operation. A stream or workflow already admitted
can finish; disable is not cancellation. Independent workers reopen the captured
policy path immediately before admitting the workflow.

Managed source configuration remains in `ProviderSources`: immutable revisions,
atomic active pointers and retained snapshots. Sources default to
`<components>/providers`; an explicitly supplied source directory remains supported.
Configuration changes apply when an instance next opens. Existing instances retain
their resource lifetime, and queued jobs retain their captured revision/snapshot.
Changing a source's active configuration cannot silently retarget accepted jobs.

Legacy application settings keep the existing process-owned `customize.py.json`
file. A different Core profile cannot redirect that registry. The inventory shows
its process scope and refuses writes when the selected component owner differs.
The host notices external file changes before selection/customization reads.
Disabled ZIPs are skipped before import; disabled bundled classes are skipped
before initialization. Enablement may require an explicit host refresh/reopen to
initialize a previously excluded plugin. Refresh retires displaced owned instances
through the [synchronous lifecycle](lifecycle-and-availability.md); disabling alone
does not forcibly cancel an admitted operation.
Management commands sharing a component owner serialize their legacy edits and
refresh the existing settings before applying them. The legacy file backend does
not provide a cross-process transaction to older direct configuration writers;
avoid simultaneous edits through those APIs. Native Provider publication has the
shared transaction/CAS protection described below.

## Durable admission and recovery

`JobHandlerAPI.admission_reason()` defaults to allow. The jobs package has no plugin
dependency. A handler can return a bounded hold reason; the worker persists it in
`JobRun.admission_reason` while keeping the run queued. Polling an unchanged hold
does not append events or consume retry attempts. Bounded scans revisit holds so
later queued work is not starved. Core job views expose the reason under `durable`.

The worker checks admission after claiming and again immediately before the
handler's effect region. A policy race returns the same attempt to the queue using
the current lease token. An expired or superseded worker cannot overwrite a new
owner. Re-enable releases policy holds on subsequent worker polls; it does not
undo definition pause/disable, cancellation, scheduling delay or recovery review.
Admitted operations finish under their existing cancellation/deadline contract.

Management mutations use a command ID and a request fingerprint. Successful replay
returns the historical receipt without undoing later changes. Configure requires
`expected_revision`: `null` creates a source; otherwise use the revision returned
by configuration inspection. Enable/disable optionally compare a policy revision.
Concurrent source publication uses a shared lock across manager and direct API
writers. A prepared configuration intent survives interruption between filesystem
publication and receipt persistence. Replaying its original ID completes recovery;
competing manager changes to that target are held until it resolves. An intervening
direct edit produces a conflict instead of overwriting it. Retained receipts are
historical evidence, not assertions that the current settings still match them.
Definitive recovery conflicts retain a failed receipt and release the pending
intent, allowing a new command based on the reviewed current revision. I/O errors
remain pending so the original command can resume after the underlying fault is fixed.

## Core and CLI

All routes require remote `admin` authority:

- Queries: `plugins.list`, `plugins.describe`, `plugins.configuration.get`,
  `plugins.configuration.validate`.
- Commands: `plugins.enable`, `plugins.disable`, `plugins.configure`.
- `commands.outcome` can inspect retained management receipts with the original
  administrative authority. The recovery class is `desired_state`.

The CLI uses the same service locally without opening a catalogue, or the named
routes over HTTP. Existing profile, system-root and endpoint selectors apply.
Without a selector, local inspection uses normal component-path resolution.
`plugins inspect` and `capabilities inspect/list` retain the existing active
capability probes; `plugins list` is passive.

List queries accept exact `family`, `capability` and `scope` filters. For example:
`liuxin plugins list --family provider --scope deployment --json`.

```console
liuxin plugins list
liuxin plugins list --json
liuxin plugins describe provider:openlibrary --json
liuxin plugins configuration get source:books --json
liuxin plugins disable provider:openlibrary --command-id <uuid> --json
liuxin plugins enable provider:openlibrary --command-id <different-uuid> --json
liuxin plugins configure source:books --configuration-file books.json --command-id <uuid> --json
```

For a new source, `books.json` can contain:

```json
{
  "plugin": "openlibrary",
  "expected_revision": null,
  "options": {"base_url": "https://openlibrary.org"}
}
```

Configuration inspection returns field types, defaults, validation descriptions,
revision and effective timing. Managed credential values use environment references
such as `api_key_env`; neither validation nor listing resolves them. Legacy freeform
customization reads are redacted because their contents may include credentials.
Do not place literal credentials in a CLI argument. Validation performs no network
or source-path availability check; opening still belongs to the adapter.

## Package descriptors and limits

Provider packages may add a `liuxin.provider_descriptors` entry point, matching
their `liuxin.providers` name, with value `package.name:descriptor.json`. This is a
data location, never an executable entry point. The descriptor must belong to the
same distribution, appear in its wheel records, and fit within 64 KiB. Version 1
contains `name`, `fields` and optional `capabilities`; fields support string,
boolean, integer, number and string-array types, required/default, enum and minimum.
All eight standard/native Provider contributions carry packaged descriptors.

ZIP manifests optionally use `liuxin-plugin.json`, version 1, with matching `name`,
`plugin_version` and explicit `can_disable`. Plugin code remains trusted code;
management is not a sandbox. Public package publishing and a GUI are not provided.
Database, Storage, utility, maintenance and terminal lifecycle
mutation remain with their existing domain owners.

The [native package service](package-generations.md) now provides exact-version
PyPI/local-wheel plans, staged installation and upgrades, removal, explicit
activation and rollback through `plugins.packages.*` Core routes and
`liuxin plugins packages` commands. It shares this component's command journal and
leaves enablement and configuration intact. The curated catalogue and new family
packaging contracts remain PL-06 follow-ups. The ZIP host remains an explicitly
labelled compatibility route during migration.

The private Provider handoff ZIP remains excluded from Git and build inputs.

## Preferences through Core

[Plugin preferences through Core](preferences-through-core.md) documents the
central API, scoped SDK, named profiles and captured worker settings. Configuration
administration and the new API share ProviderSources' canonical revision owner and
publication lock. `plugins.configure` edits the selected Provider profile; earlier
revisions remain available to queued jobs. General plugin settings commit with
receipts in the existing management component. Legacy customization keeps its
captured owner until explicit migration to the supplied mapping adapter.

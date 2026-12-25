# Plugin lifecycle, upgrades and availability

Implemented on `plugins-lifecycle-review`, **2026-12-04**. This supplements the
[composition contract](plugin-composition.md) and [Core preferences API](preferences-through-core.md).
The [review record](lifecycle-review-2026-12-04.md) records verification and limits.

## Ownership and composition

An application or standalone file host owns the instances it constructs.
`file_formats.plugin_runtime.bind_plugins()` borrows supplied instances; their
caller owns their eventual retirement. Application composition publishes its
instances to both application lookup and file dispatch. A refresh builds a new
fleet, publishes it, then retires displaced owned instances in reverse order.
Unchanged instances supplied through a binding are retained by identity.

Composition mutations serialize within a process. Dispatch locks protect only
snapshot publication, never provider construction, initialization, or shutdown.
Lookups during refresh can still see the preceding fleet. Reentrant lookups during
first initialization see an empty snapshot; competing first lookups wait for the
same initialization. A lookup snapshot is not an operation lease: an instance
retired between selection and invocation refuses new work.

Ordinary initialization failures remain isolated to the affected provider. The
failed instance gets cleanup, including after partial initialization. An interrupt
aborts composition and retires the newly constructed fleet, preserving the old
publication. If partial-startup cleanup itself fails, composition aborts and reports
both errors. A sorting/publication failure also cleans the new fleet. Constructors
that fail before returning must clean their own resources; prefer acquiring them
in `initialize()`. Trusted plugin side effects cannot generally be reversed.

`shutdown_plugins()` detaches both dispatch views and retires owned instances.
Subsequent implicit application lookup refuses to restart a closed host. Explicit
initialization or a new explicit host context reopens it. Application hosts share
one process configuration owner; they are not independent deployment containers.

## Synchronous calls and cleanup

Use `with plugin.operation(...):` when invoking a shared plugin. It serializes
calls to that instance, exposes its ZIP resources, and restores temporary instance
attributes on every exit. Nested calls restore their enclosing values. File hooks,
metadata readers/writers and metadata-source identify/cover workers use this
boundary. Workers check cancellation again after waiting for admission.

The compatibility metadata switches (`quick_metadata`, `apply_null_metadata`,
`force_identifiers`) use context-local nesting depth. Nested exits, exceptions,
independent threads and independent async tasks cannot reset another context's
switch. Child tasks inherit their parent's context in the normal ContextVar way.
The synchronous plugin lock must not be held across an `await`: an asynchronous
execution host would need its own admission contract.

`retire()` waits for admitted synchronous calls, marks the instance retired and
invokes `shutdown()` at most once. A cleanup failure leaves the instance retired;
all other owned instances still receive cleanup and failures are grouped. This
hook is separate from an archive or format's operation-level `close()`. Shutdown
must tolerate partial initialization and release resources already owned by the
instance. It must not launch more work or depend on importing replacement ZIP code.

Plugin callbacks may query published snapshots. They may not install, remove,
refresh, bind or shut down hosts synchronously from inside a callback; mutation is
rejected before waiting for the composition lock. Request that change through the
owning application after the callback returns. Cancellation does not forcibly kill
plugin code, and cleanup has no artificial deadline. A hung plugin can delay
shutdown; process isolation remains a separate host concern.

Direct calls outside the operation context retain caller responsibility. This
contract does not make all conversion state concurrent: conversion working
directories, shared output streams and full pipeline lifetimes belong to the
conversion host. Code must not mutate process stdout/stderr concurrently and
expect per-plugin isolation; legacy stream restoration is a best-effort repair.

## ZIP generations and installation

The compatibility loader fingerprints archives and reuses an unchanged generation.
A changed archive gets fresh root and helper modules. Failed import restores the
prior loader mappings and module namespace. Operations on obsolete generations
are refused; cleanup remains permitted. ZIP execution serializes through the
loader lock because the `calibre_plugins` namespace is process-global. Native
instances retain independent instance locks.

Installation validates the incoming class and initialization, stages complete
archive bytes beside the destination, and uses atomic replacement. The old archive
and module namespace remain recoverable until configuration and the new fleet
publish successfully. Initialization from the final installed path is checked too.
Removal withdraws the installed archive transactionally and does not also erase
the original downloaded source when a managed copy exists.

An ordinary copy, replace, configuration or startup exception restores the old
archive/configuration/module publication. If recovery itself fails, both errors
are reported and any recovery archive is retained. Failure to discard a temporary
file is logged without undoing a committed publication.

Retirement happens **after** the new archive, configuration, modules and fleet have
committed and after transaction locks are released. A shutdown error therefore
reports a committed upgrade with cleanup trouble; it never rolls old bytes back
under a new running instance. Inspect current inventory before deciding whether
to retry. Obsolete objects must only release their captured resources, not perform
fresh imports or resource loads from the replaced installation path.

These are exception-recovery guarantees within one process. ZIP installation has
no durable multi-file command journal and is not crash-atomic across archive,
configuration and memory. Native Provider configuration retains its existing
recoverable command contract. ZIP plugins remain trusted code; rollback is not a
sandbox or a mechanism to undo arbitrary import side effects.

## Application settings through Core

The actual application host can now be composed through the central service:

```python
with core.plugin_preferences.open_application_plugins() as plugins:
    # settings has been supplied before construction and initialize().
    plugin = next(p for p in plugins if p.name == "Example")
    with plugin.operation():
        value = plugin.settings.get("example_setting")
```

Opening this context is explicit execution. Merely creating Core or inspecting
inventory does not import and start every application plugin. Only one explicit
application host may be open; nested/competing contexts are rejected. The selected
Core component directory must match the process configuration owner.

Native classes declare `preference_fields`, `preference_application_keys` and
`preference_schema_version`. The selected class supplies its declaration without
construction; hosts may instead supply an explicit declaration in advance. Class
declaration discovery is performed during explicit composition, not passive listing.
Settings are scoped as `application:<percent-encoded-name>`, selected profile and
captured revisions. Refresh/reopen supplies a fresh client; existing instances keep
their captured settings until explicitly refreshed. Installation uses the same
preferences owner as the open application host.

An automatically derived declaration is pinned for that Core service's lifetime.
A changed class schema is rejected with `schema_changed`; reopen the Core settings
owner to adopt the new schema and validate existing values. Failed upgrade
validation cannot silently retarget an old instance's settings declaration. An
explicit host-supplied declaration remains authoritative.

Metadata `Source` plugins explicitly opt into an adapter for their existing Option
records and `ignore_fields`. Their `prefs` mapping delegates to the injected Core
client. A valid existing `metadata_sources/<name>.json` file is adopted only into
an unconfigured default profile, using a revision-checked Core command. The source
file is retained unchanged. Unknown fields, malformed values and literal secrets
require review, not silent partial migration. ISBNDB uses `isbndb_key_env`, default
`ISBNDB_API_KEY`; the secret value is resolved at execution and never persisted.

Standalone legacy sources can still use their existing captured component files.
The global metadata orchestration settings and legacy `customize.py.json` remain
with their existing owners; this pass does not duplicate those stores. Undeclared
legacy/global settings are not automatically made into per-plugin preferences.
Future plugin CLI hosts should receive the same scoped client.

## Passive availability and legacy families

Inventory now includes `support_status` and structured `observations`. Each
observation identifies discovery, initialization or shutdown, state, exception type
and a bounded static reason. It excludes exception messages, credentials and
tracebacks. Records are process-local, bounded to the latest 4,096 identity/phase
entries. They are observations, not live probes or a persistent event history.

An active replacement remains available even if an older instance failed cleanup;
the cleanup warning remains visible. No observation means availability is unknown.
Missing and retired families have diagnostic-only rows and no misleading enable or
configure actions. Native Provider/database/storage execution still belongs to
each domain; central management does not instantiate those backends for inspection.

| Family | Classification | Supported owner or limitation |
| --- | --- | --- |
| Device drivers | Unavailable | Removed implementation package; no speculative imports of absent drivers |
| Catalogue exporters | Unavailable | Missing `library.catalogs` implementations |
| `folder_store_driver` | Retired | No active host/callers; use Storage backend contracts |
| Abstract `plugins.api` | Retired | No active host/callers; use native base and domain contracts |
| `database_trigger` | Retired | No active plugin host; triggers belong to database drivers |
| Application/GUI/archive families | Compatibility | Require their domain host; archive consumers still exist |

Retired here means unsupported for new composition. The three historical interface
modules remain importable; this is an explicit classification, not an assertion
that their import paths were deleted. The already removed `plugins.cache` stays
under `utils.calibre_compat.caches.base`. Existing GPL notices remain intact on
calibre-derived modules.

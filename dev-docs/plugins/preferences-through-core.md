# Plugin preferences through Core

Decision recorded **2026-11-29**, at the user's request.
Status: **implemented**, with application composition added **2026-12-04**.
Core supplies the API and neutral SDK, Provider profiles, captured worker contexts
and `core.plugin_preferences.open_application_plugins()`. The latter supplies the
client before real application plugin construction and adopts valid metadata-source
settings through revision-checked commands while retaining the original files.
See the [application settings contract](lifecycle-and-availability.md#application-settings-through-core).
No legacy customization or credential file is rewritten.

## Decision

All application-hosted plugins use one preferences API through Core. The host
supplies a scoped client to each plugin; plugins do not import the global
preference mapping or open preference files as their supported settings API.
Core resolves identity, deployment, settings profile, permissions and persistence.

Central means a consistent service boundary for the selected Core/deployment. It
does not mean a process-global singleton, one physical settings file, or an HTTP
request for every lookup. Local clients can dispatch in process; remote clients
use named Core queries and commands with the same validation and result contract.
This leaves room for caching, batching, storage changes and notifications behind
the API without changing plugin implementations.

Use the existing Core `preferences.*` family as the central public boundary and
extend it with explicit plugin scope. An injected plugin client binds that scope
so ordinary calls do not repeatedly supply plugin identity or deployment paths.
The operations and wire fields are listed below. Existing
application/library preference operations retain their documented meaning.

## Persistence and existing owners

The [configuration ownership contract](../core/configuration-ownership.md) already
provides fixed deployment paths, a context-aware application preference view and
settings capture for managed workers. The [management service](management.md)
provides Provider configuration schemas, immutable source revisions, publication
locking and recoverable command receipts.

The new contract lives in `plugins.preferences`; Core's implementation lives in
`core.plugin_preferences.PluginPreferencesService`. It also composes independently
of a catalogue, for application startup. `create_core` supplies it as
`runtime.plugin_preferences` and accepts passive `plugin_preference_declarations`.
Provider declarations come from installed, package-owned JSON descriptors.

Application `Preferences` now serializes writers with a process-shared lock,
checks the loaded file revision and publishes an fsynced replacement. Independently
loaded stale writers receive `ConfigurationConflict`; refresh and retry are
explicit. Batch changes publish once, mutable reads are detached, and failed
writes or reloads restore the previous complete memory view. An exception after
replacement is an uncertain outcome: inspect/reload the file before retrying.
These guarantees cover the INI owner, not arbitrary external edits to the legacy
component files it reads. Application scopes retain their existing Core endpoint
semantics; the recoverable plugin commands below own their own receipts.

General plugin overrides and profile selection commit with command receipts in
the existing plugin-management SQLite component. Provider profiles contain only
references to immutable `ProviderSources` configurations. A bounded `profiles.json`
index atomically selects the profile; earlier `active.json` is used until profile
adoption. Direct source configuration and `plugins.configure` edit the selected
profile through the same source publication lock and canonical revision history.
Provider commands retain an intent before pointer publication, recover an uncertain
publication, and refuse to undo a later independent edit. An adoption marker makes
a missing profile index an explicit failure, preventing fallback to a legacy
selection. Recovery journals also bind the captured settings identity.

## Ownership and composition

| Owner | Responsibility |
| --- | --- |
| `plugins.preferences` contract | Small passive protocol and value/result types usable by plugins without importing Core assembly |
| Core preferences service and clients | Bind scope and authority; validate requests; route to the owning store; expose local/remote queries, commands and receipts |
| Configuration/storage owners | Durable writes, revisions, snapshots, migrations and concurrency control |
| Plugin host | Declare/register settings and supply the correctly scoped client before plugin initialization |
| Plugin implementation | Declare defaults and constraints; consume supplied settings; request changes through its client |

Keep the dependency direction explicit: Core implements/injects the neutral plugin
contract. Generic file-format mechanics and plugin declarations must not import
Core's runtime or initialize the application to obtain settings. Standalone hosts
can provide an explicit in-memory or captured adapter implementing that contract;
such adapters must report their persistence capability and cannot claim a durable
write. Application-hosted persistent writes route through Core.

The plugin context offers relevant shared application settings for reading and a
separate read/write view of the plugin's own settings. Access to unrelated host or
other-plugin settings requires explicit host authority. A bound identity in an
in-process client is API discipline, not a sandbox for trusted Python code. Remote
authority is established by the server, not by a caller-provided plugin ID.

## Scope, profiles and operations

Settings identity includes deployment, stable plugin contribution, configured
instance where applicable, and named plugin settings profile. Deployment selection
and plugin profile selection are distinct operations. Library-specific settings
require an explicitly supported library scope; they must not silently fall back to
the process default or another open catalogue.

The interface must cover:

- Schema/default descriptions and independent snapshots of effective values.
- Validated get, set, bounded batch update and reset-to-declared-defaults.
- Named settings profile creation, inspection and explicit selection, with clear
  deletion rules for profiles retained by running work.
- Revision-checked atomic updates, explicit conflicts, command IDs and recoverable
  outcome receipts. Replaying a completed command must not undo a later edit.
- Secret references, redacted diagnostics and validation errors that do not echo
  credentials. Preferences are not a general secret store.
- Clear effective timing and persistence capability in results. A failed durable
  write must not leave a reported successful update or an unexplained memory-only
  value.

Declared plugin defaults and stored profile overrides determine effective plugin
values. Inheritance from application defaults must be explicit in the schema;
matching key names alone must not cause fallback across namespaces. Operation-only
overrides require an explicit `operation_override: true` field declaration and are
validated and captured without persistence. Identity-bearing settings such as source
roots cannot be overridden unless their host declaration explicitly permits it.
Validation and schema inspection must remain passive and bounded.

Existing `plugins.configuration.*` administration and `plugins.configure` use
the same canonical ProviderSources owner and selected profile. Provider options retain one
canonical revision history in `ProviderSources`; adding a central preferences API
must not create a second authoritative copy in the application INI. Legacy
customization retains its existing captured owner. Metadata-source files remain
the standalone fallback; explicit Core composition adopts supported values once
into an unconfigured default profile. The mapping adapter does not silently copy
credentials or merge settings from another deployment.

## Lifetimes and workers

The host binds a concrete scope when composing an instance. Selecting another
deployment or named settings profile affects future composition/operations under
the documented refresh policy; it cannot redirect an existing instance's files.

Running operations and queued/retried jobs retain their accepted effective settings,
profile identity and revisions. Workers receive a captured view through the same
neutral contract. A worker that needs to change future settings must use an
explicit authorized Core client; modifying a captured mapping is not persistence.
Application and plugin settings needed for a job must be captured coherently, or
submission must reject/retry a detected revision race.

Per-key reads from a captured view can be local and cheap. Live refresh is explicit;
cached values must retain revision and effective-timing semantics. Durable settings
changes must not depend on a catalogue being open. Plugin CLI contributions receive
this same scoped client through the opt-in [CLI execution context](cli-execution-context.md).
Their settings stay with the client-local installation, independently of the Core
connection they use.

## Public operations and clients

All new routes require `scope="plugin"`, `contribution`, optional `instance`, and
optional `profile`. Omitting profile resolves the selected profile once when a
client is constructed. Provider scope requires an instance. Remote access requires
the server's `admin` capability; contribution IDs are selectors, not delegated
credentials. Per-plugin restricted remote tokens are not implemented. Local Python
plugins remain trusted code and can access their supplied transport.

| Operation | Behavior |
| --- | --- |
| `preferences.describe` | Schema, defaults, overrides, effective values and revisions; an unconfigured required field remains absent |
| `preferences.capture` | Validate temporary operation overrides into a read-only snapshot without persisting them |
| `preferences.profiles.list` | Selected profile, selector revision and available profiles |
| `preferences.update` | Validate and atomically merge a bounded values object |
| `preferences.reset` | Remove selected overrides, or all overrides; required fields must still be satisfied |
| `preferences.profiles.create` | Create a new named profile with explicit values |
| `preferences.profiles.select` | Compare the selector revision and select a profile for future composition |
| `preferences.profiles.delete` | Retire an inactive non-default profile |
| `preferences.get/list/set/delete` | Existing application/library meanings; explicit plugin scope delegates to this service |

Mutations require `expected_revision` (null for an unconfigured profile). The
client also sends captured schema/application dependency revisions. Results include
`command_id`, `revision`, `state`, `durable`, `effective`, and `replayed`.
`commands.outcome` inspects retained receipts. Profile names cannot be reused after
retirement; a namespace retains at most 64 profiles, including retired names.
Default and selected profiles cannot be deleted. Captured workers retain values
and immutable Provider revisions after an inactive profile is retired.

```python
from LiuXin_alpha.plugins.preferences import PluginPreferencesClient, PreferenceScope

settings = PluginPreferencesClient(
    core,  # local Core or an authorized RemoteCoreClient
    PreferenceScope("provider:gutenberg", "public-books"),
)
settings.update({"rdf_archive": "/exports/gutenberg.tar", "timeout": 20})
settings.refresh()  # adopt the completed change in this instance
operation_settings = settings.for_operation({"timeout": 45})  # no persistent change
settings.create_profile("overnight", {"rdf_archive": "/exports/gutenberg.tar", "timeout": 60})
profiles = settings.profiles()
settings.select_profile("overnight", expected_revision=profiles["selection_revision"])
# settings is still bound to its original profile; future clients select overnight.
```

A declaration's `application_keys` allowlist controls shared reads. A field may
explicitly name `application_default`; equal key spelling alone has no effect.
Gutenberg's timeout inherits `network_timeout` when that shared key is supplied,
falls back to its declared 30 seconds otherwise, and accepts a profile override.
Stored credentials use `*_env` references; resolved credentials are execution
options, never written into preference snapshots or receipts. References are
captured; the worker resolves environment values at execution. This recognizes
structured secret fields/URLs, not arbitrary secrets disguised as ordinary text.

`PluginPreferencesService.client(scope)` composes a client before catalogue
startup. `service.open_provider(instance)` opens a managed Provider with that live
Core client, preserving its admitted options while allowing it to request future
settings changes. An application composing Core afterward supplies the same
application store and manager to both owners.

The host passes a client before initialization through ProviderPlugin's
`context_factory(id, options, preferences)` and
`context_refresh(id, options, destination, check, preferences)` hooks. Existing
factories retain explicit options. Managed workflows receive a read-only
`CapturedPluginPreferences`; a submission race between its declared application
values and the durable application snapshot rejects acceptance. Retried and
independently started workers read their captured profile/revision, not active
settings. Explicit standalone Provider options get the same read contract with
`durable_writes=False`, without starting Core.

For existing application/format plugins, `build_plugins(..., preferences=...)`
accepts a host factory returning a scoped client, and binds it before construction
as `Plugin.settings`. `initialization_preferences(client)` provides the equivalent
explicit construction context. Metadata `Source` uses `LegacyPreferencesAdapter`
when that context is supplied. Reviewed legacy values can be imported through one
normal, revision-checked `settings.update(values)` before composing the migrated
plugin; its old file remains retained. Unmigrated sources keep their existing JSON
owner. Standalone formats do not require a client or import Core assembly.

## Validation and remaining boundaries

The acceptance tests live in `tests/plugins/preferences`, with application storage
regressions in `tests/preferences/test_atomic_preferences.py`. They cover separate
deployments/instances, profile selection and retirement, detached reads, schema and
secret failures, independent-process writers, failure before/after publication,
historical replay, HTTP authorization/parity, constructor injection, queued/retried
work and capture-race rejection. A gated installed-wheel test opens Gutenberg in
two separately started processes after active-profile changes; no network is used.

Validation recorded on **2026-11-29**:

- 291 combined plugin/preferences/Provider/standalone-format regressions passed;
  four gated cases were skipped in that invocation and exercised separately.
- 18 local/HTTP alias, operation-capture and Provider checks passed after the final route cleanup.
- Four disposable PostgreSQL checks passed, including queued/retried settings and
  independently reopened application scopes; the scratch server was stopped.
- Two clean installed-wheel checks passed, including the external Gutenberg worker
  and the full standard-bundle inventory. Wheels exclude the private handoff ZIP.
- 22 developer/public-documentation checks passed. The new API and host adapters
  pass their scoped type check; all 36 cold-import budgets, layer direction and
  protected import-cycle checks pass. The metadata utility budget adds one neutral
  persistence helper; no forbidden dependency or new backward edge was accepted.

Legacy migration remains explicit per plugin. The API does not add delegated
remote plugin credentials, automatic component-file migration, a secret vault,
profile garbage collection, or the separately owned CLI extension system. The
[CLI execution context](cli-execution-context.md) now supplies this client;
additional surfaces can follow the same ownership model.

Tracked as PL-05 in [plugin next tasks](next_tasks.md) and CORE-06 in
[Core next tasks](../core/next_tasks.md).

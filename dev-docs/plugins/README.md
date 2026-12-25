# Plugins

The pre-alpha [plugin SDK](sdk-extraction.md) provides the public authoring
contracts under `LiuXin_alpha_plugins.api`. Its domain APIs share the host's
existing registration mechanisms and compatibility objects.

[Database providers](database-providers.md) replace the complete database facade
while retaining independent backend driver selection.

[Published ecosystem testing](ecosystem-testing.md) checks pinned and newest
releases together in fresh environments, with explicit coverage and upgrade gates.

The [class-by-class extraction inventory](class-inventory.md) distinguishes moved
bases from drafts, missing interfaces and deliberate exclusions. Extraction is
incomplete. The [database-output plan](database-output-plan.md) keeps
`DBOutputPlugin` as an intended family, starting with a SQLite SQL-text dump.

[Surface extension points](surface-extensions.md) let packages add CLI commands and
expose command groups for other packages to extend through the central registry.

The [CLI execution context](cli-execution-context.md) supplies opt-in commands with
local preferences, logging, data paths and managed local/remote Core sessions.
The [current roadmap](next_tasks.md#current-roadmap--2026-12-06) records the remaining
validation, state-evolution, authoring and operational work.

The [extensible manual](extensible-manual.md) uses the same mechanism for offline
Markdown pages and chapters, available through `liuxin manual`.

Lifecycle and management follow-up implemented **2026-12-04**.
The earlier package-boundary review was **2026-10-20**, based on `fc5de7af`.

`LiuXin_alpha.plugins` owns plugin mechanics and application plugin
composition. On 2026-10-19, the former `customize` package was consolidated in
`78a01b61`; the subsequent naming follow-up renames `plugin_system` to `plugins`.
Neither old namespace remains as a compatibility alias. Import contracts and
operations from their owning modules; the package root is passive and does not
re-export them.

Start with the [composition contract](plugin-composition.md) for startup,
provider ordering, refresh and failure handling. Its
[import migration table](plugin-composition.md#import-migration) covers repository
and external ZIP-plugin callers of the retired namespace.

[Lifecycle and availability](lifecycle-and-availability.md) specifies operation
admission, ownership and shutdown, recoverable ZIP replacement, actual application
composition through Core preferences, and the classification of legacy families.
The [December review](lifecycle-review-2026-12-04.md) records the validation.

[Central registry](central-registry.md) documents shared declarations, atomic
snapshots, deferred resolution and scoped attachments across existing families.

[Package installation](package-installation.md) records the accepted direction:
PyPI packages by default, local wheels for Install from file, one installed-package
discovery model, and an explicitly labelled legacy ZIP route during migration.
Core and CLI provide [installation and retained upgrades](package-generations.md).
The recommended catalogue, graphical interface and application-plugin package
migration remain proposed.

[Unified management](management.md) documents passive inventory, deployment and
process scopes, Provider policy, recoverable configuration, queue admission and
the administrative Core/CLI routes added on 2026-11-29.

[Plugin preferences through Core](preferences-through-core.md) documents
the central preferences API, supplied to plugins as a scoped client,
with schemas, profiles, durable updates and captured worker settings. Legacy
component-file migration uses an explicit host adapter.

## Where changes belong

| Change | Owner |
| --- | --- |
| Generic lifecycle, resources and preferences contract | `plugins.base` |
| File-hook and metadata-stream contracts | `plugins.file_types` |
| Persisted plugin customization and enabled state | `plugins.configuration` |
| ZIP loading and shared initialization/ordering policy | `plugins.zipplugin`, `plugins.loading` |
| Application startup, lookups and installation/removal | `plugins.application` |
| External record Provider package discovery and ZIP contribution bridge | `plugins.provider_host` |
| Shared inventory, policy and configuration administration | `plugins.management` |
| Shared declarations, snapshots and existing package discovery | `plugins.registry` |
| Wheel planning, staging, activation and rollback | `plugins.packages` |
| Application plugin families and bundled catalogue | `plugins.contracts`, `plugins.builtins` |
| Conversion contracts, implementations and standalone dispatch | `file_formats.conversion`, `file_formats.plugin_runtime` |
| File metadata readers and writers | `metadata.file_sources` |

Sharing one package does not give generic mechanics permission to import the
application host or concrete providers. Internal dependency checks enforce that
direction. The application host extends the standalone file-provider catalogue
and binds its initialized instances into the format runtime; both use the same
loading and priority policy.

[Porting calibre's metadata readers](upstream-calibre-port.md) explains how
LiuXin carries current calibre readers, what it substitutes for calibre's C
extensions and data, and how to port more. Its [status page](upstream-calibre-port-status.md) lists
the readers ported so far, how they compare with the fork's and LiuXin's
readers, the hostile-input findings and the batches still to port.

[Utils plugin layers](utils-plugin-layers.md) covers the separate
`utils.plugins` mechanism: native modules standing in for calibre's compiled
extensions, their pure-Python fallbacks, and installed packages with a vendored
copy behind them, such as python-dateutil.

Conversion-specific guidance remains in [file formats](../file_formats/README.md)
and the [conversion pipeline](../conversion_pipeline/README.md). The persisted
plugin settings are a component namespace within the broader
[configuration model](../core/configuration-ownership.md).

## Remaining work

External record Providers now have a separate
[wheel-first composition contract](../providers/README.md#installing-and-composing-external-plugins).
The [Gutenberg example](../../external_plugins/gutenberg/README.md) is an independent
package with an optional ZIP adapter; it is not a bundled metadata-file plugin.

The old cache contract lives in `utils.calibre_compat.caches.base`. Folder-store,
abstract API and database-trigger interfaces are classified as retired, with no
active composition host. Device and catalogue-export families are explicitly
unavailable. Structured discovery/initialization/shutdown evidence is now exposed
by management; process-wide conversion state remains with its domain owner.

Database, Storage and terminal registration stores retain their domain owners
and feed the central discovery registry through passive adapters. The
[architecture review](../architectural_reviews/architecture-review-2026-09-26.md)
tracks those separate decisions.

## Checks

From the repository root, use the active environment and an absolute source path:

```bash
PYTHONPATH="$PWD/src" python -m pytest -q tests/plugins tests/file_formats/test_plugin_runtime.py -o tmp_path_retention_policy=none
PYTHONPATH="$PWD/src" python scripts/check_layer_direction.py
PYTHONPATH="$PWD/src" python scripts/check_import_footprint.py
```

Package-structure tests reject the retired namespace; the
[installed-wheel checks](../hacking/packaging.md) verify the distributed boundary.
For resource telemetry and broader lanes, see [test streams](../hacking/test-streams.md).

[Next tasks](next_tasks.md) records completed follow-ups and remaining boundaries.

The [capability providers proposal](format-capability-providers.md) of 2026-11-16
sets out a replacement for the one-plugin-per-format model: typed capability
base classes, conversions as routes through providers, staged transforms and
recorded provenance. It is under review and not implemented.

Return to the [developer index](../README.md).

Shared plugin contracts and helpers now live in the separate SDK. See
[SDK development and migration](sdk-extraction.md) for local wheels and compatibility.

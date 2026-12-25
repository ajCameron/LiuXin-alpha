# Plugins lifecycle follow-up review — 2026-12-04

Branch: `plugins-lifecycle-review`. Scope: the three reproduced runtime defects,
lifecycle/concurrency ownership, real application composition through Core
preferences, and structured availability/legacy classification. This is the
implementation review for [the lifecycle contract](lifecycle-and-availability.md).

## Findings resolved

1. Metadata flags were shared mutable booleans, so nested exits and concurrent
   callers could change another operation's behavior. They now use context-local
   nesting, and shared writer/reader calls restore temporary instance attributes
   under the instance operation lock.
2. ZIP upgrades could destroy the installed archive before the replacement copy
   succeeded. Complete files are now staged and atomically published with exception
   rollback for configuration and startup failures. Removal follows the same
   publication rule and preserves the original download when a managed copy exists.
3. ZIP reload could combine a new root module with cached old helper modules.
   Changed archives now replace the entire module generation. Failed imports
   restore the preceding namespace; obsolete instances reject new operations.
4. Refresh and partial startup lacked explicit owned-instance cleanup. Hosts now
   distinguish owned and borrowed fleets, clean partial startup, retire replaced
   instances, and detach explicitly on shutdown. Successful publication survives
   a failure in old-instance shutdown.
5. Holding a registry lock through construction could block a running callback's
   lookup while refresh waited for that callback. Plugin code now runs outside
   dispatch locks. Callback-initiated host mutation is rejected; ordinary lookups
   can inspect the published fleet during refresh.
6. The existing preferences adapter was insufficient without real composition.
   Core now opens the actual application host with clients supplied before plugin
   construction. Native declarations and metadata-source Option records use the
   same schema. Valid legacy metadata-source settings are adopted once through
   revision-checked commands; original files remain intact. Unknown fields and
   literal credentials require review. ISBNDB uses an environment reference.
7. Optional import failures were visible mainly in stderr. Passive inventory now
   exposes discovery, initialization and shutdown evidence separately, preserving
   a working replacement's availability after an old cleanup failure. Removed
   device/export implementations and unsupported historical contracts have explicit
   diagnostic-only classifications.

## Verification

The broad regression command was:

```bash
PYTHONPATH="$PWD/src" python -m pytest -q \
  tests/plugins tests/file_formats/test_plugin_runtime.py \
  tests/metadata/web_sources \
  tests/scripts/test_check_layer_direction.py \
  tests/scripts/test_check_import_footprint.py
```

The initial broad run produced **682 passed, 17 skipped**, and one layer-baseline
failure: the already-reviewed `zipplugin` dynamic import had moved from line 393 to
459. Its recorded location was updated without adding an allowance. Both the
standalone layer check and all **36 cold-import budgets** then passed. New
diagnostic imports were made lazy to preserve the existing import ceilings.

Coverage includes real multi-module ZIPs; failed copying, replacement,
configuration and final-path initialization; committed upgrade with failed old
cleanup; operation/refresh overlap; shutdown and reopening; partial initialization
and interrupts; nested/thread/async metadata flags; queued worker cancellation;
Core-hosted real Amazon and ISBNDB source settings; passive availability; local
HTTP administration; and the existing standalone native HTML conversion smoke.

The 17 skips comprised two PostgreSQL cases, two separately gated installed-package
cases and thirteen public web-source tests. Public provider calls were not enabled.
The local HTTP fixtures ran with loopback access. One existing ISO-639
`codecs.open` deprecation warning remains unrelated to this change.

The final focused run passed **263 tests**, covering the corrected layer baseline,
application composition, ZIP upgrades/removal, metadata worker lifecycle,
availability, wheel-verifier contracts and public documentation boundaries.
One last admission review added coverage for plugins overriding their resource
context: `operation()` still enforces the callback mutation guard. Its focused
base/lifecycle/application rerun passed **29 tests**, and the wheel was rebuilt
and its installed checks repeated with that change.
A final schema-lifetime guard rejects changed application class declarations until
the Core settings owner is reopened, preserving old clients after failed upgrade
validation. Its preferences/host regression run passed **19 tests**.
An earlier focused run passed its 238 tests but hit a teardown error because a
concurrent wheel build created the repository's `build/` directory. That build was
stopped and its artifacts removed; the final wheel was built from an isolated
temporary source copy before completing validation.

The built wheel passed the repository content verifier, including explicit checks
for the new modules and legacy inventory JSON. Both installed-package gates then
passed (**2 tests**) against the new host wheel and the existing standard Provider
bundle. These exercised passive inventory without plugin execution/network access,
Core settings and operation/retirement from installed application code, and
captured external Provider settings in an independent worker. The private handoff
archive and developer documents are absent from the wheel.

Scoped Ruff lint and the repository formatting check pass. Basedpyright reports
**zero errors or warnings** for the new lifecycle, availability, installation and
application-preference declaration modules. This is scoped evidence, not a claim
that every legacy plugin is fully typed. Developer link and reachability checks
pass using the prospective new files as well as tracked content; nothing was staged
merely to satisfy the documentation-link test. `git diff --check` passes.

## Remaining limits

These changes make the synchronous host lifecycle and management boundaries
explicit; they do not certify every legacy plugin or every optional integration.
Python plugins are trusted code, and arbitrary import/initialization side effects
cannot be rolled back. Shutdown has no forced timeout. Direct calls outside an
operation scope and conversion-wide CWD/output state retain their host's ownership.

ZIP installation has exception rollback but no durable multi-file crash journal.
A process crash may require archive/configuration reconciliation. Native Provider
configuration continues to use its existing durable command recovery machinery.
Old ZIP cleanup must release captured resources rather than import or open the
new generation through a replaced installation path.

The application registry still has one process configuration owner. Global metadata
orchestration settings and legacy customization retain their existing stores;
future CLI plugin hosts should receive the same Core settings client. Historical
`api`, folder-store and database-trigger modules remain importable but are declared
retired for new composition. Device and catalogue-export implementations are absent.

The private Provider handoff archive is outside this change and must remain
excluded from Git and distributions. Existing calibre-derived licence notices are
retained. No upstream code was fetched or copied for this follow-up.

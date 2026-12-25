# Whole-database provider hook — 2026-12-16

Implemented the user's request to replace the entire Database facade while retaining
independent lower-level driver selection. The Rust prototype is the sibling
`/mnt/c/dev/LiuXin-alpha-rust`; inspected its README and
`docs/DATABASE_PROVIDER.md` read-only. It documents an incomplete independent
SQLite facade, so it is not automatically activated and no Rust files were changed.

## Implementation

- SDK commit `3a03105e197e14e8d6b8f5d7a03eb3f44d8702af` owns the complete generic
  facade ABC/mixins, constructor protocol, immutable factory declarations and
  optional maintenance hooks. The host retains compatibility aliases and binds
  its row/helper types. Pure contracts contain no host imports or concrete defaults.
- `databases.providers.open_database(database_provider="python", db_type="SQLite", ...)`
  lazily selects a whole facade. Installed factories use
  `liuxin.database_providers`; immutable process-local registration and aliases
  are available. Unknown/ambiguous/broken providers never silently fall back.
- `LibraryServices.open`, `create_core`, connection capture, sync, durable and
  ordinary workers retain `database_provider`. Direct `Database(...)` remains an
  explicit Python choice. Owned/borrowed resources retain existing lifetimes.
- Native objects require neither Python Database inheritance nor attribute injection.
  Explicit SDK ABC virtual registration supports nominal consumers. A slotted,
  independent SQLite test object verifies identity and owned/borrowed cleanup.
- Storage is composed above the facade. Optional maintenance uses public
  `configure_maintenance(enabled=...)` and `get_maintenance_runtime(plugins=...)`;
  Python-specific driver introspection stays in the Python implementation.
- Passive diagnostics distinguish `database-provider` facades from `database`
  drivers. The class inventory has 1,802 entries: 11 facade contracts moved and
  four provider contracts added. SDK call-shape audit covers 28 families / 41 bindings.
- Native providers still need complete row/driver/macro/value and transaction
  compatibility. The current Rust path-only factory requires an adapter and
  remaining facade work before registering it. See
  `dev-docs/plugins/database-providers.md` and the SDK's authoring guide.

## Validation and environment

Used an isolated Python 3.14 environment at `/tmp/liuxin-database-provider/venv`,
with the SDK and example distribution installed from built wheels. Existing user
`.venv` and shared extraction environments were not modified. A clean host archive
with reviewed changes overlaid under `/tmp/liuxin-database-provider/host-check`
was used for filesystem-heavy quality checks; runtime tests used the actual checkout.

- Database/facade/rebinding/lifetime suite: **302 passed, 50 skipped** (mostly
  unconfigured PostgreSQL; one SQLite-specific skip).
- Core/native-provider/lifecycle/workflow/SDK integration run: **127 passed,
  1 PostgreSQL skip**. Includes fresh-process entry-point discovery and the durable
  worker factory selecting an independent provider.
- SDK suite: **574 passed**, one documentation metadata assertion then corrected;
  complete documentation tests after correction: **69 passed**. No remaining SDK
  failure. SDK basedpyright, Ruff, format, purity, stability and source binding audit pass.
- Configured host basedpyright scope: zero errors/warnings; mypy: 647 files clean. Internal type
  fixtures reject 123 invalid mypy and 127 invalid basedpyright examples.
- Layer direction: 2,228 modules, unchanged nine backward edges. One reviewed
  dynamic factory import increases the explicit dynamic-import list to 30.
  All 44 cold-import budgets pass; 648 scoped files pass formatting. The
  reviewed 1,802-class inventory audit passes.

Logs and reviewed SDK application manifest are under `/tmp/liuxin-database-provider`.
The unrelated SDK README/audit files, data submodule checkout and existing stashes
remain outside these commits.

## Delivery

The SDK commit is pushed and its `origin/main` tip independently verified.
The host pins the SDK commit above via `scripts/plugin-sdk-revision.txt`; current
inventory links use the same revision. Host branch: `sdk-pure-api-20261214`;
implementation commit message: `Make complete Database facades selectable providers`.

Final review retained the legacy manually composed catalogue-maintenance graph
fallback, while native providers use the public runtime hook. A focused native
provider/catalogue-maintenance regression run validates both routes.

Final focused provider/maintenance run: **19 passed, 1 PostgreSQL skip**.
Documentation/inventory checker regressions and tracked documentation links:
**39 passed**. Existing six stashes and data-submodule HEAD
`352e6138b5abb9c72207bf59b60ccf6f4af6fd37` independently checked unchanged.

An extra standalone type-check of the previously unscoped
`catalog/maintenance.py` reports eight basedpyright and eleven mypy diagnostics;
the original host baseline reports the same existing issues. The configured
quality scopes pass; this change does not expand that legacy typing project.

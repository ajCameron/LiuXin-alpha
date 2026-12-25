# Surface extension points — 2026-12-05

User requested a meta-plugin mechanism, particularly plugins extending the CLI
through other plugins. Explicitly chose both standalone command groups and
extensions to groups supplied by other packages, starting with the CLI.

Implemented on the existing dirty `plugins-lifecycle-review` checkout. Preserve
central-registry/installer work, the dirty data submodule, and ignored private
Provider handoff archive. Nothing committed or pushed; no subagents used.

## Implementation

- `plugins.registry.extensions`: bounded distribution-owned JSON manifests through
  `liuxin.extensions`; exact named/versioned contracts; deferred implementation
  references; plugin-owned child points. Iterative binding handles missing owners,
  conflicts, cycles, disabled parents and a deterministic 64-level depth limit.
- Default PluginManager discovery merges Provider and extension declarations,
  sharing distribution rows. Existing enable/disable policy and receipts apply to
  extensions; removed contributions retain policy. No new persistent service.
- `surfaces.cli.extensions`: host contract `liuxin.cli.command.v1`, root point
  `liuxin.cli.commands`, declarative groups, scalar arguments, typed options and
  boolean flags. Groups expose one child point and have no implementation. A leaf
  imports only its selected callable, with current policy checked along its entire
  ownership chain immediately before import.
- Main selects the profile/component scope and managed package generation before
  plugin discovery. Help/completion use JSON only. Completion reuses the captured
  grammar. Built-in dispatch/package recovery bypasses extension binding.
  `app.build_parser()` remains a built-in-only grammar; explicit parser consumers
  inject `CliExtensions` through `create_parser(extensions=...)`.
- Conflicting commands cannot replace built-ins or win by order; malformed groups
  block children. Other valid contributions remain available. Host diagnostics go
  to stderr. Central inventory describes passive validity, not host runtime health.
- Contract/authoring docs: `dev-docs/plugins/surface-extensions.md`. Cross-links,
  management inventory, roadmap, format scope and wheel guards updated.

## Validation

- Final focused manifest/graph/CLI tests: **40 passed**, 24.79s.
- Existing registry/management/Provider/CLI-dependency suite plus focused tests:
  **135 passed, 2 skipped**, 143.13s, with one sandbox socket failure. That HTTP
  admin/parity test then passed with loopback permission (**1 passed**, 18.82s).
  The two skips were unavailable PostgreSQL and installed-bundle testing; the latter
  was subsequently exercised successfully below. The final depth regression was
  added after that broader run and is included in the 40 focused passes.
- Existing operational-family/operator-hardening CLI regressions: **39 passed**,
  105.71s. One existing `codecs.open` deprecation warning.
- Real offline two-wheel test: group package plus dependent command package;
  standalone and nested commands, help/completion without importing either package,
  no group import even at dispatch, retained generation before activation, upgrade
  and rollback. **1 passed**, 88.83s against source; **1 passed**, 49.49s against a
  clean installed host wheel, outside the checkout with isolated Python.
- Installed standard-bundle management plus wheel-verifier regressions:
  **16 passed**, 38.70s.
- Layer direction: 2213 modules, 9 reviewed backward edges, 29 dynamic imports.
  All 37 cold-import budgets passed. All 628 scoped Python files formatted. Affected
  Ruff checks and Basedpyright: 0 errors/warnings. Wheel verifier passed; all seven
  affected implementation files were compared byte-for-byte with wheel contents.

Temporary test tools remain Python 3.14.10 under `/tmp/liuxin-registry-venv` and
`/tmp/liuxin-registry-installed`. Build input `/tmp/liuxin-registry-build`, output
`/tmp/liuxin-registry-wheels`. Isolated two-wheel test copy is under
`/tmp/liuxin-cli-artifact-tests`. Logs include `/tmp/liuxin-extension-regressions.log`,
`/tmp/liuxin-cli-existing-tests.log`, and `/tmp/liuxin-extension-build.log`.

## Deliberate scope

CLI first; terminal retains its existing domain APIs. No arbitrary parser-mutating
callbacks, built-in group extensions, command aliases, variable-arity arguments,
parent-group arguments or async handlers in v1. No Core client is opened for a
handler automatically. Remote Core packages do not supply client-local commands.
Published Core host-binding diagnostics and CLI preference-context integration
remain follow-ups. Plugin execution is trusted Python, not sandboxed execution.

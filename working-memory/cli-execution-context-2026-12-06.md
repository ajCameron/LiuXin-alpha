# CLI execution context — 2026-12-06

Implemented the user-approved execution-context plan on the existing dirty
`plugins-lifecycle-review` checkout. Preserve earlier registry, installer,
surface-extension and manual work, the dirty data submodule and private ignored
Provider handoff archive. Nothing committed or pushed; no subagents used.

## Decisions and implementation

- User selected local and remote Core access, client-local plugin preferences,
  and a separate settings namespace for each command contribution.
- Neutral SDK `plugins.cli.CliCommandContext` and `CommandCoreClient` expose
  identity/version, preferences, logger, data/cache paths and `open_core()`.
  `data.context = "liuxin.cli.context.v1"` explicitly selects `run(args, context)`;
  legacy `run(args)` and command-point contract v1 remain unchanged.
- Optional passive `data.preferences` adapts the existing schema. Core preference
  administration resolves installed extension declarations through a new passive
  manager registration accessor. No imports of handlers or surfaces are needed.
- CLI captures local configuration/profile data with declarations. Invocation
  setup binds the existing Core-owned preference service without a catalogue,
  freezes connection selectors and relative paths before handler import, and
  owns lazy Core sessions through an ExitStack. Sessions close on ordinary or
  exceptional exits; retained live operations reject use after the invocation.
- Context-enabled commands reserve standard connection arguments. Parent/leaf
  policy is checked before context construction, including callers supplying
  configuration paths without the older components argument. Mismatched policy
  and preference component paths are rejected.
- Settings reads retain their captured profile and revision until refresh;
  writes preserve CAS/replay and secret-reference behaviour. Remote server
  authority is unchanged and remote access does not move plugin preferences.
- Data/cache paths use the full identity's SHA-256 under the local component
  plugin directory; constructors do not create them. Logging uses the host's
  existing configuration.
- Added buildable `examples/plugins/cli-context` wheel with a group, command,
  preference schema and manual page. Added the execution contract and dated
  roadmap to developer docs; linked existing authoring/preferences guides.

## Validation

- Final context coverage: **23 passed**. The final local context/legacy CLI group
  was **37 passed**, 39.81s; the separate real HTTP test was **1 passed**, 16.23s.
  Covers actual SQLite Core access, missing database refusal, selected settings
  profiles, frozen relative paths, policy scope consistency, authentication
  failure, read-only remote authority and unchanged server settings.
- Existing CLI/manual/extension/preferences/management/wheel regression group:
  **88 passed**, one pre-existing `codecs.open` deprecation warning.
- Documentation navigation/boundaries: **21 passed**, one tracked-file check
  deselected because this session's new guides are intentionally untracked.
  Separately checked all **59 local links** in affected guides/example README.
- Dependency layer check: **2220 modules**, 9 reviewed backward edges and 29
  unresolved dynamic imports, unchanged debt. All **38 cold-import budgets** pass,
  including a new budget proving the public CLI SDK does not load Core/surfaces.
- Final scoped Ruff/Basedpyright passed, with 0 type errors/warnings. All **641
  formatting targets** passed and `git diff --check` was clean.
- Built host and example wheels in `/tmp`, verified the host wheel and compared
  all six changed/new implementation files with the artifact. The actual example
  wheel (including its host dependency) installed through PackageService and
  passed passive manual access, command dispatch and preference persistence.
- First clean installed-artifact upgrade/rollback run: **2 passed**, 107.39s,
  covering the example's retained settings and cross-package context commands
  alongside legacy commands. The final artifact was rebuilt after path/dispatch checks.
- Source package lifecycle tests: **2 passed**, 214.22s. Both the reference example
  and cross-package context/legacy composition survive upgrade and rollback.
- Final host wheel SHA-256:
  `c527097dacb7f6b030adbf1f17b03460144d494a9a22afd3c50701d35b92325f`.
  Wheel verification passed and all six affected implementation files matched
  source byte-for-byte. Final clean installed lifecycle checks: **2 passed**, 49.71s.
  A separate final installed smoke verified default administrative discovery of
  the example's schema without importing its implementation, followed by command
  dispatch reading the previously persisted settings.

Source-only lifecycle fixtures omit the example's host distribution dependency
because a source-test environment need not install host metadata. The actual
buildable example retains the dependency and is exercised separately against the
installed host. A same-basename pytest collection issue was fixed by naming the
new lifecycle test `test_context_installation.py`.

Loopback HTTP tests require the approved socket-capable execution environment;
the sandbox itself denies socket creation. Tests use only temporary local servers.

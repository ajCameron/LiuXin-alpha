# Central plugin registry — 2026-12-04

Implemented the approved all-family plan on plugins-lifecycle-review after
802b6c48. New work is uncommitted. See dev-docs/plugins/central-registry.md.

plugins.registry contains passive records, atomic snapshots, deferred resolution
and detachable sources. Management projects existing policy/configuration.
Provider metadata, schema and host resolution share snapshots. Core/terminal
attachments detach on shutdown or failed startup. Native formats attach explicitly.
Core/CLI list filters: family, capability, scope. Domain stores and execution
owners remain intact. No new package contracts, installer or ZIP removal.

Completed validation:
- Final registry/integration: 24 passed; Storage plus registry: 48 passed.
- Installed-wheel gates: 2 passed; wheel matches 17 changed/new source files.
- Checker/wheel-verifier tests: 233 passed. All 37 import budgets pass.
- Layer check: 2205 modules, 9 reviewed backward edges, 29 dynamic imports.
- Scoped lint/typing pass; 614 formatting targets clean.
- Host run: 170 passed, one unnamed-terminal failure, fixed and covered by
  final 24/48-test runs. Remote proxy discovery also fixed.

Wider regression exited 120 after filesystem I/O errors; C: reported zero free
bytes. It reached beyond 42%; this is NOT a passing full run. Two early Storage
failures lacked cryptography; the encryption extra was installed and the complete
Storage rerun passed. No live web/PostgreSQL tests enabled.

Logs: /tmp/liuxin-registry-*.log. Python: /tmp/liuxin-pr-192-venv/bin/python.
Private handoff ZIP excluded; unrelated data submodule preserved. No subagents.

## WSL recovery — 2026-12-05

The implementation survived on `plugins-lifecycle-review` at `802b6c48`, still
uncommitted. The previous `/tmp` interpreter and validation artifacts were gone;
the checkout's `.venv` is Python 3.12 and cannot run this Python 3.14 project.
Recreated Python 3.14.10 and dependencies under `/tmp/liuxin-registry-venv`.
Builds, test scratch and telemetry stay under `/tmp`; C: has about 2.9 GB free.

Fresh checks completed:
- Bounded completion suite: **842 passed, 15 skipped, 1 deprecation warning** in
  644.22 seconds, exit 0. Includes both installed-wheel gates, real terminal
  lifecycle hooks on SQLite/APSW, and standalone HTML conversion. Skips are
  2 PostgreSQL and 13 public-web opt-ins. This is the recovery signoff run.
- Registry and host integration: 24 passed.
- Clean installed-wheel management/preferences gates: 2 passed.
- Wheel verification passed; all 17 changed/new source files match the checkout.
- All 37 cold-import budgets passed.
- Layer check: 2205 modules, 9 reviewed backward edges, 29 dynamic imports.
- Registry lint and typing passed; all 614 formatting targets are clean.

An attempted wider domain sweep was interrupted after **369 passed, 7 skipped**
in 679.69 seconds, with no failures. It completed plugins and Providers and reached
real-database terminal tests. This is NOT a passing full run. Database-backed
browser cases took roughly 30–45 seconds each; repeating one against the isolated
Linux source copy still took 53.64 seconds overall (1 passed), so moving source
reads alone does not resolve the runtime. The earlier sandboxed collection was
also interrupted after confirming loopback sockets were prohibited.

A bounded completion suite covers plugins, installed wheels, standalone file
runtime, metadata web-source fixtures, native format/Storage registries, terminal
components and real lifecycle hooks, plus layer/import/wheel checker regressions.
It ran against the original checkout and permitted local HTTP fixture sockets.
Public live-web/Storage and PostgreSQL tests remain opt-in and were not enabled.
The exhaustive domain sweep remains incomplete; do not conflate it with the
passing bounded suite.

Current artifacts:
- Interpreter: `/tmp/liuxin-registry-venv/bin/python`.
- Installed bundle interpreter: `/tmp/liuxin-registry-installed/bin/python`.
- Wheel: `/tmp/liuxin-registry-wheels/liuxin_alpha-0.0.0-py3-none-any.whl`.
- Logs: `/tmp/liuxin-registry-{focused,installed,regression-final,layers,imports,types}.log`.
- Regression telemetry: `/tmp/liuxin-registry-regression-telemetry-final/`.
- Completion log and telemetry: `/tmp/liuxin-registry-completion.log` and
  `/tmp/liuxin-registry-completion-telemetry/`.
- Persistent, Git-ignored recovery evidence:
  `.tmp/central-plugin-registry-2026-12-05/` contains completed logs, the exact
  completion command, dependency requirements, validation summary and wheel hash.
  These files survive a WSL restart even if `/tmp` is cleared.

No implementation changes, commit or push during recovery. The central registry
changes remain ready for review on `plugins-lifecycle-review`; the handoff is the
only file edited this session. The private handoff ZIP and unrelated data submodule
are preserved. No subagents.

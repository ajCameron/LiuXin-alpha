# Native plugin installation and upgrades — 2026-12-05

User requested installation/upgrades after recovery and review of the central
plugin registry. Implemented on the existing dirty `plugins-lifecycle-review`
checkout. Preserve the earlier central-registry work, dirty data submodule and
ignored private Provider handoff archive. Nothing committed or pushed.

## Implementation

- New `plugins/packages/{service,store,tooling,wheels,runtime}.py` provides exact
  PyPI/local-wheel plans, offline wheelhouses, staged installation/upgrades/removal,
  explicit activation and retained-generation rollback.
- Pip resolves with immutable base constraints; inspection is passive, wheel-only,
  with RECORD verification, cached SHA-256 pins, dependency/extras checks, path and
  module collision checks and rejection of startup hooks/external data layouts.
  Pip runs in an isolated interpreter with child execution denied to prevent source
  builds, including direct URL source archives. No plugin entry points load during
  installation.
- Package state shares `plugins/management.sqlite` and its global command journal.
  Core `commands.outcome` therefore recovers package receipts unchanged. Generations
  publish before receipt commit; replay and stale revisions are enforced. Incomplete
  staging never changes selection; retained files support rollback/live processes.
- PluginManager captures one generation per process, adding site-packages directly
  without executing `.pth`. Changing selection takes effect after restart. Mixed
  component scopes with managed generations are rejected.
- Added admin-only `plugins.packages.*` Core routes and `liuxin plugins packages`
  commands. Local package administration bypasses bootstrap so damaged/incompatible
  selected generations remain repairable. Added `plugin-install` dependency extra.
- Updated packaging verification, format scope and plugin docs, including
  `dev-docs/plugins/package-generations.md` with exact commands and limitations.

## Deliberate limits / follow-ups

No curated catalogue, GUI, new application-family entry points or ZIP retirement.
Existing base-environment packages remain externally managed; no in-place host
mutation or automatic generation garbage collection. Shared namespace packages
and external wheel script/data layouts are conservatively rejected. Base identity
tracks interpreter/version/module inventory, not hashes of every base file.
Planning/staging currently holds the shared management writer transaction; readers
continue, other writers can time out/retry. Moving resolution outside the writer
transaction is a concurrency follow-up. Plugins remain trusted Python code.

## Validation / environment

Temporary Python 3.14.10 environments recovered in the prior registry turn:
`/tmp/liuxin-registry-venv` (source tests), `/tmp/liuxin-registry-installed` (host and
standard Provider wheels), `/tmp/liuxin-packages-host` (host-only Provider install
smoke). Pip 26.3 and packaging 26.4. Isolated build input is
`/tmp/liuxin-registry-build`; wheel output is `/tmp/liuxin-registry-wheels`.
The final wheel's ten changed implementation files were compared byte-for-byte
with the checkout. Build inputs/tests live on native Linux disk; checkout stays on
WSL `/mnt/c`. HTTP fixture suites require loopback-capable tool execution.

Completed during implementation:

- Source installer suite: 17 passed, 311.97s (before adding the final failed-upgrade
  retry regression, which is also included in the clean-wheel suite).
- Existing installed management/preferences integration: 2 passed, 24.40s.
- Live PyPI: `boltons==25.0.0` downloaded, SHA-256 verified and staged in a temporary
  scope without activation. SHA-256
  `dc9fb38bf28985715497d1b54d00b62ea866eca3938938ea9043e254a3a6ca62`.
- Layer direction: 2211 modules, 9 reviewed backward edges, 29 unresolved dynamic
  imports; all 37 cold-import budgets passed.
- Formatting: all 623 scoped files clean. Affected Ruff checks passed. Basedpyright
  on the package service and modified Core/CLI modules: 0 errors, 0 warnings.
- Installable wheel verification passed; final implementation bytes matched.

Additional completed gates:

- Clean-wheel installer suite: 18 passed in 242.53s, exit 0, run from copied tests under
  `/tmp/liuxin-package-installed-tests`, with isolated Python and no checkout
  imports. Covers full version lifecycle, dependency extras/markers, concurrent
  replay, process pinning, hash conflicts, source-build refusal, interrupted
  publication and lost-response recovery, Core/CLI routes and failed-upgrade retry.
- Source failed-upgrade retry regression: 1 passed, 47.60s.
- Real Gutenberg 0.1.0 wheel installed, activated and discovered in a host-only
  environment. Discovery did not import its implementation; explicit Provider
  loading succeeded in a fresh process outside the checkout.

Broader regression: **416 passed, 4 skipped**, one pre-existing `codecs.open`
deprecation warning, 467.99s. Command targeted `tests/plugins` (excluding the new
package directory, tested separately), `tests/file_formats/test_plugin_runtime.py`,
and the layer/import/wheel checker tests. Two skips need PostgreSQL; the other two
installed-wheel gates passed separately with the installed interpreter enabled.

Final review added one offline removal case: removing an explicit root retains its
cached wheel as a resolver candidate when another plugin still depends on it.
That targeted regression passed from source (32.34s) and from the rebuilt installed
wheel (35.30s). There are now **19 distinct installer test cases**, all validated
from both source and installed artifacts across the main and targeted runs.

Final logs and wheel hash/byte-match evidence are retained in ignored
`.tmp/plugin-installation-2026-12-05/` so a WSL restart does not lose them. The final
wheel was rebuilt/reinstalled after the removal correction and again passed wheel
verification and all ten implementation byte comparisons. `git diff --check`
passed. All work remains uncommitted.

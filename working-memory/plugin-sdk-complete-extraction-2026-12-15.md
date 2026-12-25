# Complete plugin SDK extraction — 15–16 December 2026

## Scope and delivery

The agreed extraction is implemented in LiuXin-alpha and the sibling
LiuXin-alpha-plugins checkout. Host starting revision: `83cc0231`; SDK starting
revision: `2bf9c6a`. Implementation and validation are complete. The user requested
coordinated commits and pushes on 16 December; delivery is recorded below.

Old host imports and constructors remain compatibility exports or thin adapters.
Concrete plugins, execution, registries, persistence and host policies remain in
the application. No bulk migration of sibling provider/Calibre-port repositories,
new database export implementation or package publication is included.

The 71 SDK files (61 new, no deletions) were applied to the actual sibling checkout
only after checking original-file fingerprints and validating the staged SDK.
Every applied file matches its validated staged fingerprint. The existing SDK
README and both `docs/reviews/2026-12-14-porting-audit` files are byte-for-byte
unchanged. The pre-existing data-submodule revision and six stashes are preserved.

The SDK package version remains 0.2.0. `scripts/plugin-sdk-revision.txt` and the
inventory now record `05cebfdd96d496ac6fb1a7964c758894e3fcc96d`. Build and install
the matching SDK wheel for local development; CI builds the pinned commit. The
repository's existing Python 3.12 virtual environment was not changed.

## Commit delivery — 16 December 2026

The SDK extraction is commit `b32dc93`; merge commit
`05cebfdd96d496ac6fb1a7964c758894e3fcc96d` also retains the remote's newer release
workflow changes from `2364c26`. The changelog merged cleanly. Incoming changes
affect release tooling, tests and documentation, not the SDK runtime modules.
The SDK was pushed to `origin/main`; the remote branch tip was verified as
`05cebfdd96d496ac6fb1a7964c758894e3fcc96d` before host delivery.

This record accompanies the coordinated host commit on
`sdk-pure-api-20261214`, including the SDK pin and regenerated inventory links.
The SDK README/audit edits and host data-submodule change remain outside these
commits, and all six existing stashes are preserved. Commits use Codex attribution;
global Git identity settings are unchanged.

The exact committed SDK was exported with `git archive` and rebuilt independently
of the preserved local edits. Delivery checks passed: **557 installed-artifact
tests** (including seven incoming release tests), formatting/lint, typing,
boundaries, stability, API purity, wheel/sdist and strict package checks.
The rebuilt SDK wheel and validated host wheel passed **11 installed-pair tests**.
The updated inventory matches all **1,798 classes** in the coordinated sources.
All **17 inventory tests and 16 documentation tests** pass. The tracked-document
destination check ran in the real checkout because the source archive omits Git
metadata and some documentation assets.
Host source files still match the snapshot used for the full quality/regression
checks below; this delivery adds the pin, reviewed revision and documentation.

Delivery artifact SHA-256 values:

- Wheel: `4d3478ae4d6b9df79281c109ed3eb8868711a196ddabb19041b72aa2efd672e9`.
- Sdist: `d232f91ce38fbb9f5192891836d9a7780da086438d59e6e7f654ce58effe0805`.

The original extraction artifact hashes and validation counts below are retained
as historical evidence. The final SDK check log is
`/tmp/liuxin-sdk-extraction/delivery-sdk-validation.log`.

## Ownership and compatibility

- Native plugin lifecycle declarations/defaults, file hooks, metadata
  reader/writer/transform bases, conversion bases/options, profile calculations,
  metadata-source defaults, archive/catalogue/UI/store/viewer/editor families and
  naming/fingerprint algorithms now live in SDK domain modules.
- `application.PluginBase` captures explicitly scoped `PluginRuntimeAPI` services.
  Host adapters own callback admission, locks, retirement, ZIP/resource handling,
  temporary files, preferences, browser/ranking policy, conversion workspaces and
  catalogue/GUI execution. Composition injects callbacks; the foundation does not
  import those family implementations. Detached SDK construction creates no host.
  The host adapter retains localized default description, author and family labels.
- The ZIP loader and shared plugin assembly accept SDK-only subclasses. Runtime
  tests cover initialization, nested operations, resources, attribute restoration,
  dispatch and retirement through both direct and shared loading paths.
- The complete cache backend/field/table/link hierarchy is in
  `api.cache_backends`; reusable defaults are in `caches`. Generic database/row
  types preserve borrowed ownership. Host compatibility aliases specialize its
  database/row types for static checking and preserve canonical runtime classes.
  Concrete backends annotate pure contracts and inherit default implementations.
- Job backend/request/execution values, encryption key-provider and Palm handler
  interfaces are SDK-owned. Mutable options, cache updates, enums, sentinels and
  other shared values retain identity and supplied collections. Legacy pickle
  lookup paths remain valid. Existing structural `api.caches` ports are unchanged.
- Two compatible inherited signature extensions are explicitly recorded in
  `api/coverage.json`: LiuXin metadata reader accepts both `ftype` and historical
  `file_type`; archive exit accepts the historical named exception arguments plus
  optional positional arguments. The structural protocols are unchanged. The
  reader constructor's former duplicate `self` forwarding is corrected.
- The coverage audit follows aliases and adapter ancestry without importing the
  host, and rejects unreviewed signature changes. The class inventory resolves
  migrated anchors through the same cycle-safe alias resolver used for other
  entries. Independent SDK cache authoring and installed host tests were added.

## Reviewed inventory

The coordinated source inventory contains **1,798 classes**: 349 extracted,
956 host-owned, 275 implementations, 93 SDK-native, 105 draft-only SDK proposals,
19 retired and one planned. There are **no missing or draft-only host entries**.
`DBOutputPlugin` is the sole planned family and remains a separate export feature.
The ledger records the working-tree review and starting revisions explicitly.

The architecture baseline changes only five existing dynamic-import source line
numbers. No dependency allowance, edge or graph metric was relaxed: 2,227 modules,
nine reviewed backward edges and 29 unresolved dynamic imports remain unchanged.

Canonical documentation:
[SDK development](../dev-docs/plugins/sdk-extraction.md),
[class inventory](../dev-docs/plugins/class-inventory.md), and the sibling SDK's
`docs/native-extraction.md`.

## Validation evidence

Validation used isolated Python **3.14.11** under
`/tmp/liuxin-sdk-extraction`. The SDK was installed from its built wheel; the
application source was not placed on the SDK-only test environment's import path.
The host quality suite ran against a clean baseline archive plus the exact changed
files, with its own temporary environment, preserving the user's existing venv.

- SDK installed-artifact suite: **550 passed**. Includes independent examples,
  packaged docs, contract/value semantics, import purity and migrated-coverage
  audit regressions.
- SDK basedpyright: zero errors/warnings across 248 files. Ruff lint/format:
  303 files clean. Boundary, stability and API-purity checks passed.
- SDK host-coverage audit: **27 families / 30 bindings**, without host imports.
- SDK wheel/sdist build, strict Twine checks and release artifact checks passed.
- Full host quality suite passed: formatting 646 files, annotations 484 files,
  import-cycle checks 290 protected modules, layer direction and all 44 cold-import
  budgets; lint and complexity checks passed. Basedpyright: zero errors/warnings;
  mypy: 646 source files clean. Internal type-contract checks accepted valid
  examples and rejected 127 invalid examples with basedpyright and 123 with mypy.
- Built host + SDK wheel integration: **11 passed**, with both packages loaded
  from an isolated installation and Python `-I`, without repository conftest or
  source-path injection.
- Focused host selections: 69 lifecycle/application/format/source tests, 117
  cache/standardization/inventory tests, 22 import-boundary tests and 54 additional
  inventory/SDK integration/standardization tests passed. These selections overlap;
  do not add their counts to the broad run below.
- Reviewed inventory matches the actual sibling SDK checkout. `git diff --check`
  passed.
- Final localization probe and 33 focused regressions passed; documentation link
  and navigation checks: 16 passed. Rebuilt host/SDK wheel integration: 11 passed.
- Broad affected host regressions: **1,388 distinct tests passed, 71 existing
  skips, zero failures**. All 1,453 collected test nodes are accounted for: 1,388
  passes and 65 test skips, plus six module collection skips. The serial run
  completed 685 passing cases, six test skips and six module collection skips
  before an intentional interrupt to parallelize the remaining database-heavy
  cases. Four workers completed the remaining 763 nodes: 704 passed, 59 skipped.
  One passing boundary node was repeated; the total counts only 684 serial passes,
  so no case is missed or counted twice. Existing skips cover backend-specific
  semantics, opt-in stress suites, live PostgreSQL and installed-provider fixtures.

Three legacy cache modules cannot collect without the native `speedup.parse_date`
extension: `test_calibre_cache_06_custom_column_semantics.py`,
`test_calibre_cache_07_relation_field_semantics.py` and
`test_calibre_typed_subfields.py`. All three fail identically in the untouched host
baseline. They are excluded from the broad run; no unrelated compatibility fix or
test weakening is included. Local HTTP fixture tests run with local socket access.

The broad command uses the installed SDK and absolute host `PYTHONPATH` so child
process tests retain the application import path after changing directories:

```sh
PYTHONPATH="$PWD/src" python -m pytest -q \
  tests/plugins tests/databases/caches tests/utils/jobs \
  tests/storage/test_encrypted_storage.py tests/file_formats/pdb \
  tests/file_formats/test_plugin_runtime.py \
  tests/metadata/web_sources/test_web_sources_base.py \
  tests/metadata/web_sources/test_web_sources_prefs.py \
  --ignore=tests/databases/caches/test_calibre_cache_06_custom_column_semantics.py \
  --ignore=tests/databases/caches/test_calibre_cache_07_relation_field_semantics.py \
  --ignore=tests/databases/caches/test_calibre_typed_subfields.py \
  --disable-warnings --maxfail=5 --durations=15
```

SDK wheel SHA-256:
`cebd72948eeb72f0efe6ad88b0af224d78bef563ee46462c1fa00fff7c950927`.
SDK sdist SHA-256:
`fe078e8cb482362392d5d780f0399cda495d40ccf3d08e36de42edf9eb694a60`.

Temporary evidence lives in `/tmp/liuxin-sdk-extraction`: `sdk-artifact-tests.log`,
`host-quality-final3.log`, `installed-host-tests-final.log`, `host-broad-final.log`,
`baseline-legacy-collect.log`, `inventory-final.log`, `sdk-apply-review.log` and
`release-evidence`, with the final follow-up in `host-localization-final.log` and
`documentation-final.log`. These logs and the extraction scripts are implementation aids,
not project tooling; this record preserves the durable conclusions.
The serial/parallel handoff is recorded in `host-broad-continuation.json`,
`host-broad-collection.log` and `host-broad-continuation.log`; reconciled totals are
in `host-broad-result.json`. The continuation used `-n 4 --dist=load`; the slowest
database-backed transaction cases took roughly two to three minutes each. No
further source fixes were needed during this regression run.

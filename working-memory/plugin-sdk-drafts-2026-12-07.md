# Remaining plugin-family drafts — 2026-12-07

User asked whether every recognizable plugin family in LiuXin-alpha was supported.
The answer was no: caches, inherited application families, native utilities and
retired/unavailable families still needed coverage. User then requested drafts
for all of them. This implements that request as importable API proposals,
not automatic runtime integration or a claim that missing hosts now work.

SDK source commit: `d2f10b7a039b1b4b8eb196f5e108411b753ebb5f`.
Pushed to the SDK remote `main`; the application CI pin has been advanced to it.
SDK version remains **0.2.0,
unreleased**, distribution `liuxin-alpha-plugins`, import `LiuXin_alpha_plugins`.
**Do not publish to PyPI or TestPyPI, create release tags or dispatch release
workflows without a new user decision.** Source publication only is authorized.

## Delivered

`LiuXin_alpha_plugins.api.drafts` contains 13 passive modules with contracts for:

- Full public cache backend method surface, generic child types, common table/
  field/link ports, capabilities, construction and registration declarations.
- Application lifecycle/resources/settings, file hooks, inherited metadata
  readers/writers/synthesis and web sources with typed queues/cancellation.
- Archives, legacy input/output conversion, configuration and profile data.
- GUI action/preferences/shop/viewer/close hooks and an editor declaration.
- Fixed creator/title/name selectors and native utility probes/resolver data.
- Catalogue entry point, a new device inventory/session proposal, retired
  folder-store read/identity migration bridge and historical trigger hooks.
- An explicit migration decision for the duplicate generic plugin ABCs.

The packaged `api/drafts/coverage.json` records **24 families**, their current
host status, evidence paths and promotion gates, plus **30 source bindings**.
`scripts/check_draft_coverage.py --host ../LiuXin-alpha` reads ASTs only and checks
call shapes, properties/decorators, explicit public-method omissions and legacy
management statuses. Baseline host source is `fe82fe40`. It does not verify
annotation/default-value compatibility or prove semantic substitutability.

Canonical SDK docs: `docs/drafts.md`, linked from the README/API/authoring guides.
Strong pre-alpha warnings include an explicit exception to the normal 0.2.x
compatibility promise for drafts. No host runtime imports these proposals;
registries, loaders, transactions, native execution and optional GUIs stay host-owned.

Deliberate differences include bytes archive passwords, keyword-only use at
extractall call sites due to mismatched legacy positional order, safe None defaults
for source identifiers, immutable declaration proposals and pre-initialization
profile data. Cardinality-specific cache mutations remain generic host types.
Device code is a new inventory-only design; catalogue/device hosts remain absent.
Folder-store/generic ABC/trigger systems remain retired. See the guide for details.

## Verification

- Fresh installed wheel, tests/tooling/example distribution extracted from sdist,
  no application installed: **181 tests passed**.
- SDK GitHub checks passed for the source commit:
  <https://github.com/ajCameron/LiuXin-alpha-plugins/actions/runs/47874465086>.
- **135 SDK modules** passed source and independent cold-import boundary checks.
- Ruff check/format and basedpyright passed; no runtime dependencies added.
- Twine strict metadata and wheel/source consistency checks passed. The coverage
  JSON is required and tampering/missing-data regressions are tested.
- Source audit: **24 families / 30 bindings** passed against the current host.
- With the draft wheel installed, host SDK compatibility/API and legacy management
  tests: **83 passed**, one pre-existing codecs.open deprecation warning.
- Standalone examples cover cache snapshots/refresh/invalidation/borrowed DBs,
  metadata streams, source queues/cancellation, simulated device lifetime,
  catalogue failure behavior, UI objects and explicit probes. These are examples,
  not production adapters or hardware drivers.

## Workspace handoff

SDK authoritative checkout: `/mnt/c/dev/LiuXin-alpha-plugins`.
Implementation/test clone: `/tmp/liuxin-plugin-drafts-sdk`.
Final artifacts: `/tmp/liuxin-drafts-dist`; artifact log:
`/tmp/liuxin-drafts-artifacts.log`. These are local build outputs, not uploads.

The user's `availability.py` docstring edit was preserved byte-for-byte (SHA256
`9e23024f9b9bea2c7091e260bbbaac05ed3cc5035f3066ca28b1779a8bde3894`).
The pre-existing dirty `LiuXin_alpha_data` submodule remains untouched.
No agent delegation was used. No host runtime migration was performed.

Next work would be selecting a draft family for host adaptation and promotion;
cache backends are the most concrete active gap. Draft existence must not be
reported as complete working plugin support.

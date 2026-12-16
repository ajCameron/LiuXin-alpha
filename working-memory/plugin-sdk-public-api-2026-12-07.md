# Public plugin authoring API — 2026-12-07

The approved extraction is implemented in the sibling SDK and this application.
SDK source commit: `425aef589a33fb65a9f5572beaf5895dbf2fe2fd` on its remote `main`.
The application CI pin records that revision. SDK remains **0.2.0, unreleased**,
using `LiuXin_alpha_plugins`; consumers require `>=0.2.0,<0.3`.
**Do not upload to PyPI or TestPyPI, create release tags, or dispatch release
workflows without a new publication decision.** This task pushed source only.

## Ownership and compatibility

`LiuXin_alpha_plugins.api` now covers providers, storage drivers and Stores,
database drivers/macros/schema/SQL values, formats, maintenance, CLI, terminal,
jobs, discovery, preferences and extension declarations. Pure storage helpers
live below `LiuXin_alpha_plugins.storage`. There are 122 SDK modules with no host
or third-party runtime dependency, including deferred/type-only imports.

The host retains registries, assembly, execution, persistence, concrete OEB books,
workers, database engines and driver-backed Store adapters. Existing application
paths re-export the same classes, enums, exceptions, sentinels and supported
helpers. Tests cover 72 groups of extracted compatibility objects. Static source
signature tests follow the installed SDK and generic bases.

Database driver/macros and maintenance context contracts have generic host
parameters; concrete database adapters retain `DatabaseAPI` types. OEB capabilities
take a concrete book parameter; terminal interfaces take a host parameter. Jobs
use narrow repository/claim protocols while preserving cancellation, deadlines
and fenced reporting. Host Mypy explicitly follows the installed typed SDK,
preventing its existing `follow_imports=skip` setting from erasing these contracts.

The user chose existing host integration only. No new installed-package discovery,
conversion-pipeline activation or host persistence behavior was introduced.
Storage addresses and Store identities, staged-write ownership, lifecycle rules
and passive imports remain as documented in the SDK API catalogue.

## Examples and verification

The SDK contains an independently installable `examples/contracts` distribution:
record Provider, read-only driver/Store, metadata reader, converter, maintenance
handler, terminal extensions, CLI callable, job handler and discovery source.
Its database class is deliberately an abstract template. Real host backends are
covered by the SQLite, APSW and PostgreSQL suites.

`scripts/build_plugin_wheels.py` includes that example in full builds.
`scripts/verify_plugin_sdk.py` first verifies standalone SDK/plugins without the
application, then installs the host wheel and exercises explicit registrations.

- SDK wheel/sdist verification: 163 tests passed in a fresh environment without
  the application, plus all 122 cold-import/source boundary checks, Ruff,
  basedpyright, strict Twine metadata and artifact consistency checks.
- SDK GitHub checks passed:
  <https://github.com/ajCameron/LiuXin-alpha-plugins/actions/runs/47807049586>.
- Focused host suites: 1,144 passed, 39 optional/tool/live-service skips.
- Database and maintenance matrix: 1,208 passed, 33 skips, using a disposable
  PostgreSQL 16 instance as well as SQLite/APSW. Three teardown checks detected
  a Ruff cache created by concurrent tooling; those three passed when rerun
  without that interference.
- Final compatibility/signature/documentation/workflow selection: 149 passed.
- Basedpyright: no errors; internal fixture accepts valid calls and rejects
  127 invalid examples. Mypy: 640 files clean; its fixture rejects 123 invalid
  examples. Import budgets: 44 passed. Import cycles and layer direction pass;
  four dynamic-import allowances only changed line numbers.
- Four pre-existing missing `Self` annotations on `_MetadataFlag` were completed
  to restore the repository's file-format annotation gate. No behavior changed.
- Python compilation across source, tests and scripts passed.
- The complete `scripts/run_type_checks.sh` gate passed, including both checkers,
  negative typing fixtures, formatting, lint, annotation coverage, complexity and
  import checks. The installed host wheel passed initialization/reopen and
  HTML-to-EPUB conversion smoke checks, covering 2,212 Python files and 456 assets.

SDK local artifact SHA-256:

```text
wheel  0127bd49b270239710667bf9852c5504e7da7a9434f9f11c64bd5bec41cdaf74
sdist  7404102e75ce2ac4584137ed1b00f049d5a5be272bad410f3f542f2fbd3f03ff
```

Implementation and validation ran in `/tmp/liuxin-api-sdk` and
`/tmp/liuxin-api-host` with Python 3.14, then were synchronized to the working
checkouts. Existing SDK `availability.py` docstring edits and the dirty
`LiuXin_alpha_data` submodule are preserved. The SDK edit's SHA-256 remains
`9e23024f9b9bea2c7091e260bbbaac05ed3cc5035f3066ca28b1779a8bde3894`.

See [SDK development](../dev-docs/plugins/sdk-extraction.md) for building and
integrating both repositories, and the SDK's `docs/api.md` for authoring contracts.

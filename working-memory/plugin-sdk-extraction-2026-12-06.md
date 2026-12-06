# Plugin SDK extraction — 2026-12-06

Implemented the agreed separate-repository extraction. The SDK is in the sibling
`LiuXin-alpha-plugins` repository, distribution `liuxin-alpha-plugins==0.1.0`,
namespace `liuxin_alpha_plugins`, Python >=3.14, GPL-3.0-only, no runtime dependencies.
Its initial **local-only** commit is
`19e405b509567fbdbd55cfc7e163567d5afb1275`, also recorded in
`scripts/plugin-sdk-revision.txt`. Git had no configured author, so that commit
uses the explicit agent identity Codex <codex@localhost>; no Git identity settings
were changed. Nothing was pushed or published. Application changes remain uncommitted,
alongside the preceding plugin work. The dirty data submodule was untouched.

## Ownership and compatibility

The SDK owns CLI protocols, preference clients/models/schemas/extension declarations,
the passive registry and package resources, availability observations, literal
secret-reference validation, Provider contracts/specifications, and reusable Provider
helpers. ProviderPlugin/ProviderFactory now live in `providers.plugin`.

LiuXin-alpha keeps execution, configuration, persistence, policy, installation,
Core connections, workers, manual rendering and concrete built-in providers (OPDS
included). Existing public modules explicitly re-export SDK objects through 0.1.x.
There is only one class identity, exception identity and availability store.
Entry-point groups, protocol versions, manifests and saved preference identities
are unchanged. Imports and type checks now use the independent SDK directly.

Open Library, Google Books, Internet Archive, Wikidata and the CLI example now depend
only on the SDK. Gutenberg and Calibre retain their application dependencies.
External implementations remain in the application repository. Pure registry,
extension and Provider tests moved to the SDK; host integration tests stayed here.

## Build and CI

`scripts/build_plugin_wheels.py` builds the SDK first and all consumers into one
wheel directory, with an explicit SDK path override. Sources are staged in a
temporary directory so setuptools cannot interfere with the application's
repository-root test guard. `scripts/verify_plugin_sdk.py` installs the independent
plugins in a fresh environment and verifies that the application is absent.
All dependency-installing workflows build the pinned SDK first. The packaging job
also runs the standalone check. **The SDK commit must be pushed before remote CI
can fetch it.** That publication was not part of this local-wheel implementation.

See [the canonical development guide](../dev-docs/plugins/sdk-extraction.md).

## Validation

- SDK: 128 tests pass, including loopback HTTP; Ruff/formatting and basedpyright
  pass; static and cold-import boundaries cover all 31 modules without the host.
- Actual clean SDK-only environment: independent provider factories, passive
  package discovery and CLI example schema/handler load pass with no application
  package or distribution present.
- Application: 102 initial host/preferences/management tests pass; the interrupted
  loopback cases and remaining provider cases pass in a 37-test follow-up (two
  explicit PostgreSQL/scale skips). A separate 22-test OPDS/managed-source run passes.
- Package lifecycle plus CLI/context/manual regressions: 100 pass. A separate
  focused CLI/manual run passed 79. Final provider-host/compatibility checks: 18 pass.
- Installed wheels outside source: 11 checks pass, then the context upgrade/settings
  test passes after removing the example from the base environment as its fixture
  requires. All eight compatibility checks pass again on the final rebuilt wheel.
- Architecture: 2220 modules, nine reviewed backward edges, 29 unresolved dynamic
  imports; all 44 cold-import budgets pass. 328 lint targets and 641 format targets pass.
- Script regression selection: 275 pass before a smoke-selector correction and
  existing untracked-docs gate; focused rerun passes 31 with that tracked-docs gate
  deselected. Updated CI/compatibility selection passes 44. All 62 local links in
  the touched guides resolve on disk. The tracked-docs gate requires adding the
  earlier untracked plugin documentation as well as this extraction's new guide.
- SDK typing passes. The host's full typed scope exposed two errors in one nullable
  parent-ID lookup; that was corrected and the affected host module now reports
  zero errors/warnings. Seven unrelated missing-psycopg2-source warnings came from
  the disposable environment, which omits that optional typing dependency.
- A fresh wheel installation resolves the SDK, initializes/reopens a catalogue,
  and completes installed HTML-to-EPUB conversion. Its report is under
  `/tmp/liuxin-sdk-wheel-runtime-final.log` after the final artifact rerun.

Final wheels are in `/tmp/liuxin-sdk-release-wheels`. Every one of the host's 2210
and SDK's 31 Python source files matches its wheel byte for byte. Final SHA-256:

- Host: `69f57e66172a378d6f8e6c779f0676ab2e6b327504c893fdee526fec4f5f8fde`
- SDK: `4e010a88d2b49db2a1dd54c38ad00f659348f8726b0f2d2f67c2724c64877a7d`

Temporary verification setup failures were corrected: sandbox-denied loopback,
the package/surface test filename collision (package marker added), the old smoke
selector pointing to a moved test, concurrent build artifacts in the source root,
and type-checker resolution against the unrelated repository-local Python 3.12 venv.

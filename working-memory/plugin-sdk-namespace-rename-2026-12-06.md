# Plugin SDK namespace rename — 2026-12-06

The user requested `LiuXin_alpha_plugins` as the SDK import name, matching the
application's `LiuXin_alpha` capitalization. The installed distribution remains
`liuxin-alpha-plugins`; normalized wheel/sdist filenames remain lowercase.

## Implementation

- SDK commit `33a7da52a1e1eef966a19515eb0a2bb4d9d26170` is pushed to
  `ajCameron/LiuXin-alpha-plugins/main` and fast-forwarded into the sibling checkout.
  Its 31 modules, package discovery, typing marker, tests and boundary/artifact
  tooling use `LiuXin_alpha_plugins`. Runtime definitions are unchanged after
  substituting the namespace, verified with an AST comparison.
- The next SDK version is **0.2.0, unreleased**. Removing the old import namespace
  is a breaking change under the documented 0.1.x policy. No lowercase alias is
  supplied. The changelog and guides explain the migration and distinguish this
  checkout from the historical TestPyPI 0.1.0 artifacts.
- Updated application wrappers, direct/dynamic imports, provider implementations,
  CLI example, tests, packaging checks and docs. Host and SDK-based plugin
  dependencies now require `>=0.2.0,<0.3`. The coordinated build helper checks 0.2.x,
  and `scripts/plugin-sdk-revision.txt` pins the pushed SDK commit above.
- Application compatibility modules still re-export the SDK's actual objects,
  exceptions and availability store. Entry-point groups, protocols, manifests
  and saved settings are unchanged. No SDK implementation is bundled into the
  application wheel; checks reject either spelling of an accidentally bundled SDK.
- The authoritative external plugins remain in this application's `external_plugins/`.
  The separate older `LiuXin-alpha-providers` checkout has no SDK imports and was
  left untouched.
- The SDK's existing uncommitted `availability.py` docstring edits were backed up
  and carried **byte for byte** into `src/LiuXin_alpha_plugins/availability.py`.
  They remain uncommitted and were excluded from the SDK rename commit. The case-only
  directory rename was completed explicitly on the mounted filesystem.

## Verification

- **156 SDK tests passed** against the wheel in a fresh environment outside source.
  New negative cases reject the retired namespace in wheel/sdist contents. The
  installed check proves the capitalized namespace is available and lowercase
  imports are absent. Ruff, formatting, Basedpyright (zero errors/warnings), all
  31 module boundary checks, strict Twine and artifact comparisons passed.
- SDK CI passed: https://github.com/ajCameron/LiuXin-alpha-plugins/actions/runs/47716713513 .
- Rebuilt SDK, application, six providers, standard bundle and CLI example wheels.
  Consumer metadata requires `>=0.2.0,<0.3`. The application wheel passes inspection.
- Standalone SDK/provider/CLI checks pass without the application installed.
- **11 installed-wheel tests passed**, covering eight host compatibility cases,
  the separately started captured-preferences worker using rebuilt Gutenberg,
  passive standard-bundle management and the complete installed provider bundle.
  Fresh installed dependencies pass `pip check`.
- All **44 cold-import budgets** and **641 formatting targets** pass. Broad lint
  finds 22 existing warnings in legacy code and no new warnings, compared with HEAD.
- The broader application selection passed **397 tests, 7 skipped**, covering
  plugins/preferences/management, providers, Core, CLI, packaging and documentation.
  Installed gates are exercised separately; live PostgreSQL, remote-service and
  100k scale gates remain unrun. The complete configured host Basedpyright scope
  passes with **zero errors and warnings**, after linking the temporary environment
  and installing the declared optional APSW, PostgreSQL and archive dependencies.

## Publication and environment

**Do not publish to production PyPI without a new explicit maintainer decision.**
No release workflow was dispatched, no new tag was created, and neither index
was changed. Existing TestPyPI 0.1.0 remains available with lowercase imports and
cannot satisfy the updated application's SDK requirement. Continue local wheel builds.

The repository's Python 3.12 environment, dirty data submodule and existing
stashes were preserved. Validation used temporary Python 3.14 environments and a
Linux checkout for static checks. Evidence is retained under
`.tmp/plugin-sdk-namespace-rename-2026-12-06/`. No subagents were used.

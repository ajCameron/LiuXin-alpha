# Draft API documentation and examples — 2026-12-08

User requested docstrings, docs and examples for all the draft plugin families.
Implemented in SDK commit `d7ca7f34667ee53a98432b4d7e06f35f042997a9`.
The SDK source commit is pushed to remote `main`; the coordinated application
pin now points to it. Version remains **0.2.0,
unreleased**. **No PyPI/TestPyPI uploads, release tags or release workflows** are
authorized without a new publication decision. This task publishes source only.

## Delivered

- All **57 draft classes and 210 methods/properties** have docstrings describing
  purpose, declaration fields, generic host types, ownership, results and failure
  policy. Each class points to its runnable family and focused guide.
- **12 guides** under SDK `docs/drafts/` cover all **24 families**, linked from
  `docs/drafts.md`, the README and example README. Each has an executable recipe,
  current host status and promotion requirements. Pre-alpha warnings remain prominent.
- Packaged `api/drafts/coverage.json` now links every family to its guide/anchor
  and callable example. Tests reject missing guides, broken links, absent
  docstrings or incomplete runner coverage.
- `python -m liuxin_api_example.draft_walkthrough --list` lists all families;
  `--all` runs them all; a family selector such as `archives` runs one. Each case
  owns and removes its temporary directory. The separate example distribution
  requires only the SDK and standard library and can run outside the checkout.
- New concrete examples cover application lifecycle/resources/settings, file
  hooks, LX metadata reading and synthesis, full archive ports, cache child
  ports, input/output conversion and configuration/profiles, all UI callbacks,
  standardization/naming, native-module resolution and retired migrations/hooks.
  Existing source/device/catalogue/metadata examples remain in use.

## Important boundaries

The SDK API code is unchanged except for docstrings: stripping docstrings from
all 13 draft modules gives identical ASTs to the previous commit. No signatures,
entry points, host registration, dependency or runtime behavior were changed.

Examples demonstrate authoring, not activation. Device/trigger cases are simulations;
editor/generic-ABC cases use declarations/migration decisions rather than inventing
an executable host. The folder bridge keeps a distinct legacy address type and
scratch ownership. The archive example is limited to flat, unencrypted, read-only
ZIPs in owned disposable directories (32 entries, 1 MiB per member, 4 MiB total
metadata limit); it rejects traversal, duplicate names, links and overwrites.
It is not a production extractor and does not defend against adversarial concurrent
directory replacement. It promises no atomic multi-member extraction.

## Verification

- **230 tests passed** against a fresh installed wheel with tests, guides and the
  example package taken from its sdist, without the LiuXin application installed.
- SDK GitHub checks passed for this source revision:
  <https://github.com/ajCameron/LiuXin-alpha-plugins/actions/runs/47966877987>.
- Every runner case and all **24 Python guide recipes** executed successfully.
- **135 SDK modules** passed source and fresh-process import boundary checks.
- Ruff check/format and basedpyright passed, including structural conformance
  checks for new author implementations.
- Twine strict metadata and wheel/source consistency passed; all 12 new guides
  and the runner are present in the sdist, all 24 linked families in the wheel.
- Existing AST host audit passed for **24 families / 30 bindings**.
- Runtime-code AST identity was checked against SDK `d2f10b7`; no host test rerun
  was needed for docstring-only SDK changes. Do not report the previous 83 host
  tests as a new run for this task.

## Handoff

Authoritative SDK: `/mnt/c/dev/LiuXin-alpha-plugins`.
Work/test clone: `/tmp/liuxin-draft-docs-sdk`.
Artifacts: `/tmp/liuxin-draft-docs-dist`.
Artifact test log: `/tmp/liuxin-draft-docs-artifacts.log`.

The user's existing `availability.py` edit is preserved byte-for-byte:
SHA256 `9e23024f9b9bea2c7091e260bbbaac05ed3cc5035f3066ca28b1779a8bde3894`.
The dirty `LiuXin_alpha_data` submodule remains untouched. No delegation was used.
The next implementation decision remains selecting draft families for real host
adaptation; documentation/examples do not change support status.

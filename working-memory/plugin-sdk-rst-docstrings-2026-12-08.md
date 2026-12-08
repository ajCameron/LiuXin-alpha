# SDK reStructuredText docstrings — 2026-12-08

The user requested reStructuredText docstrings in the plugin SDK for consistency
with LiuXin-alpha. Implemented in SDK commit
`85119623a28076e985a3dbc0eeefe2cc2a1b7ae7`, pushed to remote `main`.
The coordinated application pin now selects that revision. Version remains
**0.2.0, unreleased**; no package upload, release tag or release workflow was used.
Publication to PyPI and TestPyPI remains deferred.

## Convention and implementation

The application convention is in `dev-docs/hacking/Style Guide.md`, under
“Python docstrings.” The SDK now documents it in `docs/authoring.md`, under
“Python docstrings,” linked from this repository's SDK development guide.

- All 210 draft methods/properties now have ordered, meaningful `:param name:`
  and `:return:` fields. All 14 draft dataclasses document their 56 declared
  attributes with `:ivar name:` fields. Existing ownership/failure limits remain.
- Existing multiline docstrings throughout SDK and examples put triple quotes
  on separate lines and separate fields from prose with two blank lines.
  Plain prose and established `Example:` sections remain valid reStructuredText.
- Repaired an unmarked code block in the maintenance contract and the
  `allowed_types__` literal being parsed as an anonymous hyperlink.
- `tests/test_docstrings.py` parses every existing SDK, example, script and test
  docstring. It rejects malformed RST, Google/NumPy parameter sections, Markdown
  fences and empty fields; validates multiline quote layout; and checks draft
  fields against signatures/dataclass attributes.
- Sphinx `class`, `func` and `meth` roles are accepted syntactically using test
  parser roles. This does not resolve cross-reference targets or build a Sphinx
  website. The check is not a requirement to add docstrings to every previously
  undocumented private helper or to invent a standalone example for every hook.
- Docutils is a test-only optional dependency, also installed by the fresh-wheel
  test harness. Runtime dependencies remain empty. Markdown documentation stays
  Markdown. New/substantially edited docstrings should follow the complete
  authoring convention; existing terse prose is valid RST.

## Verification

- **242 tests passed** in the fresh installed-wheel environment, using tests and
  examples from the sdist with no application installed. This includes 12 new
  docstring checks and the existing 24 runnable families and guide recipes.
- **1,509 SDK and 58 example docstrings** are covered by the syntax scan, plus
  script/test docstrings. 382 SDK/example docstrings were changed.
- All **147 SDK/example modules** have identical ASTs to `d7ca7f3` after removing
  docstrings. No runtime statements, signatures, defaults or annotations changed.
- Ruff check/format, basedpyright, strict Twine metadata, distribution consistency
  and all 135 module boundary checks passed.
- GitHub SDK checks passed for the pushed revision:
  <https://github.com/ajCameron/LiuXin-alpha-plugins/actions/runs/48180370492>.
- The host AST coverage audit passed for **24 families / 30 bindings**.
  Application regression tests were not rerun for these documentation-only changes.

## Local edits and handoff

Authoritative SDK: `/mnt/c/dev/LiuXin-alpha-plugins`.
Work clone: `/tmp/liuxin-rst-docstrings-sdk`.
Artifacts: `/tmp/liuxin-rst-docstrings-dist`.
Artifact log: `/tmp/liuxin-rst-artifacts.log`.

Three local SDK docstring edits existed at the start:

- The `archives.py` module's separate quote lines are retained in the new commit.
- The `caches.py` method's separate quote lines and original prose are retained;
  its previously empty `:return:` field now has a meaningful description.
- The `availability.py` module/class quote edits remain **uncommitted local
  changes**. A separate multiline quote fix in `observe` is committed; the final
  file SHA256 is `b3cc3fa432103464fc8eaf0b69af56dcdac2a3c8031357a7e7fe03e542eeecd7`.
  The original local diff is retained with originals in `/tmp/liuxin-rst-user-edits`.

The untracked SDK `.idea/` directory and dirty application `LiuXin_alpha_data`
submodule were untouched. No delegation was used. Temporary conversion helpers
are one-off scripts; do not rerun them against the updated source.

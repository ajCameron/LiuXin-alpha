# Extensible manual — 2026-12-05

User asked for an extensible manual following the plugin-owned CLI extension
points. Implemented an offline content contract and CLI reader on the existing
dirty `plugins-lifecycle-review` checkout. Preserve previous registry, installer
and surface-extension work, the dirty data submodule and ignored private Provider
handoff archive. Nothing committed/pushed; no subagents or network operations.

## Implementation

- New `manual.catalog.ManualCatalog` and immutable `ManualTopic` metadata provide
  listing, chapter children, reading and case-insensitive full-text/keyword search.
  This content owner imports no surface or Core; readers supply a captured registry.
- Contract `liuxin.manual.topic.v1`, root point `liuxin.manual.topics`, built-in
  Plugins chapter point `liuxin.manual.plugins`. Packages declare Markdown pages
  and chapters in existing `liuxin.extensions` JSON. Chapters expose one named
  point; other packages can add child topics, with normal wheel dependencies.
- `PluginRegistration.resources` captures a frozen `PackageResources` root and
  distribution file inventory. Extension JSON uses the same bounded owned-resource
  reader. Resource access validates package-relative ownership, suffix, root
  containment including symlinks, positive byte limits and UTF-8 without importing
  the resource package. Code loaders remain separate and unused by the manual.
- Index construction does not read page bodies. Reads are limited to 256 KiB;
  CRLF is normalized and terminal controls rejected. Search reads bodies as needed,
  matches all terms, uses topic-name order, and has a default result limit of 20.
- Manual documentation remains readable while commands/documentation are disabled;
  topic state reflects its own declaration and owning manual chapters. Binding
  still rejects incompatible/ambiguous/missing/cyclic ownership. Reserved built-in
  guides/points cannot be replaced by plugin topics. Unreadable bodies have observed
  diagnostics without hiding unrelated pages.
- New `liuxin manual [list|show|search]`, chapter filtering and `--json`. Text output
  is literal Markdown with package/version attribution; JSON includes warnings.
  Profile/component selection reuses extracted `capture_declarations` from CLI
  extension capture. Broken package startup/discovery falls back to bundled guides.
  Failures selecting an unknown topic retain discovery warnings on stderr.
- Bundled pages cover using the manual, plugin installation/upgrade/rollback, and
  extensions. Existing user guides and Unix man pages remain; `liuxin(1)` now points
  to the offline manual. Added package-data and wheel-verifier requirements.
- Authoring contract/examples: `dev-docs/plugins/extensible-manual.md`; updated
  user/plugin indexes, central registry, surface extension docs and roadmap.

## Validation

- Initial combined manual and existing extension tests: **78 passed**, 23.91s.
  After positive-bound and error-reporting refinements, all **41 manual tests
  passed**, 18.29s (three additional size-bound cases).
- Existing CLI dependency/operational-family, registry/management integration and
  wheel-verifier regressions: **79 passed**, 75.00s. One existing `codecs.open`
  deprecation warning.
- Extended real two-wheel CLI lifecycle test with a chapter in one wheel and a
  versioned Markdown page in its dependent wheel: **1 passed**, 69.19s against
  source. Verifies passive manual reads, package version attribution, selected
  docs before activation, upgrade, rollback, and existing lazy CLI dispatch.
- Documentation navigation/portability checks: **15 passed**, 44.95s. The tracked
  destinations check was deselected because this session and earlier work have
  intentionally uncommitted/untracked new documents; a direct local-link check
  separately verified all **61 links in affected guides**, including new files.
  `groff -man -Tutf8 docs/man/man1/liuxin.1` rendered successfully.
- Layer direction passed: 2217 modules, 9 reviewed backward edges, 29 unresolved
  dynamic imports. All 37 cold-import budgets passed. All 634 scoped Python files
  formatted. Affected Ruff and Basedpyright passed with 0 errors/warnings.
  `git diff --check` clean.
- Built/reinstalled host wheel outside checkout. Wheel verifier passed; all 11
  affected implementation/resource files match the wheel byte-for-byte. Isolated
  installed smoke read all three bundled Markdown pages, searched, and verified
  the installed Unix man page under `sys.prefix/share/man/man1`.

- Clean installed two-wheel lifecycle, run with isolated Python outside checkout:
  **1 passed**, 32.80s. Package-owned chapter/page composition, passive reads,
  version attribution, upgrade and rollback all passed against the built artifact.

## Environment and deliberate limits

Python 3.14.10 tools: `/tmp/liuxin-registry-venv` and
`/tmp/liuxin-registry-installed`. Build input `/tmp/liuxin-registry-build`, output
`/tmp/liuxin-registry-wheels`. Isolated lifecycle test copy:
`/tmp/liuxin-manual-artifact-tests`. Logs: `/tmp/liuxin-manual-{focused,final,
regressions,wheel-source,artifact-tests,doc-tests,build}.log`.

The reader prints Markdown; it does not render HTML, fetch links, run samples,
invoke plugin renderers, or launch a pager. No translations, command-to-topic
shortcut, GUI reader, remote Core documentation API or website publisher yet.
Remote server packages do not automatically supply client-local manual topics.
Snapshots capture metadata and ownership; externally replacing base files while
preserving package versions has the existing registry limitations. This is an
initial installed manual, not migration of every existing user guide into it.

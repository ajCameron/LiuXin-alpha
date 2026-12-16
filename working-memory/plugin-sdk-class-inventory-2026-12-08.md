# Plugin class inventory — 2026-12-08

The user requested a class-by-class extraction inventory and confirmed that
`DBOutputPlugin` is an intended database-dump family, suggesting a SQLite dump
first. This turn supplies the inventory and an implementation plan; it does not
implement a dump exporter or extract additional classes.

## Findings and decisions

- Canonical overview: `dev-docs/plugins/class-inventory.md`; complete per-class
  ledger and reviewed JSON live alongside it. Baseline application `bde19d75`,
  SDK `85119623a28076e985a3dbc0eeefe2cc2a1b7ae7` (pin unchanged).
- 1,653 candidate identities: 1,301 host and 352 SDK. Concrete implementations,
  helpers and deliberate exclusions are included, not counted as plugin bases.
- Extension bases: 81 extracted SDK definitions with explicit host aliases,
  28 host bases represented only by drafts, 24 host bases without SDK counterparts,
  16 retired host bases, one planned DBOutputPlugin, and 36 SDK draft protocols.
  Supporting types have separate roles/statuses.
- The 24 missing bases are 20 specialized cache child bases, `JobBackend`,
  `EncryptionKeyProviderAPI`, and Palm `FormatReader`/`FormatWriter`. Another
  14 missing support types belong to cache links/updates and job execution.
- Native Plugin inheritance and constructor behavior have not moved. Structural
  drafts cannot satisfy the ZIP loader's nominal subclass check by themselves.
- `DBOutputPlugin` is planned, not retired. Its misleading placeholder docstrings
  now state that it is not an executable exporter. Runtime AST is unchanged.
- `dev-docs/plugins/database-output-plan.md` proposes SQLite SQL text first;
  binary backups remain a distinct format. Reuse `sql_dump()` but explicitly
  choose a snapshot: today's borrowed primary connection includes pending writes
  and must not be committed/rolled back by the exporter. Cover staging, failure,
  cancellation, restore fidelity and real installed-plugin invocation.

## Maintaining the inventory

`scripts/check_plugin_class_inventory.py` parses both repositories without
imports, honors source encodings, follows explicit aliases/descendants, and
records conditional definitions as variants. It rejects unreviewed classes,
changed direct facts, invalid decisions/evidence and a stale generated ledger.
`--write-ledger` only renders JSON already matching source; it does not assign
ownership to new classes. CI runs against the pinned `.plugin-sdk` checkout.

The broad scan includes false positives deliberately. It does not discover all
dynamic/star-import/callable-only boundaries or prove signatures, effective MRO,
historical class identity or runtime behavior. Existing compatibility tests and
the narrower 24-family/30-binding draft call-shape audit remain necessary.

## Validation and handoff

- Real two-repository inventory check passed for all 1,653 candidates.
- All 14 checker regressions passed, covering discovery, source-only parsing, alias cycles,
  conditional/encoded source, declaration drift, invalid decisions and refusing
  to overwrite a ledger before review. All 52 documentation/CI checks passed.
- Ruff lint/format, checker doctests and reStructuredText parsing passed.
- The initial documentation-link check correctly rejected new untracked files;
  they were staged and that check was rerun.
- SDK source, version, dependency pin and publication settings are unchanged.
  No publishing, tagging, release workflow or remote push is part of this work.
- Pre-existing SDK `availability.py` docstring edits and `.idea/`, and the dirty
  application `LiuXin_alpha_data` submodule, are preserved.

Next implementation: the database-output plan, then the small active contract
gaps and native/cache hierarchies in the overview's recommended order.

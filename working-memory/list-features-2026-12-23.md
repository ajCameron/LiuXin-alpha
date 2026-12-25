# List navigation, sorting, columns, relations and export — 2026-12-23

User requested all five proposed improvements to the sibling host terminal list.

Implemented:
- next/prev retain the last successful list filter, sort, page size and display
  flags. Forward movement uses the old page size; optional limit changes the
  destination size. Failed/empty requests preserve position. browse/use clear
  list mode; normal browse behavior remains. Hints show available directions.
- --sort comma-separated exact/suffix fields; leading minus is descending.
  name/title map to preferred label, id to declared identity. ID tie-breaker.
- --columns comma-separated fields for compact/details/export output, without
  changing search fields. Invalid/ambiguous fields reject before the query.
- --related implies details. Up to five relation tables (works first), three
  records each, and three typed link roles; separate role preview is not paired
  with record previews. Queries use Core relation/predicate boundaries; failures
  and partial results are visible. No extra relation reads in ordinary details.
- --export path.csv/path.json saves only the selected page/range, with selected
  raw columns, filter and ordering. Serialize before exclusive file creation;
  existing files and incomplete sources are refused. No repeated export on paging.
  CSV preserves cell text and quotes embedded separators/newlines; JSON supports
  JSON-compatible values. Related previews are not exported. Parent must exist.
- Help/option completion, paging summaries, operational guide and man page updated.

Validation: existing list/windowed-output tests 50 passed; new feature tests
11 passed, including a real SQLite catalogue with sorted paging, column selection,
JSON export, work/author-role summaries, browse fallback and use reset. Export
round trips include Unicode, quotes/newlines and overwrite/incomplete refusals.
Query errors preserve state; preview reads are bounded. One existing iso639
codecs.open warning. Integration fixture initially used author instead of seeded
aut; corrected and passed. Targeted Ruff and whitespace checks passed.

Tests used /tmp/liuxin-rust-20261223/venv Python 3.14 with sibling SDK src on
PYTHONPATH; local .venv Python 3.12 is unsuitable. Changes are source-only, with
no package build/install, commit or push. Other uncommitted work is preserved.
The unrelated five-part Rust-provider goal remains paused at its quota stop.

## Rebuild requested and completed

Built dist/deb/liuxin-alpha_0.14.0_amd64.deb. Version declarations in pyproject,
_version.py and constants now consistently report 0.14.0 (the earlier numeric
_version.py declaration still said 0.12.0). SHA-256:
f4894a54e042965394463abb18eff5f4f176e3fd4b3af16c8f3214f99a281e09.

Extracted-package check passed using its bundled runtime: real catalogue sorted
paging, chosen fields, JSON export, linked work/role display, and browse/use reset.
Eight changed source modules match the package byte-for-byte. Debian metadata
reports 0.14.0/amd64. No system installation performed. Build uses the existing
dist Rust wheel (not the unfinished Rust-provider candidate). Build and check
logs/report are retained under dist/deb with the 0.14 names. Scratch extraction:
/tmp/liuxin-0.14-package-check-6blpozu1.

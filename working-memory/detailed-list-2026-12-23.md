# Detailed catalogue lists — 2026-12-23

User requested a nicely formatted expanded search/list view for agents and other
records. Implemented `list <table> --details [text | --search text] [START:END]`.
The flag goes immediately after the table. Existing filtering, ordering, result
positions, limits, empty results and incomplete-source warnings are preserved.
Each result has a position/table:ID heading and uses the existing grouped-field
renderer. Windowed output retains reflowable sections for F9/resize and existing
scrolling; ordinary list output is unchanged. Existing cell preview limits and
bounded scrollback still apply. Help, option completion, operational guide and
man page describe the option.

Validation: list and original output suites passed (46 tests); expanded output
suite then passed (13 tests), adding detailed agents/works/files/stores cases
through F9 expansion and resizing. Real SQLite coverage includes filtered detail
cards and no matches. Targeted Ruff checks and git diff --check passed. One
existing iso639 codecs.open deprecation warning. Local .venv is Python 3.12 and
cannot import the current SDK; successful tests used Python 3.14 from
/tmp/liuxin-rust-20261223/venv with sibling SDK src on PYTHONPATH.

Changes are source-only: no package build/install, commit or push. Preserved
prior uncommitted host work. The broader Rust-provider goal remains paused.

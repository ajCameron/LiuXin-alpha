# CLI help and text-browser entry — 2026-12-22

Bare `liuxin` now presents getting-started commands and exits successfully.
`liuxin terminal` delegates to the existing interactive text browser, preserves
the root `--system-root`/`--profile` selectors, and forwards terminal options
including `--help` and `--ui-mode`. The CLI operations guide and regression
coverage were updated.

The host package version is aligned at **0.1.0** in `pyproject.toml`,
`src/LiuXin_alpha/constants/__init__.py`, and `src/LiuXin_alpha/_version.py`.
The available source-test interpreter is Python 3.12, while the sibling SDK
requires 3.14; focused pytest collection therefore fails before test execution.
Syntax compilation and `git diff --check` pass.

For the Ubuntu 24.04 amd64 package, use `/opt/liuxin/runtime` as the CPython
3.14 build prefix and the existing Rust wheel under
`../LiuXin-alpha-rust/dist/`. The currently installed package predates this CLI
entry and version bump and must be rebuilt/reinstalled before installed-usage
checks. Keep the dirty `LiuXin_alpha_data` submodule out of the change.

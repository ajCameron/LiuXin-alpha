# Terminal UI work parked — 2026-12-24

The user requested a PR and a pause to pursue a more important test. This work
is parked as a draft on `terminal-background-import-20261224`, based on
`testpypi-candidate-admission-20261218`. Do not merge or continue feature work
until the user resumes it. The separately paused Rust provider work is unchanged.

The branch contains the guided/background folder import, list/detail improvements,
console scrolling/editing/path completion, and Windows file-URI conversion fix.
The unrelated `Claude outputs/` directory and data submodule changes are excluded.

Version 0.15.0 was built and verified, not installed. See
[background import evidence](background-folder-import-2026-12-24.md) for the
62-test final focused run, 54-test metadata regression run, source/package PTY
checks, artifact path and SHA-256. These test groups overlap.

When returning, inspect the PR state and current worktree before making changes.
Cancellation retains committed work; an unresolved accepted worker may finish
after UI close, but the coordinator schedules no subsequent phase.

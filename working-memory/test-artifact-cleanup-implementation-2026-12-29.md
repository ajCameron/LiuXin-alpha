# Test cleanup implementation — 2026-12-29

The audit repairs are implemented locally across all nine audited repositories and
new `../LiuXin-testing`. Start at [implementation report](../dev-docs/architectural_reviews/test-artifact-cleanup-implementation-2026-12-29.md)
and [helper docs](../../LiuXin-testing/dev-docs/README.md). Runtime code does not
depend on the helper; test configurations explicitly load it even with autoload off.

Use `.venv-cleanup/bin/python` for the prepared isolated Python 3.14 acceptance
environment, or install `../LiuXin-testing[pytest]` into another test interpreter.
Prefer `python -m liuxin_testing run -- <command>`; direct pytest also owns scratch.
Arbitrary explicit basetemp paths are rejected. Scratch defaults to delete; debug
retention is explicit and expires after 24 hours. The old aggressive cleaner is retired.

Evidence: `working-memory/test-results/test-cleanup-implementation-20261229/`.
Linux/Windows lifecycle tests, targeted tests across all repositories, ecosystem
build/install isolation, shared metadata adapters and a disposable PostgreSQL cluster
were exercised. See report for exact coverage and limits. Two legacy candidates were
inventoried but retained due incomplete protected-process inspection. No old artifacts
were deleted. Existing dirty work, stashes, worktree registrations and parked UI were preserved.

Next rollout step: commit/review the new helper and consumer changes, then pin the
real helper SHA as CI `LIUXIN_TESTING_REF`; update reusable ecosystem workflow pins
through the existing release process. No commits, pushes or package publication
have been done. macOS and full native/long-soak suites remain unexecuted locally.

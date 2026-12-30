# Cleanup guard: Linux process-exit race — 2026-12-30

Integration CI stopped the file-format and privileged mount lanes with
`guard-error: [Errno 3] No such process`. The mount lane stopped after 13 passed
checks; the file-format lane stopped after 1,154 passed and eight skipped checks.
These were supervisor failures, so cleanup sign-off was withheld.

## Cause and repair

Linux can return ESRCH when a process exits between opening `/proc/<pid>/stat`
and reading the already-open descriptor. Opening a path after exit instead returns
ENOENT. The helper used a direct procfs read for stable kernel start ticks; its
callers handled psutil.NoSuchProcess and FileNotFoundError, but not this raw ESRCH.

The [helper identity reader](https://github.com/ajCameron/LiuXin-testing/blob/9b57712581d7380a94ab42cbdd8f4569fec5ea04/src/liuxin_testing/ownership.py)
now normalizes only the two process-disappearance exceptions from that stat read
to psutil.NoSuchProcess. Permission and unexpected I/O errors still fail closed.
Stable start ticks, boot identifiers and namespace/host checks remain intact.

## Regression and cleanup evidence

Seven new regressions use real processes and procfs descriptors. Three cover
identity, liveness and descendant snapshots; two run an instrumented real guard
while an escaped child continues writing, preserving command return codes 0 and 7
and requiring the writer to stop and scratch to disappear. Two negative cases
check permission and unexpected I/O failures. Five regressions failed before the
repair; all seven passed afterward. Full helper suite: 49 passed, two Windows-only
skips on Linux/Python 3.14. Ruff lint/format and wheel/sdist builds passed.

The host's [post-lane verifier](../../scripts/check_test_cleanup.py) reads run and
worker evidence without recovering or deleting anything. It rejects unfinished
runs, residual scratch, live recorded processes, missing worker evidence and an
empty registry. Its integration tests and workflow contracts passed all 54 checks.
CI invokes it even after failure, in both user and privileged registries for the
quality lane, and after the fast-format and confidence lanes.

## Rollout

Consumer workflows pin helper `9b57712581d7380a94ab42cbdd8f4569fec5ea04`. The host reusable ecosystem workflow
and checkout input pin `ed92543b6695da485d4e0f7348f06c5e9d7b3ad5`. Existing draft PRs receive these updates; the local
editable helper source also receives the focused repair. Unrelated development
work is preserved. Remote matrix and lane results are recorded in the PR handoff
once the updated checks complete; this document does not claim pending CI passed.
The external-tool HTTP 403 and torrent/SDK compatibility failures are separate
rollout blockers and are not bypassed by this fix.

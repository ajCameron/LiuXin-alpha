# Second cleanup review fixes — 2026-12-29

All six rescan findings are repaired locally. Start with the
[closure report](../dev-docs/architectural_reviews/test-artifact-cleanup-rescan-fixes-2026-12-29.md)
and [helper integration guide](../../LiuXin-testing/dev-docs/integration.md).

The changes cover launch registration/cancellation, both nested Gutenberg configs,
benchmark scratch/schema ownership, supervised local/CI entry points, bounded
external recovery without the admission lock, and retained runs in live processes.
An additional pytest early-option bug found by those regressions is fixed as well.

Final acceptance includes 42 Linux helper tests, 35 native Windows helper tests,
11 Python 3.12 regressions, 114 host checks, live PostgreSQL cleanup, and targeted
Rust/ecosystem/compression/torrent consumers. See the report/evidence for exact
skips, package validation and scope. Logs and probes are under
`working-memory/test-results/test-cleanup-fixes-20261229/`.

The maintenance workload's existing second-Core-owner conflict is separate:
failure/abrupt cleanup is verified, but Core behavior was not changed. CI immutable
pins, macOS and full native/soak coverage remain rollout work. Existing dirty work
and legacy artifacts were preserved; no commits, pushes or publication occurred.

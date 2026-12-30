# Test cleanup second review — 2026-12-29

See the [rescan report](../dev-docs/architectural_reviews/test-artifact-cleanup-rescan-2026-12-29.md)
and its portable evidence. Six findings remain open: four P1 and two P2.

- Guard death between spawn and registration leaves a writer alive despite complete cleanup state.
- Two nested Gutenberg pytest configurations were missed (121 found; 119 integrated).
- Benchmark provisioning, hardcoded /tmp scratch and maintenance PostgreSQL schemas escape ownership.
- Some active CI/local runners still use unsupervised subprocesses.
- PostgreSQL cleanup has no connection/lock/statement deadline.
- Closed retained runs block same-process reuse and do not expire while the creator lives.

All 196 prior implementation source hashes matched before review. Existing helper
tests passed again: 31 passed, two Windows-only skips; no residual suite scratch.
Bounded additional probes reproduced the listed behavior; maintenance-specific
paths were reviewed statically. No full application/native/soak or new native
Windows/macOS matrix was run. Logs/probes live in
`working-memory/test-results/test-cleanup-rescan-20261229/`.

Implementation code was not edited during this review. Probe processes, private
PostgreSQL and payloads were removed. Pre-existing artifacts and dirty work were
preserved; no commits/pushes. Next work is the six repairs and new regressions,
followed by cross-platform verification and the previously documented CI pins.

# Supervised confidence cleanup baseline — 2026-12-29

The normal confidence stream passed under the shared supervisor: **324 passed,
3 skipped**, across 37 selected modules. Pytest took 336 seconds; the supervised
command and disposal took 361 seconds. It used `.venv-cleanup/bin/python`
(Python 3.14.11), explicit plugin loading with autoload disabled, and `--maxfail=1`.
The confidence stream already includes the representative database contracts.

Cleanup passed automatically, before an explicit recovery check:

- Scratch: **0 bytes / 0 directories** after exit.
- Pending runs: **0**; live recorded workers: **0**.
- Recovery actions: **none**.
- Peak sampled scratch: **10.87 MiB**, sampled every five seconds.
- Minimum sampled free space on the Windows backing drive: **46.49 GiB**.
- Default limits remained 10 GiB per run, 20 GiB total scratch and 10 GiB minimum
  free space. The supervised command had a 20-minute deadline.

Two skips reported database views without usable ID rows. The third was the OEB
polish internal suite because this development interpreter lacked `cssutils`.
Installed the project's declared `cssutils>=2.11,<3` conversion dependency
(resolved to 2.15.0) under supervision, then ran the complete OEB polish smoke
module: **5 passed, no skips**. That follow-up also left zero scratch, no pending
runs or live recorded workers, and required no recovery. The five checks overlap
with the original confidence run; they are not five additional distinct tests.

All three task registries (confidence, dependency installation and OEB follow-up)
were archived before removal. Compact logs, JUnit, five-second samples and ownership
records are intentionally retained under
[`test-results/test-cleanup-confidence-20261229/`](test-results/test-cleanup-confidence-20261229/).
The portable [evidence record](../dev-docs/architectural_reviews/evidence/test-artifact-cleanup-confidence-2026-12-29.json)
contains results, limits and artifact hashes.

This is one local workload baseline, not a soak, a full application run, or a new
live PostgreSQL validation. No application or test sources were changed. The
existing dirty work remains; no commit, push, publication or remote CI run occurred.
Next rollout work remains committing/reviewing and pinning the shared helper for
CI, followed by remote verification. The separate maintenance benchmark Core-owner
conflict remains as recorded in the [repair handoff](test-artifact-cleanup-rescan-fixes-2026-12-29.md).

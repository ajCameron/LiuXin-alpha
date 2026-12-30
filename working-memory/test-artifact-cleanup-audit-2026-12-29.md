# Cross-repository test cleanup audit — 2026-12-29

The user requested an audit of test-artifact cleanup across all LiuXin repositories
in `/mnt/c/dev` after the WSL VM ran out of space. The audit is complete;
implementation is not started.

Read the [canonical report](../dev-docs/architectural_reviews/test-artifact-cleanup-audit-2026-12-29.md)
and its [portable evidence](../dev-docs/architectural_reviews/evidence/test-artifact-cleanup-audit-2026-12-29.json).
All nine repositories are covered. The initial inventory contains 1,972
test/configuration/runner files, with additional security/native/runtime review.

Nine open findings cover Core and ecosystem process leaks, escaped subprocess
scratch, signal/crash recovery, retention of explicit pytest bases, successful
exit despite failed deletion, an unsafe active-cache cleaner, torrent fixture
shutdown, and unbounded local evidence/cache accumulation. This is not a
diagnosis of the original VM outage.

Fresh evidence: 48 Linux lifecycle combinations plus two injected ENOSPC setup
failures; six native Windows held-file/retention combinations; actual runner and
cleanup helper probes. Intentional failures and signals are observations, not
application regression failures. Compression's dedicated case runner passed
both tested cleanup paths. No full application, real PostgreSQL or native Cargo
suite was run, no disk was filled, and no VM was killed.

Reproduction scripts and logs live in ignored, Windows-backed
`working-memory/test-results/test-cleanup-audit-20261229/`. All audit-created
temporary trees were removed and owned processes stopped. An initial
additional-probe harness error is retained; corrected remaining probes completed.

The host remains on `core-concurrency-torture-20261224` at `ab1fbbec`, with its
pre-existing uncommitted Core/metadata work intact. Sibling runtime/source files
were inspected without editing them. No pre-existing artifact was deleted; no
package was installed and no commit/push was made. This task only adds the audit,
evidence and navigation records.

Recommended next implementation order: fix process disposal and the unsafe
cleaner; establish parent-owned scratch with verified cleanup across entry points;
then implement safe abandoned-run recovery and bounded retention. Hard kills and
VM shutdown cannot execute finalizers: require cleanup by a surviving supervisor
or verified recovery on restart instead.

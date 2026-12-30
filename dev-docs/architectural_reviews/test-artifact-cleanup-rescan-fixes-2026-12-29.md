# Second cleanup review: repairs and verification — 2026-12-29

**All six findings from the [second review](test-artifact-cleanup-rescan-2026-12-29.md)
are repaired locally.** Existing dirty work and pre-existing artifacts were
preserved. No Core implementation changes, commits, pushes or publication were made.

## Repairs

| Finding | Final behavior | Evidence |
| --- | --- | --- |
| RS-01: guard launch gap | A bootstrap registers before it can execute a command. Registration and cancellation share a lease; missing expected records keep cleanup pending. Windows starts the real interpreter with its virtualenv preserved, assigns its Job, then releases the command. | Forced guard exits before spawn, after spawn and after release; missing evidence; Windows Job descendants and held-file checks. |
| RS-02: nested configs | Both Gutenberg packages explicitly load the plugin and declare zero default retention. The integration inventory now contains 121 configurations. | Passing/failing payload tests with actual explicit configs and ordinary discovery from copied package-root configs; full inventory validation. |
| RS-03: benchmark allocations | Disposable provisioned copies and maintenance scratch belong to Run. Explicit retention expires after 24 hours. Maintenance schemas use the shared reservation/release API. Persistent caches and caller reports remain intact. | Provisioning success/retention/abrupt recovery; controlled maintenance-main success/failure; actual SQLite/PostgreSQL failure cleanup and abrupt PostgreSQL recovery. |
| RS-04: unsupervised entry points | Stream/format APIs call run_process. Wheel/SDK verification owns temporary environments and commands. Standalone developer entry points self-supervise; CI explicitly wraps the identified commands. | Both real runner implementations stop their pytest writer on launcher termination; CI command contract and existing host runner/verification checks pass. |
| RS-05: external waits | Database connect, lock and statement waits are bounded. A contained resource worker has a five-second operation deadline plus bounded disposal. Recovery holds per-run leases rather than the global admission lock. | A locked schema remains pending, then cleans after lock release; unreachable service preserves its record; an injected blocking worker is stopped; another run can start during external recovery. |
| RS-06: retained ownership | Closed local runs do not block reuse and can expire while their creator remains alive. Foreign owners stay protected. | Repeated Run and pytest.main calls, live-creator expiry, foreign-owner preservation and actual CLI retention. |

The retention regression also uncovered an early pytest parsing error. The plugin
now reads parsed early options and reapplies its owned base after final parsing.
`--liuxin-retain-scratch` is honored, and arbitrary `--basetemp` is rejected before
fixture allocation. Ownership record reads and replacements retry brief Windows
sharing conflicts. Bootstrap registration permits a bounded startup interval while
honoring an explicit command timeout. Pending live writers still block serial
admission even when resource-only pending runs allow another run to start.
The base-directory regression now executes a real test rather
than relying on collection returning a nonzero status.

## Validation

| Check | Result |
| --- | --- |
| Complete helper suite, Linux / Python 3.14 | 42 passed, 2 Windows-only skips |
| Complete helper suite, native Windows / Python 3.14 | 35 passed, 9 platform/privilege skips |
| New helper regressions, Python 3.12 | 11 passed |
| Host runners, configs, benchmarks, verification and workflow contracts | 114 passed |
| Disposable PostgreSQL cluster | 19 passed; the two new cases passed again after moving into the database suite used by PostgreSQL CI |
| Rust subprocess compatibility | 4 passed |
| Ecosystem runner | 36 passed |
| Compression harness | 4 passed |
| Torrent fixture cleanup | 1 passed |

The [portable evidence record](evidence/test-artifact-cleanup-rescan-fixes-2026-12-29.json)
contains the final logs, package verification, source/artifact hashes, configuration
validation and scratch inventory. Detailed logs, probes, wheel and sdist remain
under the ignored
`working-memory/test-results/test-cleanup-fixes-20261229/` directory.

The database cases now live in
[`test_test_cleanup_postgres_live.py`](../../tests/databases/test_test_cleanup_postgres_live.py),
so the existing PostgreSQL database lane executes them. New host regressions are in
[`test_cleanup_rescan_regressions.py`](../../tests/scripts/test_cleanup_rescan_regressions.py).
The shared helper's [repair documentation](https://github.com/ajCameron/LiuXin-testing/blob/16af19d3514fa6bf4826200d1c326a512edb267a/dev-docs/rescan-resolution.md)
and [integration guide](https://github.com/ajCameron/LiuXin-testing/blob/16af19d3514fa6bf4826200d1c326a512edb267a/dev-docs/integration.md) describe the
updated APIs and entry points.

## Scope and remaining limits

The real maintenance workload currently encounters the host's existing
`CatalogueOwnedError` when it constructs a second Core owner for one catalogue.
This review did not alter Core behavior or claim that workload now succeeds.
Both SQLite and PostgreSQL failure exits preserved their reports and cleaned owned
payloads; an actual abrupt PostgreSQL benchmark exit was recovered with no reserved
schemas left behind. Controlled normal and failing main calls verify the scratch
boundary independently of that workload incompatibility.

macOS, full application/native-engine/long-soak suites, actual VM power cuts and
real disk exhaustion were not run. Immutable helper/workflow CI pins still need
the previously documented commit/release process; remote CI was not executed.
Legacy scratch candidates and historical mixed dist/target trees remain untouched.
Completed probe registry records were archived before removing their empty scratch
registries. An earlier parallel PostgreSQL validation timed out; its disposable
cluster was already destroyed. The remaining 2,888 bytes of task-owned scratch and
unresolved records were archived and explicitly removed after checking that its
workers were dead and its private cluster was gone. Final acceptance ran serially.
The retained development interpreters and this evidence directory are
intentional tools/reports, not disposable test payloads.

# Test-artifact cleanup second review — 2026-12-29

Historical review snapshot: the six findings below are now addressed in the
[repair and verification report](test-artifact-cleanup-rescan-fixes-2026-12-29.md).

**Result: six open findings. The implementation improves ordinary cleanup, but
does not yet cover all the promised exit paths and repository entry points.**
Four findings are high priority (P1); two are medium priority (P2).

This review follows the [implementation report](test-artifact-cleanup-implementation-2026-12-29.md).
All 196 source hashes in that implementation's evidence still matched at the
start of this review. These findings are gaps in that implementation or its
coverage, rather than regressions attributed to subsequent source edits.

## Scope and evidence

The scan covered all ten current `LiuXin-*` Git repositories, including the new
testing helper. A mechanical pass parsed 1,814 nonignored Python files under test,
runner, benchmark and security directories, recording 648 allocation/process calls.
It found **121 pytest configurations: 119 integrated and two missed**. Source
inspection then followed the helper's ownership, guard, pytest, resource and CLI
paths and the relevant repository entry points. This is not exhaustive execution
of every application suite or allocation path.

The unchanged shared lifecycle suite passed again: **31 passed, two Windows-only
skips**. Its two enclosing run records were complete with zero scratch bytes.
Additional bounded probes reproduced the findings below. A missing-executable
probe also confirmed that ordinary guard startup failure raises `CleanupError`
and removes scratch correctly; RS-01 concerns abrupt guard death during launch.

The [portable evidence record](evidence/test-artifact-cleanup-rescan-2026-12-29.json)
contains observations, source hashes and log hashes. Runnable probes, inventories
and detailed output are under the ignored directory
`working-memory/test-results/test-cleanup-rescan-20261229/`.

## RS-01 — P1: guard death during launch leaves an untracked live writer

[`_guard.py`](https://github.com/ajCameron/LiuXin-testing/blob/16af19d3514fa6bf4826200d1c326a512edb267a/src/liuxin_testing/_guard.py), lines 61–63,
starts the command before writing its first worker record. On POSIX the command
can run immediately. If the guard dies in that interval,
[`run_process`](https://github.com/ajCameron/LiuXin-testing/blob/16af19d3514fa6bf4826200d1c326a512edb267a/src/liuxin_testing/process.py), lines
271–275 and 302–315, accepts a missing record, returns the guard's exit status,
and lets `Run.close()` mark the run complete and delete scratch without locating
the worker.

**Reproduction:** a disposable copy of the unchanged helper was instrumented to
SIGKILL its guard after the tiny worker signalled readiness but before the first
record write. The wrapper returned `-9`, its record said `complete`, scratch was
gone, and the worker was **still alive**. The harness then killed that worker and
verified it stopped. This is deterministic fault injection into the launch window,
not evidence that the race happened spontaneously during ordinary runs. The
command failure is visible; the incorrect cleanup-complete state is the defect.

**Repair:** establish recoverable ownership before allowing a worker to execute,
including a launch handshake or equivalent containment on POSIX. Treat absent or
incomplete guard evidence as incomplete cleanup, not proof that no worker exists.
Test forced guard death before spawn, between spawn and registration, and after
registration; require both writer disposal and correct durable state.

## RS-02 — P1: two nested Gutenberg suites bypass the plugin

Both the [provider package configuration](https://github.com/ajCameron/LiuXin-alpha-providers/blob/829b11e6ae8e4d60d6df7a36110d1a20916e9fcb/gutenberg/pyproject.toml)
and [host's embedded Gutenberg configuration](../../external_plugins/gutenberg/pyproject.toml)
declare their own `[tool.pytest.ini_options]` (line 30), without the shared plugin
or retention settings. Running from these package roots selects their config,
rather than inheriting the repository-root policy.

**Reproduction:** a tiny passing test was executed with each actual configuration,
autoload disabled, and a private harness temporary root. Both returned zero with
no managed run ID; both left their `tmp_path` payload and a stdlib `mkdtemp`
payload behind. The harness removed its own outputs afterward.

**Repair:** integrate both nested configurations and include them in the config
inventory and dependency/bootstrap instructions. Verify normal nested-root test
discovery as well as explicit `-c` selection, with successful and failing tests.

## RS-03 — P1: benchmark scratch and PostgreSQL schemas escape ownership

[`_benchmark_common.py`](../../scripts/_benchmark_common.py), lines 182–196,
allocates disposable provisioned databases under the persistent cache's sibling
`provisioned/` directory. Explicit `dir=` bypasses the managed temporary environment;
its finalizer also ignores deletion errors. This is disposable provisioning, not
the intentionally persistent database cache or caller-selected reports.

[`benchmark_maintenance.py`](../../scripts/benchmark_maintenance.py), line 295,
similarly hardcodes `dir="/tmp"`. Its PostgreSQL branch at lines 145 and 247–250
uses an unregistered `maintenance_bench_*` schema and relies solely on `finally`
to drop it. A supervised wrapper cannot recover allocations it never owns.

**Reproduction:** the actual `resolved_benchmark_database` allocation context was
executed with a one-byte synthetic database manager under `run_process`. An
`os._exit(9)` left the provisioned payload outside managed scratch, while the
managed run reached `complete`. The maintenance script's hardcoded temp directory
and PostgreSQL schema gap were confirmed by source inspection, not by running its
full benchmark or creating an unregistered database schema.

**Repair:** place transient provisioning and maintenance scratch under an owned
run, verify deletion failures, and reserve benchmark PostgreSQL schemas with the
shared resource API. Preserve real cache/report destinations and explicit bounded
debug retention. Test abrupt exits through the real benchmark entry points.

## RS-04 — P1: several active CI entry points still lack supervision

The [host workflow](../../.github/workflows/tests-on-push.yml) installs the helper
but still invokes `run_test_stream.py` directly at line 174 and both file-format
lanes directly at lines 211 and 243. Their implementations call raw
`subprocess.call` in [run_test_stream.py](../../scripts/run_test_stream.py), line
295, and [run_file_formats_lane.py](../../scripts/run_file_formats_lane.py), line
126. Killing just the launcher does not dispose of its child. The installed-wheel
and SDK verification commands at workflow lines 35 and 37 are also unwrapped;
their temporary interpreters and subprocesses rely on ordinary finalizers.

**Reproduction:** the real confidence runner's `main` was exercised with only test
selection/command construction replaced by a tiny inert child. SIGTERM to the
runner returned `-15` while the child remained alive. The harness then stopped
the entire probe group. No application tests or network transfer ran in this probe.

**Repair:** supervise every relevant CI/test entry point and make local runner
APIs own their subprocesses. Inventory wrapper coverage rather than treating
helper installation as equivalent to supervision. Keep a parent-cancellation
regression for each distinct launcher implementation.

## RS-05 — P2: PostgreSQL cleanup can block without a deadline

[`resources.py`](https://github.com/ajCameron/LiuXin-testing/blob/16af19d3514fa6bf4826200d1c326a512edb267a/src/liuxin_testing/resources.py), lines
14–24 and 68–69, sets neither a connection deadline nor cleanup lock/statement
timeouts. Recovery invokes this work while holding the shared registry lock in
[`ownership.py`](https://github.com/ajCameron/LiuXin-testing/blob/16af19d3514fa6bf4826200d1c326a512edb267a/src/liuxin_testing/ownership.py).
A blocked database therefore delays scratch removal and can block admission or
recovery for other repositories sharing that registry.

**Reproduction:** on a new private PostgreSQL 16 cluster, another connection held
a read lock on a table in a properly reserved test schema. Cleanup remained
blocked on `DROP SCHEMA` for the probe's 4.07-second observation period. Both
`lock_timeout` and `statement_timeout` were `0` (disabled). The harness killed
the blocked cleaner, released the lock, and verified cleanup then completed.
The short observation demonstrates lock blocking; the absence of a deadline is
established by the settings and source. No existing database was contacted.

**Repair:** bound connection and SQL cleanup waits, leave unavailable/locked
resources durably pending, and avoid unbounded external work under the global
registry lock. Test locked, unreachable and slow services alongside another
repository trying to start.

## RS-06 — P2: closed retained runs are mistaken for active runs

[`ownership.py`](https://github.com/ajCameron/LiuXin-testing/blob/16af19d3514fa6bf4826200d1c326a512edb267a/src/liuxin_testing/ownership.py), lines
298–301, skips every live creator before considering retention expiry. Its serial
admission check at lines 416–421 treats every non-complete record with a live
creator as an active run, even after the run's lease has been released.

**Reproduction:** after `with Run(retain=True)` finished, a second ordinary run
in the same process was rejected as concurrent. Moving the closed run's retention
deadline into the past still produced no recovery and left its payload present.
The creator remained alive throughout, as in an IDE, notebook or reusable runner.
Existing expiry tests adjust the owner's identity to look dead and miss this case.

**Repair:** distinguish closed retained/pending state from live active ownership,
using the state and owner/guard leases together. Apply expiry to safely closed
retained runs without requiring their creator process to exit. Test repeated
`pytest.main`/`Run` use in a long-lived process.

## Storage, disposition and next work

The inspected default Linux registry was absent. The prior Windows acceptance
registry contained four completed records and zero scratch bytes. The storage
snapshot showed approximately 941 GiB free on the Linux filesystem and 46.8 GiB
free on `/mnt/c`. This targeted snapshot does not cover every user-selected
registry or establish the cause of the earlier VM outage.

All new probes used small disposable data. Their processes, PostgreSQL server and
payloads were stopped/removed; reports remain as intentional evidence. Pre-existing
legacy candidates and other user artifacts were untouched. Only review documents,
indexes and evidence were added/updated; implementation sources were not changed.
No commits, pushes or publication occurred.

Resolve RS-01–RS-04 first, then RS-05–RS-06, adding the reproductions to the permanent
regression suite. Recheck both native Windows and Linux after those changes.
The previously documented immutable CI pin rollout, macOS validation and full
native/application/long-soak coverage remain outstanding. Passing the existing
31 Linux cases does not close these newly demonstrated gaps.

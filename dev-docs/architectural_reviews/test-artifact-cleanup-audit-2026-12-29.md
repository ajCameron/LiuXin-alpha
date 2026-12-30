# Test artifact cleanup audit — 2026-12-29

**Result: the nine LiuXin repositories do not currently satisfy cleanup on all
test exits.** Ordinary teardown has useful protections, especially in alpha and
the compression case runner, but process interruption, subprocess scratch,
explicit pytest base directories and failed deletion leave gaps. Several are
reproduced below. This audit does not establish the cause of the preceding WSL
outage.

Scope: all nine `/mnt/c/dev/LiuXin-*` Git repositories, their current working
trees, test configuration, shared fixtures, principal runners, subprocess
helpers, benchmark helpers and sampled retained validation scripts. Existing
uncommitted work was preserved. No product/test-runner changes, installations,
commits or removal of pre-existing artifacts were performed.

## Evidence and limits

An initial mechanical inventory covered **1,972** test/configuration/runner files.
Compression's `security/` runner, Rust inline tests, supporting runtime allocation
paths and selected ignored validation scripts were inspected separately. This
is an audit of ownership and exit paths, not an exhaustive execution of every
test or every file-writing application function.

Fresh, small offline probes exercised:

- **48 Linux pytest lifecycle scenarios:** default/failed/none retention, generated
  versus explicit base directories, success, assertion failure, setup failure,
  teardown failure, KeyboardInterrupt, SIGTERM, SIGKILL and `os._exit()`.
- Two additional injected `ENOSPC` setup failures; no disk was filled.
- Actual Core torture and ecosystem runner functions, Rust's worker helper,
  compression's case runner, the cache cleaner and pytest's crash-lock check.
- **Six native Windows scenarios:** three retention policies, with and without
  another process holding the test file open.
- The actual torrent seed fixture body with an inert uncooperative worker and
  a shortened wait; no torrent engine or network transfer was started.

Linux used Python 3.14.11 with pytest 9.0.2 imported from the existing 3.12
environment's pure-Python packages, with plugin autoload disabled. Native Windows
used the existing Python 3.14.7 test environment. Application suites, real
PostgreSQL, native Cargo tests and macOS were not run. VM power loss, actual
filesystem exhaustion and native Windows Ctrl-C/forced parent termination were
not induced. No claim of complete cleanup certification follows from these probes.

Portable observations, checkout revisions and 39 key source hashes are in
[the evidence record](evidence/test-artifact-cleanup-audit-2026-12-29.json).
Reproduction scripts, per-scenario logs, source inventory and initial worktree
status are retained on the Windows-backed checkout under
`working-memory/test-results/test-cleanup-audit-20261229/`. All audit-owned
scratch trees were removed and probe processes stopped. One additional-probe
harness initially omitted a subprocess constant; its failure log is retained,
and the corrected remaining probes completed separately.

## Repository coverage

| Repository | Existing protection | Audit disposition |
| --- | --- | --- |
| LiuXin-alpha | `pytest_scratch` contains function-scoped tempfiles and child temp environment; `failed`, two retained sessions; cache-long and database-ratchet wrap scratch and use `none` | Best ordinary pytest containment here; still fails abrupt exits, explicit-base session cleanup, held-open Windows files and torture-runner interruption |
| LiuXin-alpha-calibre-plugin-ports | Many `tmp_path` tests; context-managed workspaces in port examples/integration; external commands often have timeouts | No common retention/temporary-environment policy found across port suites; default pytest retention and killed subprocess workspaces remain concerns |
| LiuXin-alpha-ecosystem-tests | Whole-run `TemporaryDirectory`; isolated application state; SIGTERM converted to interruption; process-group timeout handling | Reproduced escaped pytest scratch after successful work-root deletion and a surviving descendant on timeout |
| LiuXin-alpha-plugins | Artifact runner wraps virtualenv and extracted sdist in `TemporaryDirectory` | Its nested pytest/tempfile allocations are not explicitly placed inside that root; direct pytest uses default retention |
| LiuXin-alpha-plugins-compression | Security runner owns per-case scratch, kills descendants, bounds generated output; Windows Job support | Actual per-case success and timeout probes cleaned scratch and descendants. Ordinary pytest uses default retention; runner death still needs scratch recovery |
| LiuXin-alpha-providers | Gutenberg fixture outputs go under `tmp_path`; catalogue staging and connections have explicit cleanup | Root pytest configuration leaves default retention; no shared crash-recovery owner found |
| LiuXin-alpha-rust | Optional host scratch closes at unconfigure; bounded process-tree helper; contract runner wraps scratch; native test `TempDir` RAII | Direct pytest uses default retention; killed workers can leave private system-temp directories. Some retained validation scripts clean only successful runs |
| LiuXin-alpha-torrent | Many `tmp_path` fixtures; some workers have defensive finalizers; qBittorrent fixture escalates terminate to kill | Seed and daemon-test shutdown paths lack complete failure escalation; default retention applies |
| LiuXin-metadata | Current standalone tests operate on synthetic in-memory bytes; unittest entry point | Lowest immediate disk exposure: no test tempfile allocations found. Pytest configuration has no explicit retention policy; no concrete disk leak in its current bytes-only tests was established |

## Findings

### TA-01 — High: Core torture interruption leaves pytest running

In [`run_core_torture_tests.py`](../../scripts/run_core_torture_tests.py), lines
28–63, each child starts a new POSIX session. Only `TimeoutExpired` triggers
termination. There is no `finally` protecting the child against interruption or
other parent errors. Sending SIGINT or SIGTERM to the runner after test setup
left its pytest child alive in both real-function probes. A process can keep
writing or holding deleted files after the apparent run has stopped. The Windows
timeout branch also kills only the immediate process; descendant handling there
was reviewed statically, not exercised by this probe.

**Required repair:** explicit owned process-tree shutdown on every graceful exit,
including parent errors and cancellation, with bounded graceful/forced stages.
Parent death needs external containment or subsequent recovery; a `finally` alone
cannot handle SIGKILL.

### TA-02 — High: ecosystem timeout checks only the immediate child

[`ecosystem/runner.py`](https://github.com/ajCameron/LiuXin-alpha-ecosystem-tests/blob/48fc22dee0cfe7b9ed477a0498c3890c3fdfae8d/scripts/ecosystem/runner.py),
lines 252–275, sends SIGTERM to the group but sends SIGKILL only if waiting for
the immediate child times out. In the probe that child exited promptly while
its descendant ignored SIGTERM. `command()` raised its timeout with the
descendant still alive. The descendant stayed in the original process group;
this does not require deliberate detachment.

**Required repair:** finish disposing of the owned group even when its leader
has exited. Keep log handles and scratch until owned writers have stopped.

### TA-03 — High: nested temporary allocations escape parent cleanup

The ecosystem runner's `clean_environment()` relocates HOME/XDG/application
state but does not relocate `TMPDIR`, `TMP`, `TEMP` or pytest's temporary root.
[`pytest_guard.py`](https://github.com/ajCameron/LiuXin-alpha-ecosystem-tests/blob/48fc22dee0cfe7b9ed477a0498c3890c3fdfae8d/scripts/ecosystem/pytest_guard.py)
also supplies no owned `--basetemp`. An actual environment/command probe ran a
passing synthetic pytest case, removed the ecosystem work directory, and found
the test payload still present outside it.

The SDK's [`test_artifacts.py`](https://github.com/ajCameron/LiuXin-alpha-plugins/blob/442fdf6916befceda8258bc3e64ed8f0689a1fd6/scripts/test_artifacts.py),
lines 21–100, has the same missing containment around nested pytest; this sibling
path was inspected, not run through its installation/network steps.

Rust's [`provider_subprocess.py`](https://github.com/ajCameron/LiuXin-alpha-rust/blob/ffff3e46d0336a5f216f6861bc701ad56ca86bf8/scripts/provider_subprocess.py)
does stop a timed-out worker tree, but a worker-owned `TemporaryDirectory` in
system temp cannot run its finalizer after that kill. The helper probe retained
its 4 KiB payload. This matches the allocation pattern in
`provider_macro_interrupt_worker.py` (`LiuXin-alpha-rust/tests/provider_macro_interrupt_worker.py`, local audit workspace),
line 17, whose caller does not provide a parent-owned temporary root. Other
reference workers use similar private directories. The current ignored
`dist/provider-continuation-final-20261229/validate.py` does redirect worker temp
variables, but removes those directories only after success, not on error or
timeout.

**Required repair:** allocate scratch in the supervising process before spawning;
place all pytest, stdlib, application and tool scratch beneath it; stop children
before removing it. Retain a small report separately. Per-worker subdirectories
must be discoverable by the supervisor after worker death.

### TA-04 — High: graceful signal handling and crash recovery are incomplete

Every retention policy in the lifecycle probe left case, session and managed
temporary payloads after SIGTERM, SIGKILL or `os._exit()`. This includes alpha's
`none` override: its teardown hook cannot execute in a dead process. The
ecosystem entry point has a SIGTERM handler; most other reviewed entry points
rely on ordinary Python teardown without one.

No common run registry/reaper covering these custom temporary prefixes was
found. Pytest's numbered-session cleanup is only a partial fallback: the
installed implementation considers a lock stale after **259,200 seconds
(three days)**, using age rather than checking whether its recorded owner is
alive. The actual helper refused cleanup of a recent lock containing a nonexistent
PID. Explicit base directories and custom `liuxin-*` temp roots are outside that
numbered-session policy.

Live PostgreSQL fixtures such as
[`test_core_ownership_postgres_live.py`](../../tests/core/test_core_ownership_postgres_live.py),
lines 22–33, drop schemas in teardown. Killing that process can leave server-side
test data too; filesystem cleanup cannot recover it. No database was contacted
for this audit.

**Required repair:** handle supported termination signals while alive and recover
abandoned owned runs at the next safe startup. Include separate ownership records
for external resources. A hard-killed process or stopped VM cannot clean itself;
the achievable contract is verified recovery after execution resumes.

### TA-05 — Medium: successful runs can retain bulk scratch indefinitely

Only alpha configures `failed`/two-session retention. The other discovered pytest
configurations leave pytest's default `all`/three-session behavior. The default
probe retained its per-test payload even on success. This is documented pytest
behavior, but it does not meet automatic post-run disposal of bulk scratch.

Explicit `--basetemp` needs particular attention: it bypasses numbered-session
pruning, and pytest does not remove the entire explicit base at session end.
Both `failed` and `none` probes retained session fixture payloads in an explicit
base. The real Core torture `run_cell()` returned a passing result while its
session cache survived in the artifact directory. With `none` plus an explicit
base, the KeyboardInterrupt probe also retained the per-case directory because
the ordinary teardown hook did not run.

Existing disk evidence corroborates retention: Rust's
`target/core-owner-windows-accepted-20261224/metadata-template0` still occupies
about **4.3 MiB**, and `dist/stage3-consolidated-tests` is a retained pytest tree
of about **19 MiB**. These were inspected without deleting them.

**Required repair:** give every explicit base an outer lifetime owner; set a
consistent default that removes bulk scratch even on failed tests. Diagnostic
retention should be explicit, bounded and separate from compact logs/results.

### TA-06 — Medium: cleanup failure can still produce a green result

In [`pytest_scratch.py`](../../tests/support/pytest_scratch.py), lines 49–58,
failed aggressive deletion emits a warning. Pytest's own `failed` cleanup is
best effort. Native Windows probes held a test file open in a child: `failed`
and `none` both returned **exit 0** while retaining the file; `none` logged a
`WinError 32` warning. Without the held handle, both removed it. The audit then
stopped its child and successfully removed its own tree.

Alpha's [`clean_cached_test_assets.py`](../../scripts/clean_cached_test_assets.py),
lines 36–40, also suppresses deletion errors yet prints `removed` unconditionally.

**Required repair:** stop/close owners first, attempt bounded cleanup, verify the
postcondition and report a cleanup failure as an unsuccessful cleanup gate.
Preserve the exact failed path in a recovery record; do not report deletion based
only on attempting `rmtree`.

### TA-07 — High: the existing cleaner can delete active test resources

[`clean_cached_test_assets.py`](../../scripts/clean_cached_test_assets.py), lines
93–119, scans all `pytest-of-*` trees and removes matching resource caches without
checking run ownership or a live lock. `--aggressive` removes the entire matching
pytest tree, potentially including other projects' active tests. In an isolated
probe, the actual default cleaner deleted `liuxin_test_resources` beside a
`.lock` containing the live audit process PID.

**Required repair:** replace global prefix deletion with checked run ownership,
live-process/lease verification and path confinement. Offer an inventory before
deletion, avoid links and unrelated roots, and accurately report failures. This
script should not be the automatic recovery mechanism in its current form.

### TA-08 — Medium: torrent fixture shutdown can leave its worker alive

[`tests/test_engines.py`](https://github.com/ajCameron/LiuXin-alpha-torrent/blob/1b2b0556cb592f41843f32801409d457c5a599d8/tests/test_engines.py),
lines 31–62, writes a newline and waits 15 seconds for the seed. A failed write or
wait has no kill/reap fallback and skips the subsequent pipe closes. The actual
fixture body with an inert worker reproduced a timeout, a live child and open
pipes. The probe shortened the wait to 0.2 seconds; it did not test a native swarm.
The daemon test's lines 460–463 have a similar shutdown-RPC/wait-only finalizer.
The qBittorrent fixture already has a terminate/kill fallback and is a useful
comparison, although it is not a complete process-tree supervisor.

**Required repair:** reusable bounded worker cleanup in a `finally`, robust when
the polite stop itself fails; fixture failure must not bypass process disposal.

### TA-09 — Medium: retained evidence and caches have no shared local budget

The sampled retained trees occupy approximately **6.0 GiB** in Rust `dist`,
**1.4 GiB** in Rust `target`, **1.7 GiB** in alpha's test-results tree,
**1.9 GiB** in alpha `dist`, and **573 MiB** in alpha `.tmp`. These totals mix
valuable wheels, source snapshots, coverage reports, build caches, virtualenvs
and disposable tests; they are not a list of files safe to delete. For example,
two retained HTML coverage reports each occupy about 260 MiB.

CI upload retention does not prune local copies. Alpha's resource sampler records
disk pressure but explicitly does not stop pytest. Compression has a per-case
64 MiB generated-output bound; there is no equivalent common run-wide scratch
or evidence budget across these repositories.

**Required repair:** classify artifacts by owner and purpose, budget scratch and
retained evidence separately, and account for the Windows backing volume as well
as Linux free space. Avoid automatically deleting release artifacts, source
snapshots, fixtures or environments as if they were temporary test output.

## Recommended implementation order and acceptance

1. Fix active-process leaks and the unsafe cleaner first (TA-01, TA-02, TA-07,
   TA-08). Regression cases must clean up their own children even when the
   cleanup implementation under test fails.
2. Establish a shared run-ownership contract and apply it to all nine entry
   points: parent-owned scratch, propagated temp paths, distinct evidence
   directory, bounded process disposal, verified cleanup outcome (TA-03, TA-05,
   TA-06). Reuse a small tooling component or an identical contract; do not add
   a runtime dependency on the application just to run sibling tests.
3. Add safe abandoned-run recovery and termination handling, then bounded
   diagnostic retention and free-space admission (TA-04, TA-09).

Acceptance should cover pass/fail/skip, collection and fixture errors, interrupts,
timeouts, SIGTERM, forced parent/worker death, startup recovery, repeated runs,
concurrent live runs, Windows held-open files, deletion failure and injected
out-of-space writes. Confirm scratch disappears, no owned writer remains, compact
evidence survives, unrelated/live paths are untouched, and incomplete cleanup is
visible. A VM crash is covered by recovery on restart, not a promise that exit
hooks execute during power loss.

The audit is complete; these repairs remain outstanding. Broad application suites
should resume only with their temporary storage and process ownership made
explicit, rather than treating a passing test count as proof of cleanup.

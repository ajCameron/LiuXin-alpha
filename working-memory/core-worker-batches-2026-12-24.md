# Core worker batches and lifecycle — 2026-12-24

Implemented on top of the existing uncommitted ownership/hosting work. Preserve
that work, the data submodule, unrelated Claude outputs, and sibling provider work.
No commit, push or installation was requested or performed.

## Decisions and implementation

- One authoritative catalogue owner remains the architecture. Workers eventually
  submit bounded facts/batches instead of opening their own catalogue graphs.
- This increment establishes the gateway and migrates reviewed metadata-plan
  application only. Other workflows retain fenced owner-issued private graphs.
- Lifecycle controls are independent of catalogue ownership/command locks, while
  authorization and capacity limits remain enforced. HTTP reserves capacity for
  controls and permits only one waiting shutdown RPC.
- Shutdown has coordinated RUNNING/DRAINING/CLOSED/FAILED state. Default wait is
  30 seconds; timeout continues draining and retains ownership. Failed closers
  are not retried or misreported as success. Status is available throughout.
- Expired client leases recover only against the same verified instance/options.
  Terminal failure and explicit client close reject further application calls;
  lifecycle controls remain available. No mutation replay on replacement owners.
- `ingest.metadata.apply.start` submits the pilot durable job. The interactive
  folder workflow now follows it. `workers.batch.submit` checks captured plan
  facts, current claim, cancellation/deadline and stable receipt identity.
- The pilot worker has no catalogue connection. Each book is atomic; committed
  results are published before acknowledgement. Existing synchronous apply stays.
- Remote legacy results are detached before leaving runtime admission, so HTTP
  serialization cannot access resources after teardown. Readiness probes also
  participate in draining and never multiply while one is blocked.

Architecture rationale, public contracts, bounds and deferred framework choices:
[worker batches and lifecycle](../dev-docs/core/worker-batches-and-lifecycle.md).
Version is bumped from 0.15.0 to 0.16.0 in project and runtime metadata.
CLI constants now import the authoritative `_version` values rather than keeping
a second numeric tuple. The package smoke check caught that historical duplicate;
a new version-consistency regression checks project, numeric, string and CLI values.

## Validation evidence

Python: `/tmp/liuxin-rust-20261223/venv/bin/python`, with
`PYTHONPATH=src:/mnt/c/dev/LiuXin-alpha-plugins/src`,
`PYTHONDONTWRITEBYTECODE=1`, `PYTEST_DISABLE_PLUGIN_AUTOLOAD=1`.
HTTP/detached-process tests require permission to bind loopback sockets.

- Initial runtime and service lifecycle regression: **17 passed**;
  `/tmp/core-lifecycle-tests.log`.
- Ownership, response encoding, lifecycle, lease and HTTP reserve acceptance:
  **85 passed**, `/tmp/core-lifecycle-acceptance.log`.
- Final lifecycle edge-case tests, including failed thread startup and remote
  result detachment: **14 passed**, `/tmp/core-coordination-final.log`.
- Final transport regression: **75 passed** (transport sub-agent run).
- Worker gateway: **13 passed** plus its added separate-process HTTP test passed;
  factory-started durable execution applies two real books without manual gateway
  installation. Existing metadata application: **17 passed**; folder activity:
  **8 passed**. These are overlapping focused runs, not unique-test totals.
- SQLite/APSW × local/HTTP contention, 12 clients × 3 rounds, seed 17:
  **all four cells passed, five tests each**. Artifacts and hashes:
  `/tmp/core-batches-torture-20261224/`.
  This matrix began before the last shutdown-capacity/result-detachment hardening;
  the final targeted lifecycle and transport runs cover those subsequent fixes.
- Live PostgreSQL ownership: **3 passed**,
  `/tmp/core-lifecycle-postgres-final.log`. Existing disposable cluster used its
  `liuxin_test` role on port 55438 and was stopped afterward.
- Native Windows initial lifecycle/lease/reserve run: **107 passed**,
  `/tmp/core-lifecycle-windows.log`. Final expanded run including worker gateway,
  separate-process client and all review fixes: **139 passed**;
  `/tmp/core-batches-windows-final.log`.
- Ruff checks and formatting pass for the new/changed implementation and focused
  tests; `git diff --check` is also checked. Existing iso639 deprecation warning
  remains unrelated.
- Version-consistency regression: **1 passed**, `/tmp/core-version-test.log`.

Counts overlap and must not be summed as distinct tests. The first socket run
failed under sandbox restrictions; rerunning with loopback permission passed.
Initial PostgreSQL URLs used nonexistent roles, corrected using previous retained
evidence. A transient port conflict was checked: no remaining disposable server,
PID file or listener; the final run passed. Production PostgreSQL was untouched.

## Package

Build command:
`python scripts/build_deb.py --python-prefix /opt/liuxin/runtime`.
Final build log: `/tmp/liuxin-0.16.0-build-final.log`.
Built output: `dist/deb/liuxin-alpha_0.16.0_amd64.deb`.
SHA-256: `1a6bf8ee3f5b17aed9173b72013cc9d331512365c65d41109ed19f4590e7d3f5`.
The earlier staging-only build was stopped to include final review fixes; no
package was installed. The final build completed successfully. Extraction checks
compare the lifecycle, hosting, gateway, transport and version files byte-for-byte
with source; the extracted CLI reports `LiuXin 0.16.0`.

## Remaining scope

No general external worker pool or migration of remaining storage/ingest workers.
The gateway has not been exercised against PostgreSQL or forced process-crash
recovery; existing receipt recovery is reused, not a new exactly-once claim.
No lock-free read snapshots or certification of shared SQLite across WSL/Windows
and network filesystems. Failed cleanup requires operator investigation, not an
automatic force-release. Full-repository tests were not run.

# Core concurrency resolution — 2026-12-24

## Scope and checkout

Implemented the approved ownership/hosting, worker coordination and HTTP response-capacity work in the sibling Python host, on `core-concurrency-torture-20261224` at base `ab1fbbecf9e8aa052c08c227e47a7dce0cc7d978`. Changes are local and uncommitted. The ready, parked UI PR #258 remains separate. Preserve the pre-existing torture suite/docs and unrelated `Claude outputs/`, data-submodule and Rust provider work.

Design and operator behavior are documented in [ownership-and-hosting.md](../dev-docs/core/ownership-and-hosting.md). The older boundary proposal now links to the implementation update.

## Delivered

- SQLite/APSW lifetime file exclusion, alias handling, crash release and file replacement fencing.
- PostgreSQL database/schema advisory admission, shared lifetime fences on issued connections, no implicit reconnect after ownership loss.
- Same-account local discovery and automatic detached ownership for persistent surface sessions, private readiness/token records, option compatibility, lease heartbeat/expiry, five-minute idle shutdown, active-job/worker draining and HTTP acknowledgement draining.
- Owner-issued worker graphs, cancellation/claim checks before completion, bounded database units serialized through Core, metadata and Store configuration publication before the next client.
- Streamed JSON encoding into bounded temporary storage with small memory reservations; real capacity exhaustion retains structured 503 responses. Encoding/disconnect failures release reservations.
- Explicit foreground `core serve`, one-shot embedded initialisation, guarded legacy offline ingest/audit/replacement helpers. No legacy catalogue conversion.
- Companion Rust Python adapter changes: Core completion callback in `Connection._hook` and optional Core transaction boundary in `_provider_transactions.py`. No native binary change for this task.

## Deliberate limits

Workers retain private owner-issued connections; this adapts the earlier proposal to existing driver transaction contracts. It does not implement the full returned-facts worker API or nonblocking committed read snapshots. Queries can wait behind a database unit. Raw database users outside the Core protocol remain uncoordinated.

Local discovery is one-machine/one-account only; use an explicit endpoint for another machine/account. Legacy offline CLI helpers refuse a live owner instead of forwarding their callback-rich operations over RPC. `init` releases its owner on exit, preserving the init/ingest workflow. No parallel-write throughput or individual-user authorization claim is made.

Native Windows and Linux are tested separately. Simultaneous Windows/WSL access to the same SQLite file, network-file-system locking, power-loss recovery, long-duration resource growth/fairness and the entire cache/backend/stress matrix are not certified by this run.

## Validation record

Do not add counts from overlapping reruns as distinct coverage. Earlier failure artifacts remain intact.

- HTTP response encoding and existing resource bounds: **21 passed**, `/tmp/core-response-final-20261224.xml`.
- Original twelve-client HTTP shared-owner regression: **5 passed**, `/tmp/core-concurrency-response-fix-20261224`.
- Lifecycle/workflow/audit focus: **49 passed** (earlier implementation checkpoint).
- Durable workflow restores on SQLite/APSW/live PostgreSQL plus surface contracts: **28 passed** (earlier checkpoint).
- Integrated acceptance: **98 passed, 2 failed**, `/tmp/core-owner-acceptance-20261224.xml`. Found shutdown acknowledgement race and wrong mock response injection; both corrected and covered by later focused reruns.
- Broad surface/native metadata run: **72 passed, 1 failed**, including all native metadata cache-mode workflows. Its failure was init leaving a detached owner before legacy ingest; fixed by foreground one-shot initialisation.
- Real init/concise ingest/re-init: **1 passed**, `/tmp/core-init-accepted-20261224.xml`, using Windows-backed `target/core-init-accepted-20261224` so the existing WSL resource monitor identifies the volume.
- Rust provider smoke: PASS for Core construction, owner-issued worker insertion, owner cache visibility, completion-fence rollback and second-owner refusal. Used current Python adapters in `/tmp/liuxin-core-owner-native-shadow` with the matching native binary from the installed Python 3.14 wheel; the checkout's older `.so` does not match current provider Python APIs.
- An initial native Windows final run: **24 passed, 1 failed**. Worker graph startup exceeded a twenty-second wait under parallel disk load. The test now allows a bounded sixty seconds without weakening its correctness assertions.
- Sandbox-only reruns could not create local sockets/connect to PostgreSQL, and a WSL resource probe could not identify backing storage. These are retained as unsuccessful environment runs, not used as acceptance evidence; later commands use approved loopback/Windows access.

Final acceptance results:

| Run | Result |
| --- | --- |
| SQLite local / HTTP, 12 clients × 3 rounds, seed 17 | 5 / 5 passed in each cell |
| APSW local / HTTP, same settings | 5 / 5 passed in each cell |
| Combined live PostgreSQL and file ownership | 13 passed |
| Native Windows ownership and response encoding | 25 passed |
| HTTP encoding/resource bounds | 21 passed |
| Real init → ingest → re-init | 1 passed |

The four-cell matrix completed with exit 0 at `/tmp/core-owner-torture-accepted-20261224`. Final JUnit summaries and SHA-256 source/artifact hashes are saved in [concurrency-resolution-2026-12-24.json](../dev-docs/core/evidence/concurrency-resolution-2026-12-24.json). The disposable PostgreSQL cluster was stopped after acceptance. All selected final acceptance runs passed without skips; overlapping platform runs are not distinct-test totals.

## Reproduce

Host Python 3.14 runtime:

```sh
PYTHONPATH=/mnt/c/dev/LiuXin-alpha/src:/mnt/c/dev/LiuXin-alpha-plugins/src \
PYTHONDONTWRITEBYTECODE=1 /tmp/liuxin-rust-20261223/venv/bin/python \
  scripts/run_core_torture_tests.py --scope contention --backend all \
  --cache schema_backed --transport all --topology independent \
  --seeds 17 --clients 12 --rounds 3 --timeout 360 \
  --artifacts /tmp/core-owner-torture-NEW-RUN
```

Allow loopback sockets. Use a fresh artifact directory; the runner refuses overwrites. Live PostgreSQL ownership tests require `LIUXIN_TEST_POSTGRES_URL` and an account allowed to create/drop disposable schemas. The test-only PostgreSQL 16 cluster for this task is `/tmp/liuxin-core-ownership-pg-20261224`, port 55438, UTF8 database `liuxin_core_test`.

Native Windows command uses `target/core-owner-win-venv/Scripts/python.exe` (Python 3.14), host and plugin `src` on `PYTHONPATH`, and `tests/core/test_core_ownership.py tests/core/test_response_encoding.py`. The venv and JUnit artifacts are under the Rust checkout's ignored `target` directory.

Ruff checks on new implementation/test files and `git diff --check` pass. Existing edited files retain baseline lint findings; a baseline comparison identified and removed the one newly introduced B009 finding. Unrelated provider changes are preserved.

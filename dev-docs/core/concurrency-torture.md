# Core concurrency torture suite

This is a correctness acceptance lane for the multi-client Core target. It is
intentionally separate from the existing population/latency/soak lane in
`scripts/run_core_long_tests.py`. A failing cell is evidence, not an expected
failure to hide with `xfail`.

## Run it

Use the host's Python 3.14 environment and installed plugin SDK:

```sh
python scripts/run_core_torture_tests.py --artifacts /tmp/core-torture-smoke
python scripts/run_core_torture_tests.py --profile stress --seeds 0 1 2 \
  --backend all --cache all --timeout 1800 --artifacts /tmp/core-torture-stress
```

The artifact directory must be new. Smoke uses four clients and three rounds;
stress uses twelve clients and twenty-five rounds. `--clients`, `--rounds`, and
`--seeds` override these. Inputs and small scheduling delays are seeded; OS
scheduling is not reproducible from a seed alone.

The default matrix uses SQLite, schema-backed caching, local and HTTP clients,
and both topologies. `--backend`, `--cache`, `--transport`, and `--topology` select
individual cells or `all`. `--scope contention` or `--scope lifecycle` runs only
the chosen group for focused follow-up; the default runs both. The supported
database backends here are SQLite and SQLite/APSW; this is not PostgreSQL acceptance. Missing APSW fails its selected
cell rather than silently reducing coverage.

Each cell has a separate child process and a hard deadline (`--timeout`, default
300 seconds, including fixture setup). Pytest emits thread dumps for a long test;
the parent kills a child that exceeds its deadline. On POSIX it kills the child's
process group. Windows currently kills the immediate child only. A passing cell
must execute tests, exit successfully, and contain no skipped, failed, or errored
tests. Any failed cell makes the runner exit nonzero; later cells still run.

Artifacts include a JSON summary, per-cell stdout/stderr and JUnit XML, source
hashes, and failing-test catalogues retained under each cell's work directory.
The repository's pytest retention policy may remove passing-test catalogues.
Tests use disposable catalogue copies and loopback servers, never a user's
library. Direct pytest invocation skips the storms unless `LIUXIN_CORE_TORTURE=1`;
use the runner to get the hard deadline and retained evidence.

## Invariants

- Many clients observe the same Work revision and submit atomic Work-plus-Tag
  batches. Exactly one wins each round; losers must report a revision conflict,
  with no stray Tags. Every client must then see the winning state.
- Simultaneous deliveries of one command ID produce exactly one record. Reusing
  that ID with different input must fail without a second effect. Durable outcome
  queries and a new runtime must recover the same result.
- Successful creates race batches that fail on their second operation. Failed
  batches and their replays leave no records, and cannot roll back another
  client's successful transaction.
- A read-only HTTP deployment must return structured permission denials when
  clients try to execute or replay a writer's command. A 503 is an availability
  failure of this stronger acceptance target, not an authorization bypass.
- A real write is held inside its transaction while shutdown starts. Shutdown
  must wait for it, new work must be rejected, and a fresh connection/runtime
  must find its committed receipt without duplicating the effect.
- After closure, SQLite integrity and foreign-key checks must pass.

The runner also includes the existing job-wait, durable-storage-audit, service
lifecycle, event-delivery, and resource-bound tests. Those provide deterministic
cancellation, lease/ownership, blocked-wait, observer-overflow, admission limits,
and shutdown interleavings;
the new catalogue storms complement them.

## What the topologies mean

`shared` gives every client its own adapter to one Core and database connection.
`independent` gives clients two Core runtimes, each with its own connection and
cache over the same catalogue file. Both run in one process; this is not an
independent-process crash or distributed-systems test.

The independent topology deliberately requires a stronger application contract
than today's explicit cache snapshots: a read started after a successful command
must observe that commit. Current metadata caches document owner-driven
invalidation for writes through another connection. Failures here expose the
remaining multi-owner architecture gap, not a promise that snapshot caches
already provide automatic invalidation.

The [Core boundary proposal](core-boundary.md) already identifies this ownership
problem (CB-03/CB-05) and proposes one owning Core per catalogue. Either enforce
that ownership and route other clients/workers to it, or specify and implement
cross-owner freshness. Do not make the suite green by inserting test-only cache
refreshes: ordinary clients currently do not perform them either.

HTTP tokens currently identify deployment roles, not individual people. This
suite checks authority separation; it does not establish per-user identity,
record ownership, tenant isolation, or auditing. Green shared-Core cells also do
not establish parallel write throughput: ordinary dispatch uses one command lock.

## Response capacity

The twelve-client run also observed HTTP 503 during concurrent permission denials.
The transport currently reserves 24 MiB for each response against a 64 MiB shared
buffer budget, even for small error replies. At most two such response reservations
fit simultaneously. This is safe bounded rejection, but limits the intended
multi-client experience. The denial test intentionally requires a structured
permission result; it does not silently retry 503s or claim they bypass authority.
Retained failures distinguish this capacity limit from cache visibility.

## Evidence and remaining work

See [the 2026-12-24 handoff](../../working-memory/core-concurrency-torture-2026-12-24.md)
for executed cells and findings. The full stress matrix, PostgreSQL, native
Windows, independent processes, long-duration fairness/resource growth, and
power-loss recovery require separate evidence. Keep the existing large-catalogue
load/soak suite for capacity and latency measurements.

## Ownership resolution

The original independent-owner runs above remain historical failure evidence. The
resolution is [one owning Core per catalogue](ownership-and-hosting.md). The
`independent` topology now checks owner exclusion, then exercises independent
clients/listeners on that owner; it no longer admits two competing cache owners.
Separate-process connect-or-start, crash release and live PostgreSQL fencing have
additional acceptance tests. The five contention invariants remain enforced.

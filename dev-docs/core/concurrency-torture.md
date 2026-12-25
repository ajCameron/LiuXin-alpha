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

## Required check

The `Core Concurrency Torture` job in the
[Tests workflow](../../.github/workflows/tests-on-push.yml) runs on every push and
pull request, and `Tests Passed` requires it. It covers the `shared` topology on
SQLite and SQLite/APSW, over local and HTTP clients, with eight clients, four rounds
and two seeds, plus the lifecycle and job group. Its logs, JUnit files and failing
catalogues are uploaded even when it fails.

Elsewhere these tests skip themselves, so the full suite does not run them twice.

## What the topologies mean

`shared` gives every client its own adapter to one Core and database connection.
`independent` gives clients two Core runtimes, each with its own connection and
cache over the same catalogue file. Both run in one process; this is not an
independent-process crash or distributed-systems test.

**`independent` currently fails, and is not part of the required check.** It asks
that a read started after a successful command sees that commit. Metadata caches
document owner-driven invalidation for writes through another connection, so a
second Core serves stale results. The committed rows themselves are correct.

The [Core boundary](core-boundary.md) decides this (CB-05): one Core owns a catalogue,
and a second cannot start. When that is enforced, this topology changes to check the
refusal and joins the required check. Do not make it pass by adding cache refreshes
to the test, because ordinary clients do not perform them either.

HTTP tokens identify deployment roles, not individual people. This suite checks
authority separation; it does not establish per-user identity, record ownership,
tenant isolation or auditing. Passing shared cells do not establish parallel write
throughput either: ordinary dispatch uses one command lock.

## Response capacity

Under load, concurrent permission denials used to return HTTP 503, even with four
clients: each reply reserved 24 MiB of a shared 64 MiB budget, so a third overlapping
reply was refused however small it was. Replies are now encoded into a bounded
temporary file before their headers are sent, and reserve only the memory they use.
The wire format and the 8 MiB response limit are unchanged.

Real exhaustion still returns a structured 503 `capacity_exhausted` with
`Retry-After`. A result over the wire limits returns `response_limit` with its
`command_id`, because the command may have committed.

## Not covered yet

- Clients waiting on jobs, slow handlers, running durable workers, and more callers
  than Core admits at once.
- PostgreSQL, native Windows, separate processes, long-duration fairness and resource
  growth, and power-loss recovery.

Keep the existing large-catalogue load and soak suite for capacity and latency
measurements.

Return to [Core](README.md).

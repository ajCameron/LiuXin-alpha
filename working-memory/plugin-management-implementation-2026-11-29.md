# Plugin management implementation — 2026-11-29

Active task: implement the approved unified plugin-management plan, after publishing
the completed Provider work. Worktree `/tmp/liuxin-provider-api-review-20261128`,
branch `plugin-management`. Provider PR is **#237**:
https://github.com/ajCameron/LiuXin-alpha/pull/237 (base `core-review`). Provider branch
was pushed before creating this branch. User selected Core + CLI first, no GUI.

Private `dev-docs/liuxin_provider_codex_handoff_2026-11-28.zip` must NEVER enter Git
or wheels. Ignore rules were verified. Build inputs are copied from source/package
files only; no private implementation was copied. Preserve unrelated main-checkout
and other-worktree changes. No public package release or automatic merge.

Implemented:

- `plugins.management` passive distribution/contribution/instance inventory, native
  family adapters, observed loading failures, bounded packaged Provider JSON
  descriptors and generated bundled application declarations.
- Deployment Provider policy; contribution disable dominates instance enable.
  Process-owned legacy configuration is retained, with explicit scope mismatch
  refusal and external-edit detection. Disabled ZIPs skip import/initialization.
- Immutable source revisions, shared publication lock/CAS, environment references,
  redacted legacy customization, durable intents/receipts and historical replay.
  Definitive conflicts close pending intents; interrupted I/O remains resumable.
- Neutral Provider registry admission callback and guarded borrowed instances.
  Active streams/workflows finish; new operations recheck policy.
- Generic default-allow job admission hook, persisted queue holds, bounded rechecks,
  no retry/event churn, fenced return-to-queue and preserved operator pause/cancel.
- Admin Core `plugins.*` routes and `desired_state` recovery; command outcome lookup.
  CLI passive list/describe, configuration get/validate, enable/disable/configure,
  local/remote/profile paths, JSON files and explicit command IDs. Existing active
  `plugins inspect` / `capabilities inspect/list` remain.

Durable architecture/operator contract: `dev-docs/plugins/management.md`.

Tools: `/tmp/liuxin-pr-192-venv/bin/python` (3.14), sibling ruff/mypy/basedpyright;
uv `/tmp/liuxin-pr-192-uv/bin/uv`, cache `/tmp/liuxin-pr-192-uv-cache`.
Fresh wheel environment `/tmp/liuxin-management-installed`; wheels
`/tmp/liuxin-management-wheels`; copied build inputs
`/tmp/liuxin-management-build-source`; helper `/tmp/liuxin-build-management.sh`.
The build helper supports repeated rebuilds and reinstalls all eight explicit wheels.
Final installed-package probe includes Core service annotation introspection and
command outcome lookup with plugin entry-point execution and sockets forbidden.

Validation so far (overlapping selections):

- 170 passed: jobs/plugins/Core Providers (`/tmp/liuxin-management-regressions.log`).
- 259 passed, 2 explicit gates: management/jobs/file-runtime/config/layer rules
  (`/tmp/liuxin-management-focused.log`).
- 42 passed: final job claims/recovery/provider jobs
  (`/tmp/liuxin-management-jobs-final.log`).
- Installed-wheel passive discovery/configuration probe passed separately, with
  all 8 Provider descriptors and entry-point execution/network forbidden.
- 2 PostgreSQL tests passed, including hold/re-enable with pinned original source
  revision; scratch server was stopped (`/tmp/liuxin-management-pg-tests.log`,
  `/tmp/liuxin-management-pg-stop.log`).
- 35 cold import budgets passed, layer check passed: 2153 modules, 9 prior edges,
  29 dynamic imports. Scoped mypy: 16 clean files. Scoped pyright: 0 errors.
  Broader explicit jobs.repository mypy inclusion has 4 existing baseline errors;
  do not report them as new or silently fix unrelated typing debt.

Final review: `dev-docs/plugins/management-review-2026-11-29.md`.
Additional completed verification:

- Acceptance selection: 315 passed, 2 gates skipped (both exercised separately).
- Final management selection: 40 passed, 1 PostgreSQL gate skipped.
- Legacy manager tests cover redaction, CAS, replay, unrelated settings preservation
  and a direct edit between intent preparation/application. Refresh before apply
  prevents stale cache from hiding that edit. Direct legacy writers are still not
  cross-process transactional; document this distinction from native Provider CAS.
- Broad run: 969 passed, 5 terminal failures, stopped at failure limit (interrupted
  while waiting for workers to finish). Both distinct failure causes reproduce on
  base a5d3a7ba in `/tmp/liuxin-management-baseline-20261129`: missing durable job
  ledger for terminal ingestion and invalid nullable job_timeout_s for store sync.
  Evidence: `/tmp/liuxin-management-baseline-failures.log`. Do not claim broad green.

Delivery consists of separate inventory/configuration (`6368b138`), durable job
admission (`799871d4`), Core/CLI integration, and ingestion-history test-isolation
commits on `plugin-management`. The latter test explicitly selects its fixture
volume instead of depending on free space on the Windows host; production checks
are unchanged.

Final targeted integration: 215 passed and one environmental test failure, then
9 passed for its corrected fixture and resource-stop regressions. Final docs and
contract checks: 50 passed. Scoped typing was rerun: 16 files clean with mypy,
no basedpyright errors. Final wheel rebuild/probe passed. All eight wheel contents
were checked for exclusion of the private handoff archive. No tests or PostgreSQL
server remain running.

Publish `plugin-management` as a PR against `provider-api-review`, stacked on #237.
Do not merge either PR. Use `git log` and `gh pr list --head plugin-management` to
see the final commit/PR identifiers. The clean detached baseline checkout is
`/tmp/liuxin-management-baseline-20261129`; preserve any other worktrees.

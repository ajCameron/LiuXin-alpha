# Published ecosystem runtime testing — 2026-12-17

Initially implemented in the host working tree after the whole-Database provider
work, then extracted at the user's request into the new sibling repository
`/mnt/c/dev/LiuXin-alpha-ecosystem-tests`. The runner, inventory/locks, probes,
verifier, harness tests and full workflow now belong to that repository. Paths
in the delivered list below refer to the ecosystem repository unless qualified.
User chose Linux first, every known distribution required, controlled local
services with explicit live-service gaps, pinned and newest-release lanes,
manual/scheduled CI, and a pinned candidate gate for upgrades/publication.
Unrelated latest-lane failures remain advisory for upgrades.

## Delivered

- `scripts/run_ecosystem_tests.py` and `scripts/ecosystem/`: isolated interpreter
  environments, index provenance/hashes, dependency resolution/replay, installed
  import guards (including workers), full suite orchestration, local-service
  probes and durable JSON/JUnit/log evidence. Failed suites do not stop later
  suites. Missing prerequisites prevent green.
- `ecosystem/manifest.json`: 124 distributions from seven repositories, 118 suite
  groups, 20 explicit external-service exclusions. Includes all 109 Calibre-port
  distributions and both independent contract examples. Runtime, test and quality
  extras are included; publishing/benchmark extras are excluded.
- Host Python 3.14, worker Python 3.13, standalone SDK Python 3.14. Ecosystem
  packages require published wheels and sdists. Third-party source builds use
  locked build tools, source hashes and repeatable wheel hashes. Cargo source
  tests run separately from installed Rust runtime tests.
- Pinned candidate resolution emits a proposed lock; latest resolution never
  silently chooses older releases to satisfy conflicts. `--reindex` checks the
  same published bytes on the other index without resolving new dependencies.
- Ecosystem `.github/workflows/ecosystem.yml`: manual/reusable workflow, nightly
  lanes, PR/push upgrade checks, PostgreSQL and local tools, 90-day evidence
  retention. Reusable calls separate immutable ecosystem and module references.
- Host `.github/workflows/ecosystem.yml`: thin pinned workflow caller, scoped to
  candidate metadata, installed-suite support and runner-pin changes. Its final
  `Published ecosystem gate` check remains present for unrelated PRs, and rejects
  failed scope decisions or required runs that failed, skipped or were cancelled.
- `scripts/verify_ecosystem_gate.py`: exact candidate fingerprint, complete stage
  coverage, optional project metadata and retained publication artifact checks.
- Host conftest installed mode avoids source injection and Clint substitution.
  Normal source testing retains its existing behavior. Host sdist includes suite
  sources/support through `MANIFEST.in`.

## Validation and current limits

- 42 harness/CI-scope tests passed after extraction, including actual fresh-venv wheel installation,
  installed/source import isolation, source dependency build/replay/hash
  rejection, real pytest skip/XPASS/collection-failure handling, timeouts,
  mismatched upgrade evidence, reindex byte mismatch, cross-repository PR scope
  handling and immutable workflow input checks.
- Four existing scratch/conftest lifecycle regressions passed (eight deselected).
- All 43 host workflow contract checks pass, including the new stable gate
  handling for unrelated changes, failures, skips, cancellation and missing scope.
- Inventory audit matches all seven current checkouts. Targeted Ruff and workflow
  YAML/shell syntax checks passed.
- Initial pinned preflight is intentionally **incomplete: 130 blockers**: 124
  missing ecosystem artifact pairs plus dependency/build locks for three envs.
  No complete published-ecosystem pass is claimed.
- External suite admission work remains: shared provider assets, port loader
  ZIPs, host data/Git-dependent source-test fixtures, and Rust's checkout-only
  optional host fixture. Missing assets or unrun tests fail explicitly.
- GitHub required-check settings and sibling publisher adoption are **not
  activated**. The reusable workflow/verifier are reviewable here; repository
  administration and publishing remain outstanding. No publication was made.
- Extraction branches: `extract-ecosystem-runner-20261217` in the new repository
  and `ecosystem-test-extraction-20261217` in the host. The host PR is based on
  `sdk-pure-api-20261214` to keep its two earlier unmerged plugin commits outside
  the migration diff. The new repository required a minimal README/license
  initial commit on `main` before creating a reviewable feature branch.
- Other sibling repositories, host data-submodule state and stashes were not
  modified. No module-specific suites were moved out of their owning repositories.

Usage and admission details: ecosystem `docs/ecosystem-testing.md`; the host
`dev-docs/plugins/ecosystem-testing.md` is an ownership and integration pointer.
Extraction preflight evidence: `/tmp/liuxin-ecosystem-extraction-readiness-20261217/`.

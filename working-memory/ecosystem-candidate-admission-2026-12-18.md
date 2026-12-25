# Ecosystem candidate admission — 2026-12-18

The user approved including the current working changes in a first TestPyPI
candidate. Existing work was preserved in an isolated committed snapshot.
The implementation is coordinated by LiuXin-alpha-ecosystem-tests.

This repository now has a manual `.github/workflows/candidate.yml` workflow.
It requires a full immutable ecosystem-tools commit, builds wheels from retained
sdists, admits every owned distribution, and preserves artifacts and evidence.
Publishing defaults off, uses only the TestPyPI trusted publisher, checks version
conflicts before upload, and verifies downloaded served bytes afterward.
The SDK retains its existing version-tag/main-ancestry release checks.

Fixture staging is performed by `scripts/prepare_release_source.py` where needed.
The ecosystem manifest describes the exact owned test and fixture archive paths.
See the ecosystem repository's `docs/candidate-admission.md` for commands and
`working-memory/candidate-admission-2026-12-18.md` for cross-repository status.

Torrent must remain private. The full public baseline is intentionally incomplete,
and TestPyPI trusted publishers still need registration. No push or publication
has occurred. All existing working changes are included in the local freeze.

The user explicitly requested restoration of the six legacy CalibreCache suites.
Their default skips are removed. Current-schema reads use Catalog's Expression
projection; supported writes use its canonical policy and native custom fields.
Real Calibre libraries use a separate read-only reader backend. New tests check
Expression identity, metadata/custom values, safe writes, reloads and unchanged
source-library bytes. All 45 focused legacy/relation/cache tests pass. The layer
ratchet passes without changing its baseline. Wider archive checks are pending;
see the ecosystem-tests memory for the retained evidence and current blockers.

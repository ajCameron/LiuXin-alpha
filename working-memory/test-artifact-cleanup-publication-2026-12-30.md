# Test cleanup publication — 2026-12-30

Prepared isolated publication branches from fetched remote state. Original development
branches and unrelated dirty Core, Rust/provider and metadata extraction work remain
untouched. No application version changes, release tags or package publication.

The helper is pinned to `16af19d3514fa6bf4826200d1c326a512edb267a` in consumer workflows. The host reusable ecosystem
workflow and its checkout input both pin `48fc22dee0cfe7b9ed477a0498c3890c3fdfae8d`. Review and merge the helper first,
then ecosystem, then consumers; keep the pinned commits available when merging.
No `LIUXIN_TESTING_REF` repository variable is required.

The ports and ecosystem remotes had only bootstrap content: their PRs necessarily
include existing local baseline commits before the cleanup commit. Compression had
no remote commits: its PR includes the existing package baseline followed by cleanup.
The helper and compression receive empty `main` base commits solely to enable review.
All implementation remains on PR branches until reviewed.

Fresh publication-checkout verification:

| Check | Result |
| --- | --- |
| Helper Python 3.14 lifecycle suite | 42 passed, 2 Windows-only skips |
| Host cleanup, runner and workflow contracts | 68 passed |
| Ecosystem harness | 69 passed |
| Rust subprocess lifetime regression | 4 passed |
| Compression harness | 4 passed |
| Torrent fixture finalization | 1 passed |
| Metadata RTF | 8 passed |
| Helper wheel and sdist | built successfully |
| Workflow YAML, changed TOML and Bash syntax | passed |
| Helper, ecosystem and changed SDK/Rust Python lint | passed |

The prior Linux/Windows/PostgreSQL and confidence-run evidence remains in the dated
2026-12-29 reports. Those results describe the original integration workspace, not a
fresh complete application run at these PR revisions. Current main has additional
Core scopes and workflows; these were preserved while adding supervisor coverage.
The full application, native Rust build, macOS and remote CI are not certified by the
focused publication checks. Existing benchmark-style files outside the formatting
ratchet retain their pre-existing formatting/lint debt.

Standalone metadata shared EPUB contract consumption is excluded: it requires the
separate uncommitted EPUB extraction. The helper's optional adapters remain available.
The separate Core ownership workload issue recorded in the rescan report remains.

PR links and final remote status are recorded in the delivery handoff after creation.

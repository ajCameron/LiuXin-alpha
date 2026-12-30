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

All ten draft PRs are open. Remote helper CI passed on Linux, Windows and macOS,
each on Python 3.11 and 3.14. SDK and metadata CI passed. Consumer CI continues.
The ecosystem package lane stops while provisioning an external tool (HTTP 403).
Torrent CI now installs immutable host/SDK sources and reaches the suite: 214 passed,
74 skipped, 2 driver/SDK abstract-method compatibility failures. These are left
visible for follow-up; cleanup regression coverage passes. Provider formatting
was corrected to avoid applying provider rules to the separately checked-out helper.
Host documentation links were changed from sibling filesystem paths to immutable
GitHub links; unpublished audit-workspace paths remain plain text references.

| Repository | Draft PR |
| --- | --- |

| LiuXin-alpha | [Review](https://github.com/ajCameron/LiuXin-alpha/pull/284) |
| LiuXin-alpha-calibre-plugin-ports | [Review](https://github.com/ajCameron/LiuXin-alpha-calibre-plugin-ports/pull/1) |
| LiuXin-alpha-ecosystem-tests | [Review](https://github.com/ajCameron/LiuXin-alpha-ecosystem-tests/pull/2) |
| LiuXin-alpha-plugins | [Review](https://github.com/ajCameron/LiuXin-alpha-plugins/pull/13) |
| LiuXin-alpha-plugins-compression | [Review](https://github.com/ajCameron/LiuXin-alpha-plugins-compression/pull/1) |
| LiuXin-alpha-providers | [Review](https://github.com/ajCameron/LiuXin-alpha-providers/pull/3) |
| LiuXin-alpha-rust | [Review](https://github.com/ajCameron/LiuXin-alpha-rust/pull/3) |
| LiuXin-alpha-torrent | [Review](https://github.com/ajCameron/LiuXin-alpha-torrent/pull/1) |
| LiuXin-metadata | [Review](https://github.com/ajCameron/LiuXin-metadata/pull/1) |
| LiuXin-testing | [Review](https://github.com/ajCameron/LiuXin-testing/pull/1) |

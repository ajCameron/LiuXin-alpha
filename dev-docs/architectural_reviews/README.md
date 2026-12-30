# Architecture and reviews

Reviewed **2026-10-20**, against the working tree based on `fc5de7af`.
This folder holds decisions, enforcement guides and dated findings. Their
statuses differ; the presence of a proposal here does not make it implemented.

Start with the [package overview](<../02 - Top Level Structure.md>) and
[ownership rules](<../04 - Seperation of Concerns.md>). The ownership guide and
linked subsystem contracts govern new code. Use the target record for rationale,
the gate guides for enforcement, and dated reviews for evidence and remaining
findings. [Next tasks](next_tasks.md) proposes a prioritized implementation
sequence with owners, dependencies and completion checks. The
[cross-project work list](../global_todo.md) routes work to its detailed owner;
historical action lists are not competing roadmaps.

## Decisions and active enforcement

| Document | Status and purpose |
| --- | --- |
| [Target architecture](target-architecture.md) | Accepted ownership decisions, actual implementation and explicit remaining migrations. Lifecycle is implemented; durable maintenance and multi-library runtime selection are not. |
| [Quality gates](maintainability-quality-gates.md) | Current runner order, configured scopes, CI relationship and limits. The broad docstring campaign is complete; current checks remain scoped. |
| [Layer direction](layer-direction-ratchet.md) | Protected acyclic graph plus exact whole-package debt. Passing the baseline does not mean all dependencies are correct or acyclic. |
| [Import footprint](import-footprint-ratchet.md) | Fresh-process module budgets and forbidden dependencies; complements static graphs. |

[Plugin composition](../plugins/plugin-composition.md) is the subsystem contract
for the unified `plugins` package, passive imports and loading policy. Both
`customize` and `plugin_system` are retired; their names in older evidence are
historical, not compatibility APIs.

## Proposals and design guidance

These notes distinguish design inputs from implemented decisions. The Provider
note records the adopted source-access boundary and explicitly identifies future
promotion/recovery work. Subsystem contracts describe the available APIs.

| Document | Status and purpose |
| --- | --- |
| [Stores, objects and claims](../liuxin_architecture_note.md) | Candidate archive architecture covering content identity, locations, immutable packs and distributed availability. |
| [Providers and external assets](../towards_adding_providers.md) | Implemented Provider discovery/file access and Storage retention boundary; explicit future promotion/recovery work. |
| [Typing host-dependent mixins](../typing_mixins.md) | Design guidance and illustrative capability protocols; examples must be aligned with concrete driver contracts. |

## Dated findings

| Document | Latest interpretation |
| --- | --- |
| [Cleanup full-suite integration, 2026-12-30](test-artifact-cleanup-integration-2026-12-30.md) | Teardown and budget isolation, default/explicit retention, adopted-child reaping, PostgreSQL schema scopes, expanded CI cleanup verification and release-baseline limits. |
| [Cross-repository test artifact cleanup, 2026-12-29](test-artifact-cleanup-audit-2026-12-29.md) | Nine LiuXin repositories audited after WSL recovery. Nine open findings cover process leaks, escaped scratch, crash recovery, retention, failed deletion, unsafe cleaning and storage budgets. Includes Linux and native Windows probes; see the implementation follow-up below for repairs and rollout limits. |
| [Test-artifact cleanup implementation, 2026-12-29](test-artifact-cleanup-implementation-2026-12-29.md) | Shared ownership, supervision and recovery across the LiuXin repositories; targeted acceptance and rollout limits. |
| [Test-artifact cleanup second review, 2026-12-29](test-artifact-cleanup-rescan-2026-12-29.md) | Six open findings after implementation: guard launch ownership, nested pytest configs, benchmark allocations, unsupervised runners, database cleanup deadlines and retained-run expiry. Includes bounded reproductions and a passing baseline suite. |
| [Second cleanup review repairs, 2026-12-29](test-artifact-cleanup-rescan-fixes-2026-12-29.md) | All six rescan findings repaired; Linux/Windows, host, PostgreSQL and consumer acceptance. Documents the separate existing Core benchmark conflict and CI rollout limits. |
| [Ingest readiness, 2026-12-05](ingest-readiness-review-2026-12-05.md) | All seven findings (IR01–IR07) resolved on stacked branches, not yet merged: identifier schemes no longer fail whole books, apply and stream load Stores themselves, mixed ingest's cost per file no longer grows with the catalogue, damaged files are flagged, the read-only launcher explains its exit status, schema generation is quiet, and calibre's `metadata.opf` is no longer a format but, in a recognised calibre library, its book's metadata source (IR04). Plain `.zip` files are judged by their members, and single-book ZIP formats are never expanded (IR05). |
| [Cache review, 2026-11-26](caches-review-2026-11-26.md) | Fixed: torn snapshot reloads, raw identity-collision errors, unreadable reuse receipts, silent cascading deletes (now `detach=True`) and picker cost. Open: a full snapshot reload on every changed write, which blocks ingest through snapshot caches; proposes add-only incremental publication. |
| [Cache architecture and optimization readiness, 2026-11-17](caches-review-2026-11-17.md) | Metadata-search core ready for measured optimization after stress repairs. Records validation scope, performance priorities and remaining lifecycle/registry work; whole-cache sign-off remains open. |
| [Global review and task list, 2026-11-16](global-review-2026-11-16.md) | Open. Static review of maintainability, documentation and goals; no tests run. Proposes prioritized tasks G-L1 to G-C5. Same-day follow-up: GPL-3.0 chosen for the whole project, licence provenance inventory added, tracked local artefacts removed. |
| [Databases package review, 2026-11-14](databases-review-2026-11-14.md) | Signed off at the documented boundaries on 2026-11-16. Repairs in PR #161 and the docstring follow-up in PR #165 are merged; the latter's database gate and full suite passed. Read the final closure and publication follow-up for exact evidence and remaining scope. Unsupported pre-release libraries require regeneration. |
| [Whole-codebase review, 2026-10-27](codebase-review-2026-10-27.md) | Assessment of the October 27 main revision, reproducible remaining defects, integration gaps and fresh validation. |
| [file_formats risk sweep, 2026-11-16](file-formats-risk-sweep-2026-11-16.md) | Open. Static sweep for hostile-input risks, not executed. Seven findings: HTML input reads files outside the document root (FFS01), two path escapes in EPUB and CHM input (FFS02, FFS03) and `eval` of stored conversion options (FFS04) are fixed upstream but not here. Same-day follow-up: three reproduced, FFS06 corrected, fixes proposed in PR #168. |
| [CI and repository baseline, 2026-10-20](ci-baseline-2026-10-20.md) | A15 dependency/image repairs, generated scratch inventory, clean-environment verification and fresh branch-rule observations. |
| [Core worker recovery, 2026-12-25](core-worker-recovery-review-2026-12-25.md) | Crash window and live PostgreSQL resolved December 26, with four defects found and fixed. `sync store` moved onto the worker gateway the same day; `ingest disk`, backups and squashfs publishing followed. Web ingest and a few others remain. December 30: safe from many threads; [reads that don't wait](../core/reads-without-waiting.md) agreed, the first two of four steps built. |
| [End-to-end findings, 2026-12-27](end-to-end-findings-2026-12-27.md) | The first run of every kind of job in sequence, and the first tests on Windows. Fixed: libraries which could not be reopened, website Stores crawled at every start, slow searches and imports, and a dozen Windows faults. Decided: lost files go back where they were; the cache may be eventually consistent. Open: metadata import speed and connection reuse. |
| [Racing metadata edits, 2026-12-29](metadata-races-2026-12-29.md) | Clients racing every kind of metadata edit, checked against a one-at-a-time replay. Core's lock holds. Fixed: imports that lost books while someone else edited, PostgreSQL commands that held everyone up for seconds, Tags limited to one Work, and authors reversed without a cache. Decided: a deleted record's number is [never given out again](../databases/row-numbers.md). |
| [Whole-repository review, 2026-09-26](architecture-review-2026-09-26.md) | Original 68 findings preserved, with October 18 status tables and October 19–20 follow-ups. Read the latest note before using the original action list. |
| [Opening-path review, 2026-10-09](lifecycle-opening-path-review-2026-10-09.md) | Source-checked October 20: graph ownership implemented; borrowed resources, partial construction, transaction semantics and remaining wrappers are explicit. |
| [Documentation and project structure, 2026-10-18](documentation-structural-review-2026-10-18.md) | Dated baseline plus implementation follow-ups. Numbered guides and this folder have been reviewed; the larger proposed directory reshuffle is not an adopted migration. |
| [Earlier top-level review](top-level-architecture-review.md) | September recommendations with an October 20 disposition for all five themes. Original counts and package names remain dated evidence. |

## Completed campaigns

| Document | Status and limits |
| --- | --- |
| [Import shim removal](shim-removal-plan.md) | Completed September campaign with an October 20 interpretation. Later intentional lazy loading and retained adapters mean this is not a claim that every shim in the repository is gone. |

Clear authority and links are sufficient for this review; no further path move is
needed to distinguish current contracts from history.

## Updating a review

Preserve finding IDs, original line references and dated measurements. Add a dated
follow-up with the source checkpoint, concrete owner/caller changes, relevant
regression evidence and explicit remaining work. Use **resolved** for the named
boundary or defect, **partial** for a completed part with a stated remainder, and
**open** when the change is absent or still needs verification. Implementation,
local validation, publication and merge status are separate facts.

Keep external PR/branch-protection observations tied to their observation date;
a source review does not refresh GitHub state. Distinguish executed gates from
dry runs, test collection from execution, and focused tests from a full suite.
Ignored evidence directories are local-only; retain enough results and commands
in tracked prose to make the conclusion useful in a clean checkout.

Return to the [developer index](../README.md).

- [Linux procfs cleanup guard race: repair and verification](test-artifact-cleanup-procfs-race-2026-12-30.md)

# Core

- [Worker batches and lifecycle decisions](worker-batches-and-lifecycle.md):
  coordinated shutdown, independent controls and staged worker migration.

Updated **2026-11-28** with explicit external Provider composition.

Core owns application composition, configuration, lifecycle and the command/query
boundary. LibraryServices supplies collaborators; domain rules stay with their
Catalog, metadata and storage owners.

- [Whole-Core review and completion plan](review-and-completion-plan-2026-11-23.md):
  strengths, functional coverage, evidenced weaknesses and ordered sign-off work.
- [Concurrency torture suite](concurrency-torture.md): many clients racing on one Core,
  the required CI check, and what it does not cover.
- [Reads that don't wait](reads-without-waiting.md): reader processes beside the one owner,
  which are off by default. Agreed 2026-12-30, three of four steps built. How they work, what
  they gain, and how to add a query.
- [Core API](core-api.md): named operations, clients, read sources and failure contracts.
- [Browsing a library of any size](browsing.md): how a page is read, and what it costs.
- [External record Providers](../providers/README.md): configured source instances,
  foreign records, snapshot paging, package/ZIP composition and optional local
  source streams. File streams are not wire query results.
- [Recovery and operations](recovery-operations.md): command identities, durable
  acceptance, held effects, cancellation, bounds, events and operator recovery.
- [Recovery completion evidence](recovery-completion-2026-11-25.md): accepted scope
  and validation status, including gated performance lanes.
- [Native metadata API](native-metadata.md): creation, shared records, relationships,
  vocabulary trees, bounded batches, search discovery and reconciliation receipts.
- [Proposed metadata enrichment service](../providers/metadata-enrichment-service.md):
  multi-source lookup, explainable proposals, revision-checked application and
  recovery ownership; design only.
- [Transport permissions](transport_permissions.md): server roles, authentication,
  endpoint exposure and restricted read-only clients.
- [Workflow ownership](core-program-workflows.md): operation providers and service owners.
- [Configuration ownership](configuration-ownership.md): profile selection, fixed
  paths, preference precedence and worker propagation.
- [Plugin preferences through Core](../plugins/preferences-through-core.md): central
  settings API, scoped clients, profiles, recoverable mutations and worker captures.
- [Lifecycle review](../architectural_reviews/lifecycle-opening-path-review-2026-10-09.md):
  the completed registration caller migration and remaining lifecycle work.
- [Metadata and lifecycle integration review](integration-review-2026-11-23.md):
  metadata route ownership, startup rollback, complete cleanup and public workflow verification.

For presentation and startup procedures, use the [surface guides](../surfaces/README.md).
For lifecycle regression tests, start in `tests/core/test_library_services_lifecycle.py`;
choose other checks through [test streams](../hacking/test-streams.md).

[Next tasks](next_tasks.md) records implemented contracts, remaining changes and
completion checks.

The [Core boundary](core-boundary.md) proposes the target, for agreement: Core is
a black box, everything outside it talks to it through a client, and it is
thread-safe.

The [refactor plan](refactor-plan-2026-12-01.md) orders the structural work toward
that target and maps the 2026-12-01 review TODOs onto it.

Return to the [developer index](../README.md).

- [Catalogue ownership and automatic local hosting](ownership-and-hosting.md) — connection fencing, client leases, worker publication and response capacity.

# Core

Updated **2026-10-20** with the A06 transport authority contract.

Core owns application composition, configuration, lifecycle and the command/query
boundary. LibraryServices supplies collaborators; domain rules stay with their
Catalog, metadata and storage owners.

- [Core API](core-api.md): named operations, clients, read sources and failure contracts.
- [Transport permissions](transport_permissions.md): server roles, authentication,
  endpoint exposure and restricted read-only clients.
- [Workflow ownership](core-program-workflows.md): operation providers and service owners.
- [Configuration ownership](configuration-ownership.md): profile selection, fixed
  paths, preference precedence and worker propagation.
- [Lifecycle review](../architectural_reviews/lifecycle-opening-path-review-2026-10-09.md):
  the opening-path migration and remaining compatibility wrappers.

For presentation and startup procedures, use the [surface guides](../surfaces/README.md).
For lifecycle regression tests, start in `tests/core/test_library_services_lifecycle.py`;
choose other checks through [test streams](../hacking/test-streams.md).

[Next tasks](next_tasks.md) records implemented contracts, remaining changes and
completion checks.

The [Core boundary](core-boundary.md) proposes the target, for agreement: Core is
a black box, everything outside it talks to it through a client, and it is
thread-safe.

Return to the [developer index](../README.md).

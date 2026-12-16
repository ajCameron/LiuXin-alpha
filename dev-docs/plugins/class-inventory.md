# Plugin base-class extraction inventory

Reviewed **2026-12-16** against the whole-database provider change based on `471e7a99` and
committed SDK `3a03105e197e14e8d6b8f5d7a03eb3f44d8702af`, recorded in
`scripts/plugin-sdk-revision.txt`. The ledger links to that exact SDK revision.

The remaining reusable authoring contracts and default implementations have moved
to the SDK. The original 28 draft-only host bases, 24 missing bases and their
supporting values now have SDK definitions or explicit host compatibility adapters.
`DBOutputPlugin` remains the separately planned export feature; this extraction
does not implement it or activate proposed device, editor or shop hosts.

The [complete ledger](class-inventory-classes.md) and
[reviewed source inventory](class-inventory.json) distinguish extension bases,
supporting contracts/values, compatibility adapters, internal services and concrete
implementations. Counts are class identities, not plugin families. The JSON records
defining paths, bases, declared members, aliases, SDK targets and evidence.

## Ownership after extraction

| Family | SDK ownership | Retained application ownership |
| --- | --- | --- |
| Native application plugins | `PluginBase`, declarations and preference value | Callback admission, locks, retirement, ZIP/resource lifecycle and preference services |
| File/metadata hooks | Reader, writer, transform and file-hook bases | Scheduling, stream/path ownership and concrete metadata models |
| Conversion/profiles | Input/output bases, mutable options, font/screen calculations | Workspaces, OEB pipeline, localized declarations and concrete device profiles |
| Web sources | Source base, caches, tokens, options and reusable helpers | Preferences, browser creation, user-agent policy, ranking and logging |
| Archives/catalogue/UI hooks | Reusable native family bases and values | Format implementations, database access and GUI construction |
| Standardization | Reusable creator, name and fingerprint algorithms | ICU/filename/creator-sort policies and fixed builtin selection |
| Cache backends/children | Full pure interfaces, default bases, cardinalities and mutable update payloads | Three concrete backends, schema reads, writes and borrowed database/row type bindings |
| Database providers | Complete generic facade/mixins, factory declarations and optional maintenance hooks | Python facade, driver selection, library composition and worker ownership |
| Callable jobs | `JobBackend`, `JobRequest`, `JobExecution` | Workers, processes, admission and execution management |
| Encryption keys | Injected active/historical key-provider protocol | Encryption execution and key storage |
| Palm formats | Specialized reader/writer authoring interfaces | Fixed dispatch and concrete codecs |

Contracts live under `LiuXin_alpha_plugins.api`; implementations live in the SDK's
domain modules. The cache interfaces are in `api.cache_backends`, with matching
defaults in `caches`. Existing `api.caches` structural ports remain available.
See [SDK development](sdk-extraction.md) for building both working trees.

## Compatibility and evidence

Old host imports re-export canonical types or retain thin constructors that bind
host services/policy. Shared values, enums and sentinels keep a single definition;
mutable records retain their supplied collections. The ZIP loader and composition
owners recognize SDK subclasses. Services are supplied by composition and captured
by instances, so foundations do not import application family implementations.

The cache compatibility aliases preserve runtime classes and specialize database,
row and interlink-row types for static consumers. Concrete backends annotate pure
contracts while inheriting reusable defaults. This separates the accepted contract
from its default implementation without changing the existing constructor behavior.

Runtime evidence includes the
[plugin integration tests](../../tests/plugins), including SDK-only authoring in
`test_sdk_remaining_extraction.py`,
[cache contract tests](../../tests/databases/caches/test_cache_plugin_contract.py),
[cache child semantics](../../tests/databases/caches/test_storage_field_api_semantics.py),
and the existing lifecycle, format, source, job and encrypted-store suites.
The SDK also tests its built wheel outside the checkout with the independent
`examples/contracts` distribution. Static inventory checks do not replace those
runtime tests or the SDK call-shape audit.

## Deliberate exclusions

Concrete codecs, parsers, profiles, providers and compatibility utilities remain
implementations. Core, catalogue, database schema construction, metadata containers,
workflows and storage-manager APIs are application services. A class named `API`
is not automatically a plugin authoring boundary. The ledger retains each reviewed
exclusion individually.

Retired `plugins.api` ABCs, `LocationDriver` and `Trigger` retain the
[recorded host policy](../../src/LiuXin_alpha/plugins/management/legacy_families.json).
Database output is planned rather than retired; see its
[implementation plan](database-output-plan.md). Existing experimental SDK proposals
remain distinct from an implemented host. No sibling provider-port migration or
package publication is part of this change.

## Maintaining the inventory

Run with Python 3.14 and the coordinated SDK checkout:

```sh
python scripts/check_plugin_class_inventory.py --sdk ../LiuXin-alpha-plugins
python -m pytest -q tests/scripts/test_plugin_class_inventory.py
```

CI checks `.plugin-sdk` at `scripts/plugin-sdk-revision.txt`. New classes, removed
classes, changed bases/members/aliases and invalid evidence require explicit review.
After editing reviewed JSON, regenerate its ledger:

```sh
python scripts/check_plugin_class_inventory.py --sdk ../LiuXin-alpha-plugins --write-ledger
```

The scanner parses module-scope declarations and resolves explicit aliases,
including migrated coverage anchors, without executing source. Conditional classes
retain a variant count and union of direct members. Resource files, dynamic class
factories, star-import resolution, function-local definitions and sibling provider
repositories remain outside this scan. Signature/default compatibility, effective
inheritance and runtime behavior have separate validation gates.

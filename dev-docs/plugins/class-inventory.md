# Plugin base-class extraction inventory

Reviewed **2026-12-08**, against application `bde19d75` and SDK
`85119623a28076e985a3dbc0eeefe2cc2a1b7ae7`.

> **PRE-ALPHA — EXPERIMENTAL SOFTWARE**
>
> The SDK is not suitable for production use or irreplaceable data. A listed
> interface or draft does not establish a working plugin host. Package publication
> remains deferred.

**Extraction is incomplete.** The earlier 24-family inventory described drafted
interfaces as well as moved contracts. It did not establish that every usable
base class had moved, and its 30 bindings could not discover an unlisted class.

The [complete class ledger](class-inventory-classes.md) lists every discovered
class with its owner, role, status, rationale and next action. The
[machine-readable inventory](class-inventory.json) additionally records defining
paths, direct bases, declared methods/attributes, conditional definition counts,
explicit host aliases, SDK targets and source evidence. Search by the original
fully qualified class name; ledger labels shorten the packages to `Host` and `SDK`.

## Findings

There are **1,653 candidate class identities**: 1,301 defined in the application
and 352 in the SDK. This broad count includes concrete implementations and
deliberate exclusions; it is not a count of plugin families or plugin bases.

| Reviewed role and owner | Classes | Meaning |
| --- | ---: | --- |
| SDK extension bases with host aliases | 81 | Canonical shared definitions are in the SDK |
| Host extension bases represented only by drafts | 28 | Original bases and their behavior still reside in the application |
| Host extension bases missing an SDK counterpart | 24 | Require extraction or an explicit adapter/ownership decision |
| Required new database-output base | 1 | `DBOutputPlugin` is a placeholder to implement, not a retired feature |
| Retired host extension bases | 16 | Retained historical interfaces; no active host is promised |
| SDK draft extension protocols | 36 | Proposals, counted separately from the host bases they describe |

These categories describe class identities, not one-to-one migrations: one host
base can be split across several draft protocols. Supporting records, callbacks,
exceptions and helper classes have separate roles. For example,
`StorageCacheCapabilities` is a supporting record with a distinct draft
`CacheCapabilities`; it is not an extracted backend superclass.

### Extracted shared bases

The canonical definitions for record/asset Providers, raw storage drivers,
configured Store interfaces, database drivers/macros, native format providers,
maintenance plugins, terminal extensions, durable job handlers and discovery
sources are in the SDK. The ledger identifies each base/mixin/capability class,
and the JSON lists its explicit application imports/re-exports.

Existing [compatibility identity tests](../../tests/plugins/test_sdk_api_contracts.py)
and [SDK compatibility tests](../../tests/plugins/test_sdk_compatibility.py) remain
the runtime evidence. The inventory itself only verifies source structure and
alias targets; it does not replace those tests or prove historical class identity.

### Bases still represented only by drafts

The [native application](class-inventory-classes.md#native-application-plugins),
[file/metadata](class-inventory-classes.md#legacy-file-and-metadata-hooks),
[conversion/profile](class-inventory-classes.md#legacy-conversion-and-profiles),
[source](class-inventory-classes.md#web-metadata-sources),
[archive](class-inventory-classes.md#archive-plugins) and
[GUI](class-inventory-classes.md#legacy-gui-hooks) groups retain their real bases.
This includes `Plugin`, `LiuXinPlugin`, `MetadataReaderPlugin`,
`InputFormatPlugin`, `OutputFormatPlugin`, `IOProfilePluginBase`, `Source` and
the application `Archive`.

Constructors, default attributes, inherited helpers and lifecycle execution matter.
The [ZIP loader](../../src/LiuXin_alpha/plugins/zipplugin.py) still requires
`issubclass(candidate, Plugin)`. A structurally compatible SDK protocol cannot
satisfy that nominal requirement by itself. `IOProfilePluginBase` also computes
font tables and dimensions; a protocol describing pre-initialization data does
not reproduce that behavior.

The five common cache backend/child ports and three fixed naming/standardization
selectors likewise remain drafts of host classes, rather than moved bases.

### Newly explicit gaps

| Classes | Decision |
| --- | --- |
| `JobBackend`, plus `JobRequest` and `JobExecution` | Extract the injectable execution boundary. It is separate from the already extracted durable `JobHandlerAPI`; current admission uses `isinstance(backend, JobBackend)`. |
| `EncryptionKeyProviderAPI` | Extract the narrow active/historical key-resolution contract. `EncryptedStore` already accepts injected implementations; encryption execution and key storage remain host responsibilities. |
| Palm `FormatReader` and `FormatWriter` | Review the specialized authoring bases used by fixed Palm-format dispatch. Extract them or explicitly retain internal adapters; no automatic package-discovery mechanism exists today. |
| 20 specialized cache field/link bases | Common draft ports omit cardinality-specific getter/update interfaces. Review each base plus its link/update payloads; the complete names appear in the cache-child ledger. |
| `DBOutputPlugin` | Implement the intended database dump/export family. Start with a SQLite SQL-text dump, as detailed in the [database-output plan](database-output-plan.md). |

The 24 missing bases are the 20 cache bases plus JobBackend, the key provider and
the two Palm handlers. There are also 14 missing supporting cache/job types.
Those values/helpers are recorded separately and must not inflate the base count.

### Deliberate exclusions

Every discovered exclusion still has an individual ledger entry. In particular:

- `metadata.file_sources.MetaDataReaderPlugin` is a dispatch adapter that wraps
  reader classes, not a reader authoring superclass.
- `ProviderZipPlugin` and `LegacyInputPlugin`/`LegacyOutputPlugin` are narrow host
  adapter ports, not replacements for full authoring contracts.
- `DriverBackedStoreBase` implements a host adapter over the extracted driver and
  Store interfaces. Its execution stays in the application.
- `DatabaseGeneratorAPI` owns application schema construction. Core, catalogue,
  metadata-container, storage-manager and workflow APIs are application services;
  an `API` suffix alone does not establish a plugin family.
- Concrete builtin plugins, codecs, parsers and compatibility utilities remain
  implementations. Their presence in the ledger does not require moving them.
- Duplicate `plugins.api` ABCs, `LocationDriver` and `Trigger` remain retired under
  [the host's recorded policy](../../src/LiuXin_alpha/plugins/management/legacy_families.json).
  This does **not** apply to `DBOutputPlugin`, whose intended role is now confirmed.

## Recommended implementation order

1. **Database output:** settle the export/source/sink contract and implement the
   SQLite SQL dump with transaction, publication and restore tests.
2. **Small active gaps:** move `JobBackend` and its payloads, then the key-provider
   protocol; preserve nominal/runtime checks and old import identities.
3. **Native plugin hierarchy:** extract authoring bases or provide explicit host
   bridges. Exercise an external subclass through ZIP discovery, activation,
   callbacks and shutdown before declaring completion.
4. **Cache backend hierarchy:** move/adapt the full child interfaces and payloads,
   then test schema-backed, database-backed and NumPy implementations against
   cardinality, reload, invalidation and borrowed-database rules.
5. **Specialized/optional hosts:** decide Palm handler ownership and promote GUI,
   source, archive and conversion drafts only with their consuming host tests.

## Maintaining the inventory

From this checkout with Python 3.14 and the SDK source alongside it:

```sh
python scripts/check_plugin_class_inventory.py --sdk ../LiuXin-alpha-plugins
python -m pytest -q tests/scripts/test_plugin_class_inventory.py
```

CI runs the same check against `.plugin-sdk`, checked out at the application's
pinned SDK revision. A newly discovered class, removed class, changed direct
base/member/attribute set, changed explicit host alias or missing evidence/SDK
target fails review. New classes do not inherit an automatic ownership decision.
Edit the JSON after source review, then regenerate the ledger:

```sh
python scripts/check_plugin_class_inventory.py --sdk ../LiuXin-alpha-plugins --write-ledger
```

The renderer only updates Markdown after the reviewed JSON matches source.
There is deliberately no command that labels new classes as covered automatically.

### Discovery limits

The scanner reads all Python source under both package roots without importing
it, using declared source encodings. Resource assets and function/class-local
definitions are excluded. It includes every SDK class; host classes with
ABC/protocol/abstract-method markers or plugin/contract-like names; selected
support modules and draft bindings; and resolvable descendants of those classes.
Conditional definitions share an identity with an explicit variant count and a
union of directly declared members. That union is not a runtime MRO guarantee.

Dynamic class factories, star-import resolution, unusual unmarked extension
classes, callable/type-alias-only extension points, and external repositories are
outside this class scan. Existing entry-point/manifest/family inventories remain
necessary. Method signatures, defaults, annotations, effective inheritance and
behavior are not proven here; the existing draft call-shape audit and consuming
runtime tests remain separate gates. The inventory is a reviewed source map,
not a claim of universal plugin discovery or complete extraction.

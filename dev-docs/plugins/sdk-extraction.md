# Plugin SDK development

> **PRE-ALPHA — EXPERIMENTAL SOFTWARE**
>
> The SDK is not suitable for production use or irreplaceable data. Test
> integrations in isolated environments with disposable copies.

The shared authoring code lives in the sibling **LiuXin-alpha-plugins** repository,
distributed as `liuxin-alpha-plugins`. Import it as `LiuXin_alpha_plugins`.
It requires Python 3.14 and has no application or third-party runtime dependency.

The SDK owns authoring contracts under `LiuXin_alpha_plugins.api`: record
providers, raw storage drivers and Stores, database drivers and macros, format
providers, maintenance plugins, CLI and terminal extensions, jobs, discovery,
preferences and passive extension declarations. It also owns the passive registry,
availability observations and reusable Provider/storage helpers.

LiuXin-alpha owns registries and assembly, execution, persistence, installation,
Core connections, concrete OEB books, driver-backed Store adapters and built-in
providers including OPDS. The SDK has no application imports, including imports
used only for type checking.

This checkout requires the unreleased SDK `0.2.0` with the `LiuXin_alpha_plugins`
namespace. The older `0.1.0` on
[TestPyPI](https://test.pypi.org/project/liuxin-alpha-plugins/0.1.0/) uses lowercase
imports and cannot satisfy this checkout. Production PyPI publication remains
deferred. Use local SDK wheels for application development as described below.
The SDK's [release guide](https://github.com/ajCameron/LiuXin-alpha-plugins/blob/main/docs/releases.md)
records the publication policy and verification process.

## Native and cache extraction (15 December 2026)

The SDK now also owns native lifecycle/file/conversion/source/profile/archive/UI
bases, normalization algorithms, the complete cache field/table/link hierarchy,
callable-job backend records, encryption-key providers and Palm handler contracts.
Host adapters retain runtime services and policy. See the sibling SDK
[ownership guide](https://github.com/ajCameron/LiuXin-alpha-plugins/blob/main/docs/native-extraction.md) and
[reviewed class inventory](class-inventory.md). The coordinated SDK extraction is
committed at `3a03105e197e14e8d6b8f5d7a03eb3f44d8702af`, as recorded in
`scripts/plugin-sdk-revision.txt`. Rebuild the local SDK wheel before running this
checkout; CI builds that exact committed revision.

## Building both repositories

With both checkouts next to each other and a Python 3.14 environment:

```sh
python scripts/build_plugin_wheels.py --wheel-dir /tmp/liuxin-wheels
python scripts/verify_plugin_sdk.py --wheel-dir /tmp/liuxin-wheels
python -m pip install --find-links /tmp/liuxin-wheels '.[test]'
```

Use `--sdk-source PATH` for a different SDK checkout, `--sdk-only` to build only
the SDK, or `--no-build-isolation` when the environment already has setuptools
and wheel. No source-directory injection is needed. Rebuild and reinstall the
SDK wheel after changing SDK code; application tests use the installed dependency.
When running nested installation checks, export
`PIP_FIND_LINKS=file:///tmp/liuxin-wheels` so those fresh environments find it too.

CI builds the commit recorded in `scripts/plugin-sdk-revision.txt`. Update that
pin with coordinated SDK changes; the commit must be available in the SDK remote
before application CI can check it out. Building and testing locally does not
publish anything. SDK unit tests run in its repository; application integration
tests stay here. Full wheel builds include the SDK's independent
`examples/contracts` distribution. `verify_plugin_sdk.py` first exercises it with
the SDK alone, then installs the application wheel and verifies explicit Store,
database, format and job registration. The database example is an abstract
template; real SQLite, APSW and PostgreSQL drivers remain covered by host suites.

## Migrating plugin imports

`LiuXin_alpha_plugins.api` holds the contracts only: protocols, abstract
classes, values, enums and errors. Type against it, and subclass the matching
base from the top-level domain module when writing an implementation. For
example, annotate with `StorageDriverAPI` from `.api.storage.drivers` but
subclass `StorageDriverBase` from `.storage`; likewise `StoreAPI` and
`StoreBase`, `DatabaseDriverAPI` and `.databases.DatabaseDriverBase`,
`JobHandlerAPI` and `.jobs.JobHandlerBase`, `DiscoverySourceAPI` and
`.discovery.DiscoverySourceBase`, and each format capability and its `...Base`
in `.formats`. The bases carry the shared behaviour (declaration checks,
convenience reads and writes, placement hints) that used to sit on the API
classes, so a class that subclasses only the API must implement everything itself.
Provider helper modules retain their names below `.providers`; pure storage
helpers live below `.storage`. Declare `liuxin-alpha-plugins>=0.2.0,<0.3` as a
runtime dependency. The host's own compatibility names are unchanged: for
example `LiuXin_alpha.storage.api.StorageDriverObjectAddressContract` is now an
alias of the SDK's `StorageDriverObjectAddressAPI`.

SDK 0.2.0 renames `liuxin_alpha_plugins` to `LiuXin_alpha_plugins`; update static
and dynamic imports together with the dependency range. No lowercase alias is
provided. Existing application import paths re-export the same objects throughout
SDK 0.2.x. Entry-point groups, manifests, protocol versions, contribution identities,
and saved settings are unchanged. The SDK wheel owns its namespace; the host
wheel contains compatibility exports, never a second implementation.

Database driver/macros and maintenance context classes take a generic host
context parameter. Concrete LiuXin backends specialize it with the application's
`DatabaseAPI`. OEB capabilities similarly take a book type parameter: implementations
using the concrete application OEB model must declare that application dependency.
Terminal APIs take a generic host parameter. Job reporting uses narrow injected
repository/claim protocols; workers, leases and persistence remain host-owned.

Existing entry-point and manifest mechanisms are unchanged. Storage, database,
format, maintenance, terminal, job and discovery extensions still require their
existing explicit registration or injection. Installing a package does not add
automatic discovery or activate a new conversion pipeline.

Open Library, Google Books, Internet Archive, Wikidata, and the CLI example use
only the SDK. Gutenberg and Calibre still require the application for their
existing host integrations; so does the standard provider bundle.

The SDK's
[API catalogue](https://github.com/ajCameron/LiuXin-alpha-plugins/blob/main/docs/api.md),
README and authoring guide are the canonical shared API documentation.
The [class-by-class inventory](class-inventory.md) records actual extraction,
draft-only bases, missing contracts and deliberate exclusions. Family coverage
does not establish that a usable base class has moved.
Python docstrings in both repositories use reStructuredText; the SDK's
[docstring convention](https://github.com/ajCameron/LiuXin-alpha-plugins/blob/main/docs/authoring.md#python-docstrings)
follows the application's [style guide](../hacking/Style%20Guide.md#python-docstrings).
The SDK checks packaged docstring syntax and contract parameter/result/attribute
fields in its installed-wheel test suite. Markdown remains the page format.
See [CLI execution contexts](cli-execution-context.md),
[central registry](central-registry.md), and [package installation](package-installation.md)
for application integration.

## Experimental family contracts

> **PRE-ALPHA — EXPERIMENTAL SOFTWARE.** These contracts are not suitable
> for production use or irreplaceable data. Experimental signatures may change
> within 0.2.x; importability does not establish application runtime support.

The current SDK working tree places all 27 experimental families in their domain
modules under `LiuXin_alpha_plugins.api`. The former `api.drafts` package is
removed, without aliases. Database dump contracts live in `api.database.output`;
retired migration-only helpers live in `api.legacy`. Existing native formats,
storage, provider and database-driver imports retain their meanings.
See the [import migration](https://github.com/ajCameron/LiuXin-alpha-plugins/blob/main/docs/api-migration.md)
and [family catalogue](https://github.com/ajCameron/LiuXin-alpha-plugins/blob/main/docs/contracts.md).

The packaged `api/coverage.json` records contract revision 3, canonical names,
experimental maturity, host status and integration requirements. Definitions,
callback signatures and host status are unchanged by this relocation. New service
contracts cover invocation contexts, library operations, executable UI/editor/shop
interfaces, optional device I/O and database output. Their independent examples
do not supply Core adapters, GUI hosts, hardware drivers or live dump snapshots.

From the current SDK checkout, run:

```sh
python scripts/check_contract_coverage.py --host ../LiuXin-alpha
python -m liuxin_api_example.contract_walkthrough --list
python -m liuxin_api_example.contract_walkthrough --all
```

The source audit reads ASTs and checks 30 inherited bindings without importing the
application. It checks call shape, not runtime substitutability. The example
runner uses disposable data and ordinary Python fixtures, including a supplied-SQL
SQLite export/restore example. Resource ownership and failure behaviour are tested
without claiming that any inventoried calibre plugin has been ported.

The application's SDK pin remains unchanged until the coordinated SDK changes
have a committed revision. The class inventory collector reads the canonical
coverage file first and accepts the old location when auditing historical SDK
pins. The reviewed inventory records the coordinated working trees and their
starting revisions explicitly.

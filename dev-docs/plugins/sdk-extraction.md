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

Use `LiuXin_alpha_plugins.api` and its domain modules for new implementations.
For example, import `StorageDriverAPI` from `.api.storage.drivers`, `StoreAPI`
from `.api.storage.stores`, or `DatabaseDriverAPI` from `.api.database`.
Provider helper modules retain their names below `.providers`; pure storage
helpers live below `.storage`. Declare `liuxin-alpha-plugins>=0.2.0,<0.3` as a
runtime dependency. Existing supported SDK paths remain available.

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
The SDK checks packaged docstring syntax and draft parameter/result/attribute
fields in its installed-wheel test suite. Markdown remains the page format.
See [CLI execution contexts](cli-execution-context.md),
[central registry](central-registry.md), and [package installation](package-installation.md)
for application integration.

## Draft coverage for the remaining families

> **PRE-ALPHA — EXPERIMENTAL DESIGN DRAFTS.** These proposals are not suitable
> for production use or irreplaceable data. `api.drafts` can change within 0.2.x
> and does not imply that the application loads or executes the drafted contract.

The SDK now has drafts for cache backends, inherited application/file/metadata/
archive/conversion/UI hooks, fixed standardization selectors, native utility
modules and retired/unavailable families. Its
[draft coverage guide](https://github.com/ajCameron/LiuXin-alpha-plugins/blob/main/docs/drafts.md)
and packaged `api/drafts/coverage.json` distinguish 24 families and record their
current status, source evidence, deliberate omissions and promotion requirements.

Cache and utility registries remain active in their existing host implementations;
these drafts add no automatic registration or compatibility re-exports. Missing
device/catalogue implementations remain unavailable. Folder-store, generic ABC
and database-trigger families remain retired. The device contract is a new
inventory-only proposal; the folder-store bridge is a read/identity migration
sketch with locations distinct from modern Store locations.

From the SDK checkout, run:

```sh
python scripts/check_draft_coverage.py --host ../LiuXin-alpha
```

This audits public method call shapes against this source without
importing the application. Its 30 source bindings check argument names, order,
kinds, requiredness and property/static/classmethod distinctions. This is not
runtime substitutability proof: annotations/default values, borrowed-resource
semantics and documented adapter differences need host integration tests before
promotion. Current application runtime behavior is unchanged.

Every draft family now has a focused guide and an independently runnable example.
The [guide index](https://github.com/ajCameron/LiuXin-alpha-plugins/blob/main/docs/drafts.md#family-guides-and-runnable-examples)
links all 24 families. The SDK member docstrings explain generic types, ownership
and failure behavior; the installed-wheel tests also execute the published recipes.
After installing the local SDK and its `examples/contracts` distribution, run:

```sh
python -m liuxin_api_example.draft_walkthrough --list
python -m liuxin_api_example.draft_walkthrough --all
```

The examples use disposable directories and plain Python fixtures. Inactive
families remain simulations, declaration examples or migration sketches; they do
not activate GUI, device, catalogue or retired plugin hosts.

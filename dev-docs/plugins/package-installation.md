# Plugin distribution and installation

Decision agreed **2026-12-04**. Updated **2026-12-05**: Core and CLI now support
wheel plans, installation, upgrades, removal, explicit activation and rollback
through [retained package generations](package-generations.md). The recommended
catalogue, graphical interface and application-plugin migration remain proposed.
The existing ZIP compatibility host remains available.

## Decision

Distribute native LiuXin plugins as standard Python packages, with PyPI as the
normal public installation source. Preserve **Install from file** using standard
`.whl` files for private distributions, testing and offline use. Both routes should
produce installed packages discovered and executed through the same contracts.

Accessibility belongs in the installation interface. A user should be able to
choose a plugin and click Install without learning Python environment management.
Supporting that experience does not require maintaining a separate native archive
format or a second execution model.

A wheel is a structured ZIP archive with standard package metadata and installation
rules. Use established Python packaging tools to install it; runtime discovery
then reads installed distribution metadata and explicit entry points. See the
[wheel specification](https://packaging.python.org/en/latest/specifications/binary-distribution-format/)
and [entry-point plugin guidance](https://packaging.python.org/en/latest/guides/creating-and-discovering-plugins/).

## Intended user experience

| Action | Intended behaviour |
| --- | --- |
| Browse plugins → Install | Choose from a LiuXin-maintained catalogue of recommended packages; install the selected package from PyPI |
| Install from file | Select a local wheel and use the same package installation and compatibility checks |
| Advanced installation | Explicitly select another package or distribution source, retaining its identity and origin |
| Manage installed plugins | List, enable, configure, update and remove through the central plugin-management interface |
| Install legacy ZIP | An explicitly labelled compatibility option while existing consumers migrate |

PyPI publication alone does not establish trust in plugin code. The recommended
catalogue should identify the actual distributions LiuXin recommends. Arbitrary
package selection and local-file installation remain available as advanced paths;
plugins continue to execute as trusted Python code under their host's contract.

Local installation must account for dependencies too. A single wheel is sufficient
offline only when its dependencies are already available; a future offline bundle
can supply the required wheels through the same installer. Do not introduce a
bespoke runtime loader to support such a bundle.

Installation, enablement and opening a configured instance remain separate steps.
Keep passive discovery and explicit execution. The interface should explain when
an update takes effect and when a host reopen or application restart is required.

## Installation and trust

The current compatibility ZIP installer imports and initializes the candidate
during validation, before installation finishes, including when the plugin will
be installed disabled. Its lifecycle and rollback fixes do not isolate that code.
The native installation service should inspect package metadata without importing
plugin code and require explicit activation before opening an instance.

For that proposed service, record exact distribution names, versions and origins
in the recommended catalogue. Resolve a complete installation plan, require wheels
for every selected package and dependency, and verify pinned artifact hashes.
Python's packaging tools support these controls through `--only-binary :all:` and
`--require-hashes`; hash checking requires pinned, hashed dependencies too. See
[pip's secure-install guidance](https://pip.pypa.io/en/stable/topics/secure-installs/).
The initial advanced interface records resolver-supplied SHA-256 hashes in a
reviewable plan and verifies them again before installation. These are artifact
identity checks, not catalogue endorsements; a curated catalogue is still needed.

These controls make the selected artifacts identifiable and avoid running source
builds during installation. They do not establish that a package is benign. PyPI
publication and a matching hash are not code review, and installed Python code
can execute at startup as well as through plugin activation. In-process plugins
have the application's privileges. Containing untrusted code would require a
separately designed execution boundary; neither a wheel nor the existing ZIP
loader provides one.

## Ownership and current implementation

The existing [record Provider host](../providers/README.md#installing-and-composing-external-plugins)
already discovers installed packages through `liuxin.providers` entry points.
Its optional ZIP contribution bridge is explicitly invoked. Package-only hosts
do not need to start the application ZIP loader.

Older application plugins still use the application/ZIP composition path. Extend
installed-package discovery to those families while preserving their domain
contracts, Core preferences and lifecycle rules. Shared distribution mechanics
do not merge Provider, file-format, database, Storage and terminal execution
ownership into one generic runtime.

Central administration belongs with [plugin management](management.md), exposed
through Core and CLI. The [generation contract](package-generations.md) defines
the installation destination, immutable base environment, dependency conflicts,
recovery and restart timing. Pip performs resolution and installation. Only
existing installed-package contracts, currently record Providers, gain discovery;
installing a wheel does not invent discovery contracts for other plugin families.

## Migration and completion criteria

1. Specify installed-package declarations and entry-point discovery for the
   application plugin families, retaining passive inspection and explicit activation.
2. Define one installation service for catalogue/PyPI selection and local wheels,
   with visible package identity, versions, compatibility and dependency outcomes.
3. Provide recoverable update/removal behaviour and explicit activation timing,
   integrated with existing settings and lifecycle ownership.
4. Add the approachable installation interface and the advanced local/package
   selection paths. Test both routes against installed artifacts outside a checkout.
5. Inventory and migrate existing ZIP consumers and examples, with retirement of
   the custom ZIP loader as the intended destination. Keep it labelled as
   compatibility only for demonstrated migration needs. Those consumers should
   determine the transition period; calibre's historical need for ZIP installation
   alone does not justify permanent support. Removal needs its own implementation
   and migration review; accepting this note does not remove support immediately.

The supported [ZIP lifecycle guarantees](lifecycle-and-availability.md#zip-generations-and-installation)
remain in force during migration. Fixing that loader's defects does not make it
the preferred foundation for new plugins. Its exception rollback also does not
provide the native package installer's durable crash-recovery contract.

Track implementation as PL-06 in [next tasks](next_tasks.md). Return to the
[plugin index](README.md).

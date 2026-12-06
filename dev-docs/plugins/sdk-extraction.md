# Plugin SDK development

> **PRE-ALPHA — EXPERIMENTAL SOFTWARE**
>
> The SDK is not suitable for production use or irreplaceable data. Test
> integrations in isolated environments with disposable copies.

The shared authoring code lives in the sibling **LiuXin-alpha-plugins** repository,
distributed as `liuxin-alpha-plugins`. Import it as `LiuXin_alpha_plugins`.
It requires Python 3.14 and has no application or third-party runtime dependency.

The SDK owns CLI context protocols, preference contracts and clients, the passive
registry, availability observations, Provider contracts and specifications, and
reusable Provider helpers. LiuXin-alpha owns execution, persistence, management,
installation, Core connections, and concrete built-in providers including OPDS.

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
tests stay here.

## Migrating plugin imports

Use `LiuXin_alpha_plugins.cli`, `.preferences`, `.registry`, and `.providers.api`.
Import `ProviderPlugin` and `ProviderFactory` from
`LiuXin_alpha_plugins.providers.plugin`. Provider helper modules retain their
names below `.providers`. Declare `liuxin-alpha-plugins>=0.2.0,<0.3` as a runtime
dependency.

SDK 0.2.0 renames `liuxin_alpha_plugins` to `LiuXin_alpha_plugins`; update static
and dynamic imports together with the dependency range. No lowercase alias is
provided. Existing application import paths re-export the same objects throughout
SDK 0.2.x. Entry-point groups, manifests, protocol versions, contribution identities,
and saved settings are unchanged. The SDK wheel owns its namespace; the host
wheel contains compatibility exports, never a second implementation.

Open Library, Google Books, Internet Archive, Wikidata, and the CLI example use
only the SDK. Gutenberg and Calibre still require the application for their
existing host integrations; so does the standard provider bundle.

The SDK's README and authoring guide are the canonical shared API documentation.
See [CLI execution contexts](cli-execution-context.md),
[central registry](central-registry.md), and [package installation](package-installation.md)
for application integration.

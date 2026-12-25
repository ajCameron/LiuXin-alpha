# Extending commands and documentation

Plugin packages can contribute command groups, commands, manual chapters and
manual pages. A group or chapter can expose a named extension point that another
package uses. For example, one package could add `liuxin reading`, and another
could add `liuxin reading recommend` with a matching manual page.

Use these commands to see installed contributions:

```sh
liuxin plugins list --family extension
liuxin --help
liuxin manual list
```

Command help and the manual inspect package-owned declarations without importing
plugin implementations. A command's implementation is imported only when invoked.
An incompatible contract, missing owner, ambiguous name or ownership cycle prevents
that contribution from being used and produces a diagnostic.

## Enablement

Use the exact contribution identity reported by `plugins list`:

```sh
liuxin plugins disable 'extension:example-package%2Freading'
liuxin plugins enable 'extension:example-package%2Freading'
```

Disabling a command group blocks its descendant commands. Documentation remains
readable for troubleshooting; a disabled manual declaration is labelled in the
manual's output. Package removal removes its topics from the next process's
manual. Upgrade and rollback select the documentation shipped with that version.

## For plugin authors

Declare commands and manual topics through the `liuxin.extensions` entry-point
group. Manual pages use contract `liuxin.manual.topic.v1` and target
`liuxin.manual.topics`, `liuxin.manual.plugins`, or a chapter point supplied by
another package. Ship UTF-8 Markdown as package data alongside the manifest.

The repository's `dev-docs/plugins/extensible-manual.md` describes the manual
schema and complete examples; `dev-docs/plugins/surface-extensions.md` describes
command contributions. User documentation is data, not an executable callback.

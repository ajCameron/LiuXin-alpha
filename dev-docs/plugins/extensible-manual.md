# Extensible offline manual

Implemented **2026-12-05**. `liuxin manual` reads built-in guides and documentation
shipped in installed plugin wheels. It uses the existing extension registry and
package generations. The content catalogue is independent of the CLI, ready for
other readers to consume explicitly; no GUI or remote Core manual API is added.

```sh
liuxin manual
liuxin manual list --section plugins
liuxin manual show plugins.installation
liuxin manual search rollback --limit 10
liuxin --profile home manual show plugins.extensions --json
```

`list`, `show` and `search` accept `--json`. Without a subcommand, `manual` lists
topics. Search matches all case-insensitive terms across topic names, titles,
summaries, keywords and page bodies, in topic-name order. It returns at most 20
results by default; `--limit` accepts 1–1000. Queries must contain non-whitespace
text and be no longer than 1000 characters.

Existing Unix man pages and the [user guides](../../docs/README.md) remain supported.
The new built-in topics cover manual navigation, plugin installation/upgrades and
extension discovery. They are packaged Markdown resources, not checkout-only files.

## Authoring a page

Use the same passive `liuxin.extensions` manifest as command contributions:

```toml
[project.entry-points."liuxin.extensions"]
contributions = "reading_recommendations:extensions.json"

[tool.setuptools.package-data]
reading_recommendations = ["extensions.json", "manual/*.md"]
```

`reading_recommendations/extensions.json`:

```json
{
  "version": 1,
  "contributions": [{
    "id": "recommend-manual",
    "point": "liuxin.manual.topics",
    "contract": "liuxin.manual.topic.v1",
    "data": {
      "kind": "page",
      "topic": "reading-recommendations",
      "title": "Reading recommendations",
      "summary": "Choose and maintain a reading list.",
      "keywords": ["reading", "recommendation"],
      "file": "reading_recommendations:manual/recommendations.md"
    }
  }]
}
```

Ship `manual/recommendations.md` inside that Python package. A page must be UTF-8
Markdown, at most 256 KiB. CRLF is normalized to LF. Terminal control characters
are rejected. No plugin implementation is allowed on a manual declaration; the
manifest and Markdown resource are read directly from installed files without
importing the package's `__init__.py` or loading an entry point.

`id` identifies the contribution within the distribution, used by central
management. `data.topic` is the human-facing manual identifier, used by `show`.
Both remain stable across versions. Topic names use lowercase letters/numbers
with dots or hyphens and are bounded to 160 characters. Titles are required;
summary and keywords are optional. Keywords are a list of up to 32 nonempty strings.
Unknown fields are rejected. A page has a file and no provided child points.

The root point is `liuxin.manual.topics`, with contract `liuxin.manual.topic.v1`.
The built-in Plugins chapter exposes `liuxin.manual.plugins`. A page targeting it
must have a topic such as `plugins.reading-recommendations`.

## Plugin-owned chapters

A package can expose a chapter for other packages to extend:

```json
{
  "version": 1,
  "contributions": [{
    "id": "reading-manual",
    "point": "liuxin.manual.topics",
    "contract": "liuxin.manual.topic.v1",
    "data": {
      "kind": "section",
      "topic": "reading",
      "title": "Reading tools",
      "summary": "Commands and workflows for a reading collection."
    },
    "provides": [{
      "id": "example.reading.manual",
      "contract": "liuxin.manual.topic.v1"
    }]
  }]
}
```

Another package targets `example.reading.manual`, with a topic such as
`reading.recommendations`. Its normal wheel dependencies should include a compatible
version of the chapter package. Sections can nest; every child topic must start
with its parent's topic followed by a dot. Sections expose exactly one point and
have no file. Reading a section displays its summary and immediate children.

Contract versions match exactly. Missing points, conflicting owners, cycles,
excessive nesting and duplicate plugin topic names produce diagnostics. Invalid
chapters block their descendants. Plugin topics and points cannot replace the
built-in guides or reserved points. Unrelated valid topics remain readable.

## Scope, policy and rendering

The CLI uses the same local profile/component selection and process-pinned package
generation as CLI extensions. Discovery captures declarations and resource ownership
once per operation. Version attribution comes from the declaring distribution.
Upgrade, rollback and removal therefore select the corresponding documentation
in a fresh process after activation. Remote Core packages do not supply client
documentation automatically.

Documentation remains readable when execution or documentation contributions are
disabled. A manual topic's reported `enabled` value reflects its own declaration
and any owning manual chapter; it is not inferred from a similarly named command.
This content policy lets users read troubleshooting instructions without admitting
plugin execution. It does not change command enablement rules.

Indexing validates declarations and file ownership without reading page bodies.
Reading validates a bounded body, while search reads bodies as needed. Missing,
oversized or invalid bodies report errors; search skips unreadable bodies and
continues with other topics. A metadata-only match can still name a page whose
body has not yet been checked. Search results are not a health probe.

The CLI prints literal Markdown and package provenance. It does not render HTML,
fetch links, execute code samples, invoke plugin renderers or launch a pager.
JSON includes metadata, page content where requested, and warnings. Text-mode
warnings go to stderr. A failed generation bootstrap or plugin discovery falls
back to the built-in manual with a warning, keeping recovery guidance accessible.

## API and ownership

`manual.catalog.ManualCatalog(snapshot)` combines a captured `RegistrySnapshot`
with built-ins. `topics(section=...)`, `describe(topic)`, `read(topic)` and
`search(query, limit=...)` serve readers without opening Core or importing a surface.
`diagnostics` reports binding errors and observed resource-read failures.

`PluginRegistration.resources` optionally holds frozen `PackageResources`: the
distribution root and its captured installed-file inventory. Resource reads require
an owned package-relative path of the requested file type, reject traversal and
symlinks escaping the distribution root, and enforce size/UTF-8 limits. The
implementation reference remains separate and is never used for documentation.
Managed generation integrity is checked by the existing bootstrap. External
in-place changes to base packages retain the registry's existing snapshot limits.

Future readers can add presentation over this API. Rich rendering, translations,
command-to-topic shortcuts, remote serving, and automatic publication of a complete
website are outside this first version. See [surface extensions](surface-extensions.md)
and [package generations](package-generations.md).

# Using the manual

The installed manual combines LiuXin's guides with documentation supplied by
plugin packages. It works offline and reads documentation without importing the
plugins' Python implementations.

List topics, read a page, or search titles, keywords and page content:

```sh
liuxin manual
liuxin manual list
liuxin manual show plugins.installation
liuxin manual list --section plugins
liuxin manual search rollback
```

Search is case-insensitive. Every word in the query must occur in a matching
topic's metadata or text. Results follow topic-name order; the default limit is
20. Use `--limit` to change it. Add `--json` to list, show or search for structured
output, including package versions and any documentation warnings.

Pages are displayed as literal Markdown. Links, embedded HTML and code examples
are text: the reader does not fetch links, render HTML, run examples or launch a
pager. You can pipe output into your preferred pager.

## Selecting installed documentation

Use the same deployment selectors as other commands:

```sh
liuxin --profile home manual list
liuxin --system-root /path/to/system manual show plugins
```

The manual reads packages installed on the CLI machine, including its selected
managed generation. A remote Core connection does not download server-side
documentation. Package changes become visible in a fresh process after activation.
The package name and version above each page identify its source.

Documentation remains readable when commands or documentation contributions are
disabled. Missing or malformed plugin pages produce warnings; LiuXin's bundled
guides remain available if plugin discovery or generation startup fails.

## Command reference and existing guides

Use `liuxin --help` or a command's `--help` for its exact options. Installed Unix
manual pages are also available through `man liuxin`, `man liuxin-ingest`, and
`man liuxin-ingest-web`. The source repository's `docs/` directory contains longer
web-ingest, local-ingest and maintenance guides.

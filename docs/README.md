# LiuXin user documentation

Updated **2026-12-19**. These guides describe installed commands and everyday
workflows. For a first hands-on session, use the
[public-domain starter library](starter-library.md): eight books, a prepared
catalogue, repeatable exercises and the known pre-alpha limitations.

Use [web ingest](web-ingest.md) to record files on a website without mirroring
it, then acquire selected copies when needed.

For local directories and SquashFS collections, see
[local ingest](local-ingest.md), including disk headroom, WSL host protection,
resource telemetry and resume after a resource stop.
The [operational CLI guide](../dev-docs/surfaces/operational-cli.md) covers other
commands. [Catalogue maintenance](maintenance.md) covers prompt/lazy work,
installation, bounded drains and retries. The operational guide also covers
command families and connection settings. Implementation and ownership notes
belong in [developer documentation](../dev-docs/README.md).

## Extensible offline manual

The CLI includes built-in guides and documentation shipped with installed plugins:

```sh
liuxin manual
liuxin manual show plugins.installation
liuxin manual search rollback
liuxin manual list --section plugins
```

Use `--profile` or `--system-root` to select the same deployment as your commands.
Pages show their package and version. The reader works offline, prints Markdown,
and keeps documentation readable when commands are disabled. Add `--json` for
structured output. Plugin authors can contribute pages and extensible chapters
using the [manual contract](../dev-docs/plugins/extensible-manual.md).

## Unix manual pages

The package installs these pages under its installation prefix's `share/man/man1`:

| Page | Scope |
| --- | --- |
| [liuxin(1)](man/man1/liuxin.1) | CLI orientation, connection selection and help. |
| [liuxin-ingest(1)](man/man1/liuxin-ingest.1) | Choosing web, local-tree or managed ingest. |
| [liuxin-ingest-web(1)](man/man1/liuxin-ingest-web.1) | Registration, downloads, filters, budgets, inspection and resume. |

```bash
man liuxin
man liuxin-ingest
man liuxin-ingest-web
```

If a virtual environment's manual directory is outside your man search path,
use its prefix explicitly. For an activated environment:

```bash
man -M "$VIRTUAL_ENV/share/man" liuxin-ingest-web
```

From a source checkout, no installation is needed to read a page:

```bash
man -l docs/man/man1/liuxin-ingest-web.1
```

The pages are maintained as roff sources alongside these guides. Check option
spellings against `liuxin ingest web --help`, defaults against the implementation,
and render edited pages with `groff -man -Tutf8`. Changes to acquisition guarantees
also need the [developer runbook](../dev-docs/ingest/web_ingest_operations.md).

- [Install the local Ubuntu package](apt-install.md) (pre-alpha; Ubuntu 24.04 amd64)

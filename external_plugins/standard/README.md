# LiuXin standard provider bundle

`liuxin-providers-standard` is a metadata-only metapackage. It installs the host
(with native local-file and OPDS adapters), plus independently packaged Gutenberg,
Open Library, Google Books, Internet Archive, Wikidata and read-only calibre
providers. Installation registers entry points; opening sources is explicit.

Build the host and each plugin wheel from the same checkout, then install the
bundle from that wheel directory:

```bash
python -m pip install --find-links dist liuxin-providers-standard
```

No provider credentials or source library paths are bundled. The host does not
activate installed sources automatically. See the
[configuration and recovery guide](../../dev-docs/providers/standard-providers.md)
for composition, source lifetimes, acquisition jobs and live-test gates. Individual
service packages can be installed instead of this bundle.

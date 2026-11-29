# LiuXin read-only calibre provider

An independent GPL-3.0-only distribution exposing the `calibre` contribution in
`liuxin.providers`. Install alongside the host built from this checkout:

```bash
python -m pip install ./external_plugins/calibre
```

Explicit snapshots of a closed/quiescent calibre library. The source database is copied outside the library and never opened by SQLite in place. Active journals and unsupported schemas fail. Custom definitions/values remain foreign claims. Use mode="opf" explicitly for OPF-only exports; it is never an automatic corrupt-database fallback.

Configure it through the application-owned source registry:

```python
from pathlib import Path
from LiuXin_alpha.plugins.provider_sources import ProviderSources

sources = ProviderSources(Path("/srv/liuxin/provider-state"))
sources.configure(
    "my-source", "calibre", {"root": "/srv/calibre-export", "mode": "database"}
)
sources.refresh("my-source")
with sources.open("my-source") as provider:
    print(provider.description)
```

Installation and entry-point discovery do not open a source or access the network.
Credential values belong in environment variables referenced by configuration;
never place them in job arguments. Source state belongs outside the source tree.

See [standard providers and recovery](../../dev-docs/providers/standard-providers.md)
for Core commands, capability boundaries, configuration pinning, source fidelity,
licensing and bounded live gates. Deterministic adapter tests are in
`tests/providers`; wheel installation is checked independently from source imports.
No public package-index release is implied by this source package.

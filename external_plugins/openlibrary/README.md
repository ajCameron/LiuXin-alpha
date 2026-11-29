# LiuXin Open Library provider

An independent GPL-3.0-only distribution exposing the `openlibrary` contribution in
`liuxin.providers`. Install alongside the host built from this checkout:

```bash
python -m pip install ./external_plugins/openlibrary
```

Works, editions and authors retain distinct source identities and relations. Search and ISBN/Open Library lookup return metadata; assets are covers, not a lending or ebook-download service.

Configure it through the application-owned source registry:

```python
from pathlib import Path
from LiuXin_alpha.plugins.provider_sources import ProviderSources

sources = ProviderSources(Path("/srv/liuxin/provider-state"))
sources.configure(
    "my-source",
    "openlibrary",
    {
        "base_url": "https://openlibrary.org",
        "covers_url": "https://covers.openlibrary.org",
    },
)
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

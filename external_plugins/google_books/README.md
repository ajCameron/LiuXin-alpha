# LiuXin Google Books provider

An independent GPL-3.0-only distribution exposing the `google-books` contribution in
`liuxin.providers`. Install alongside the host built from this checkout:

```bash
python -m pip install ./external_plugins/google_books
```

Public volume search and ISBN/ISSN lookup require a configured API key. Covers and advertised direct public-domain downloads are supported. OAuth, personal libraries, purchase flows and DRM downloads are outside this adapter.

Configure it through the application-owned source registry:

```python
from pathlib import Path
from LiuXin_alpha.plugins.provider_sources import ProviderSources

sources = ProviderSources(Path("/srv/liuxin/provider-state"))
sources.configure("my-source", "google-books", {"api_key_env": "GOOGLE_BOOKS_KEY"})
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

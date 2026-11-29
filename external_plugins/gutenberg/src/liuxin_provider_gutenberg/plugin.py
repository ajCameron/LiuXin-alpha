"""Shared wheel/ZIP contribution; factories own all configured source lifetimes."""

from collections.abc import Generator, Mapping
from contextlib import contextmanager
from pathlib import Path

from LiuXin_alpha.plugins.provider_host import ProviderPlugin
from LiuXin_alpha.providers.api import ProviderAPI

from .provider import GutenbergProvider


@contextmanager
def open_provider(
    provider_id: str, options: Mapping[str, object]
) -> Generator[ProviderAPI]:
    """Validate explicit settings, open one local snapshot and close it on exit."""
    unknown = options.keys() - {
        "catalogue",
        "main_mirror",
        "generated_mirror",
        "timeout",
    }
    if unknown:
        raise ValueError("Unknown Gutenberg provider options.")
    catalogue = options.get("catalogue")
    if not isinstance(catalogue, str) or not catalogue:
        raise ValueError("catalogue must be a local SQLite snapshot path.")
    main = options.get("main_mirror")
    generated = options.get("generated_mirror")
    if not (main is None or isinstance(main, str)) or not (
        generated is None or isinstance(generated, str)
    ):
        raise ValueError("Mirror options must be URLs.")
    timeout = options.get("timeout", 30.0)
    if isinstance(timeout, bool) or not isinstance(timeout, (int, float)):
        raise ValueError("timeout must be a number of seconds.")
    provider = GutenbergProvider(
        provider_id,
        Path(catalogue),
        main_mirror=main,
        generated_mirror=generated,
        timeout=float(timeout),
    )
    try:
        yield provider
    finally:
        provider.close()


plugin = ProviderPlugin("gutenberg", open_provider, api_version=1)

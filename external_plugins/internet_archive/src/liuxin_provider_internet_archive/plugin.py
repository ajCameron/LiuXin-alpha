"""Passive specification; selected factories own their source context."""

from collections.abc import Generator, Mapping
from contextlib import contextmanager

from liuxin_alpha_plugins.providers.api import ProviderAPI
from liuxin_alpha_plugins.providers.plugin import ProviderPlugin

from .provider import Provider


@contextmanager
def open_provider(
    provider_id: str, options: Mapping[str, object]
) -> Generator[ProviderAPI]:
    yield Provider(provider_id, options)


plugin = ProviderPlugin("internet-archive", open_provider)

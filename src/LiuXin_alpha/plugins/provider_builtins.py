"""Passive entry-point specifications for the host's native provider adapters."""

from collections.abc import Callable, Generator, Mapping
from contextlib import contextmanager
from pathlib import Path

from liuxin_alpha_plugins.providers.api import ProviderAPI

from .provider_host import ProviderPlugin


@contextmanager
def _files(provider_id: str, options: Mapping[str, object]) -> Generator[ProviderAPI]:
    from LiuXin_alpha.metadata.providers.files import open_files

    with open_files(provider_id, options) as provider:
        yield provider


def _refresh_files(
    provider_id: str,
    options: Mapping[str, object],
    destination: Path,
    check: Callable[[], None],
) -> str:
    from LiuXin_alpha.metadata.providers.files import build_files

    return build_files(provider_id, options, destination, check=check)


@contextmanager
def _opds(provider_id: str, options: Mapping[str, object]) -> Generator[ProviderAPI]:
    from LiuXin_alpha.providers.opds import OPDSProvider

    provider = OPDSProvider(provider_id, options)
    try:
        yield provider
    finally:
        provider.close()


local_files = ProviderPlugin("local-files", _files, refresh=_refresh_files)
opds = ProviderPlugin("opds", _opds)

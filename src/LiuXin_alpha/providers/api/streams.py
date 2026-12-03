"""
Optional source byte access, independent of durable Storage ownership.
"""

from contextlib import AbstractContextManager
from dataclasses import dataclass
from typing import Protocol, runtime_checkable

from .models import ExternalAssetDescriptor, ProviderAssetRef


class ProviderByteReader(Protocol):
    """
    Read up to a positive byte count; return empty bytes only at EOF.

    Readers need not seek, support concurrent calls or expose a file descriptor.
    Implementations must bound network waits. The enclosing asset context owns
    cleanup, including early exit. Source bytes are not yet verified local assets.
    """

    def read(self, size: int, /) -> bytes:
        """
        Return at most ``size`` bytes, or raise a safe ProviderError.

        :param size:
        :return:
        """
        ...


@dataclass(frozen=True, slots=True)
class ProviderAssetStream:
    """
    Describe the selected representation and borrow its reader until context exit.

    Size and digests are source assertions. Consumers must reach EOF to establish
    completeness, verify bytes and use their destination's publication contract.
    This value is local only; it cannot be returned over Core's query transport.
    """

    asset: ExternalAssetDescriptor
    reader: ProviderByteReader


@runtime_checkable
class AssetProviderAPI(Protocol):
    """
    Optional capability advertised by ``ProviderCapabilities.open_asset``.

    Opening is explicit and can perform source I/O. Resolve only known asset
    identities, not arbitrary caller URLs. The returned context must release its
    stream on exhaustion, early exit and failure. No range/resume is promised.
    """

    def open_asset(
        self, ref: ProviderAssetRef
    ) -> AbstractContextManager[ProviderAssetStream]:
        """Open one source asset or raise ProviderAssetNotFound/ProviderUnavailable."""
        ...

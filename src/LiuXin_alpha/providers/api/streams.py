"""
Optional source byte access, independent of durable Storage ownership.
"""

from contextlib import AbstractContextManager
from dataclasses import dataclass
from typing import Protocol, runtime_checkable

from LiuXin_alpha.providers.api.models import ExternalAssetDescriptor, ProviderAssetRef


class ProviderByteReader(Protocol):
    """
    Read up to a positive byte count; return empty bytes only at EOF.

    Readers need not seek, support concurrent calls or expose a file descriptor.
    Implementations must bound network waits. The enclosing asset context owns
    cleanup, including early exit. Source bytes are not yet verified local assets.

    Example:
        >>> import io
        >>> reader: ProviderByteReader = io.BytesIO(b"hello")
        >>> reader.read(3), reader.read(10), reader.read(10)
        (b'hel', b'lo', b'')
    """

    def read(self, size: int, /) -> bytes:
        """
        Return at most ``size`` bytes, or raise a safe ProviderError.

        A short read is not end of file; only empty bytes are.

        Example:
            >>> chunk = stream.reader.read(65536)  # doctest: +SKIP


        :param size: Positive maximum number of bytes to return.
        :return: Between one and ``size`` bytes, or empty bytes at end of file.
        :raises ProviderError: If the source fails; the message is credential-free.
        """
        ...


@dataclass(frozen=True, slots=True)
class ProviderAssetStream:
    """
    Describe the selected representation and borrow its reader until context exit.

    Size and digests are source assertions. Consumers must reach EOF to establish
    completeness, verify bytes and use their destination's publication contract.
    This value is local only; it cannot be returned over Core's query transport.

    Example:
        >>> with provider.open_asset(ref) as stream:  # doctest: +SKIP
        ...     first = stream.reader.read(65536)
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

    Example:
        >>> isinstance(provider, AssetProviderAPI)  # doctest: +SKIP
        True
    """

    def open_asset(
        self, ref: ProviderAssetRef
    ) -> AbstractContextManager[ProviderAssetStream]:
        """
        Open one source asset or raise ProviderAssetNotFound/ProviderUnavailable.

        Example:
            >>> with provider.open_asset(ProviderAssetRef("gutenberg", "1342/epub")) as stream:  # doctest: +SKIP
            ...     data = stream.reader.read(65536)


        :param ref: Reference to an asset this provider advertised.
        :return: A context manager yielding the stream and releasing it on exit.
        :raises ProviderAssetNotFound: If the asset is unknown or no longer advertised.
        :raises ProviderUnavailable: If the source cannot be read now.
        """
        ...

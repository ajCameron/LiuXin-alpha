"""
Source failures with stable codes, independent of Core and transports.

Each class carries a stable ``code`` that Core reports alongside the message.
Messages cross the transport boundary, so they never contain credentials,
source URLs or other caller-supplied identities. The not-found errors carry the
requested reference as a ``ref`` attribute instead, for local callers and logs.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from LiuXin_alpha.providers.api.models import ProviderAssetRef, ProviderRecordRef


# Todo: This needs to root back to some sort of LiuXin error
#   Review note (2026-12-03): Core, Catalog and storage.api errors are not rooted
#   either (CoreError, CatalogError and StorageError derive from RuntimeError or
#   Exception); only the legacy storage.errors uses LiuXinException. Rooting them
#   together is one decision. Here, ProviderError(LiuXinException, RuntimeError)
#   would keep ``except RuntimeError`` working, and adds LiuXin_alpha.errors to
#   providers.api's import budget (scripts/check_import_footprint.py).
class ProviderError(RuntimeError):
    """
    Report a source operation failure; messages must not contain credentials.

    Example:
        >>> error = ProviderError("Source failed.")
        >>> error.code, str(error)
        ('provider_error', 'Source failed.')
    """

    code = "provider_error"


class ProviderNotFound(ProviderError):
    """
    The configured instance is not registered.

    Example:
        >>> ProviderNotFound("Unknown provider.").code
        'provider_not_found'
    """

    code = "provider_not_found"


class ProviderRecordNotFound(ProviderError):
    """
    The source has no record with the requested identity.

    ``ref`` holds the requested reference when the raiser had one. It is not part
    of the message, which Core forwards to remote clients.

    Example:
        >>> from LiuXin_alpha.providers.api.models import ProviderRecordRef
        >>> ref = ProviderRecordRef("openlibrary", "work", "OL45883W")
        >>> ProviderRecordNotFound("Source record is unavailable.", ref=ref).ref == ref
        True
    """

    code = "provider_record_not_found"

    def __init__(self, *args: object, ref: ProviderRecordRef | None = None) -> None:
        """
        Store the message arguments and the requested record reference.

        Example:
            >>> ProviderRecordNotFound("Record is absent from this snapshot.").ref is None
            True


        :param args: Exception arguments; the first is the credential-free message.
        :param ref: Record reference the caller asked for, or None when unknown.
        :return: None.
        """
        super().__init__(*args)
        self.ref = ref


class ProviderUnsupported(ProviderError):
    """
    The configured instance does not support this operation.

    Example:
        >>> ProviderUnsupported("Search is not supported.").code
        'provider_unsupported'
    """

    code = "provider_unsupported"


class ProviderAssetNotFound(ProviderError):
    """
    The source has no asset with the requested identity.

    ``ref`` holds the requested reference when the raiser had one; the HTTP client,
    which only sees URLs, raises without it. It is not part of the message, which
    Core forwards to remote clients and which must not carry a source locator.

    Example:
        >>> from LiuXin_alpha.providers.api.models import ProviderAssetRef
        >>> ref = ProviderAssetRef("gutenberg", "1342/epub")
        >>> ProviderAssetNotFound("Unknown asset.", ref=ref).ref.external_id
        '1342/epub'
    """

    code = "provider_asset_not_found"

    def __init__(self, *args: object, ref: ProviderAssetRef | None = None) -> None:
        """
        Store the message arguments and the requested asset reference.

        Example:
            >>> ProviderAssetNotFound("Source resource is unavailable.").ref is None
            True


        :param args: Exception arguments; the first is the credential-free message.
        :param ref: Asset reference the caller asked for, or None when unknown.
        :return: None.
        """
        super().__init__(*args)
        self.ref = ref


class ProviderUnavailable(ProviderError):
    """
    The source cannot currently satisfy the request; no retry is implied.

    Example:
        >>> ProviderUnavailable("Source connection or read failed.").code
        'provider_unavailable'
    """

    code = "provider_unavailable"


class ProviderCursorError(ProviderError):
    """
    Continuation belongs to another request, instance or source snapshot.

    Used in cases where the Provider has the concept of a cursor (many of them).

    Example:
        >>> ProviderCursorError("Cursor belongs to another request.").code
        'provider_cursor_invalid'
    """

    code = "provider_cursor_invalid"


class ProviderContractError(ProviderError):
    """
    An implementation returned data inconsistent with its advertised contract.

    Example:
        >>> ProviderContractError("Provider returned an invalid page.").code
        'provider_contract_error'
    """

    code = "provider_contract_error"

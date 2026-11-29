"""Source failures with stable codes, independent of Core and transports."""


class ProviderError(RuntimeError):
    """Report a source operation failure; messages must not contain credentials."""

    code = "provider_error"


class ProviderNotFound(ProviderError):
    """The configured instance is not registered."""

    code = "provider_not_found"


class ProviderRecordNotFound(ProviderError):
    """The source has no record with the requested identity."""

    code = "provider_record_not_found"


class ProviderUnsupported(ProviderError):
    """The configured instance does not support this operation."""

    code = "provider_unsupported"


class ProviderAssetNotFound(ProviderError):
    """The source has no asset with the requested identity."""

    code = "provider_asset_not_found"


class ProviderUnavailable(ProviderError):
    """The source cannot currently satisfy the request; no retry is implied."""

    code = "provider_unavailable"


class ProviderCursorError(ProviderError):
    """Continuation belongs to another request, instance or source snapshot."""

    code = "provider_cursor_invalid"


class ProviderContractError(ProviderError):
    """An implementation returned data inconsistent with its advertised contract."""

    code = "provider_contract_error"

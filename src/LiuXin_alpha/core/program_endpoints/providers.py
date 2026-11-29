"""Declare Provider browsing, with explicit authority for source I/O."""

from LiuXin_alpha.core.program_endpoints.common import ProgramEndpointRegistrar, field
from LiuXin_alpha.core.program_endpoints.handlers import ProviderHandlers


def install_queries(api: ProviderHandlers, runtime: ProgramEndpointRegistrar) -> None:
    """Register passive descriptions and bounded source operations without probing."""
    provider = field("provider_id", required=True, field_type="string")
    ref = field(
        "ref",
        required=True,
        field_type="object",
        description="provider_id, kind and exact external_id.",
    )
    paging = (
        field(
            "cursor",
            field_type="object",
            description="Unmodified next_cursor from the previous page.",
        ),
        field(
            "limit",
            field_type="integer",
            description="Page size from 1 to 1000; default 100.",
        ),
    )
    declarations = (
        ("list", (), "List configured source instances without probing.", ("admin",)),
        (
            "describe",
            (provider,),
            "Describe one configured source without probing.",
            ("admin",),
        ),
        (
            "get_record",
            (ref,),
            "Retrieve one source entity by exact identity.",
            ("execute",),
        ),
        (
            "search",
            (provider, field("query", required=True, field_type="string"), *paging),
            "Search foreign records without importing them.",
            ("execute",),
        ),
        (
            "lookup",
            (
                provider,
                field("identifier", required=True, field_type="object"),
                *paging,
            ),
            "Look up an external namespace/value identifier.",
            ("execute",),
        ),
        (
            "enumerate",
            (provider, *paging),
            "Traverse a source snapshot with bounded pages.",
            ("execute",),
        ),
        (
            "assets",
            (ref, *paging),
            "List unverified asset advertisements without acquiring bytes.",
            ("execute",),
        ),
    )
    for name, fields, summary, authority in declarations:
        runtime.register_query_handler(
            f"providers.{name}",
            api.providers_query,
            summary=summary,
            payload_fields=fields,
            tags=("providers", "read"),
            remote_capabilities=authority,
        )

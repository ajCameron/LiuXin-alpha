"""Declare Provider browsing and promotion, with explicit authority for source I/O."""

from typing import TYPE_CHECKING

from LiuXin_alpha.core.program_endpoints.common import ProgramEndpointRegistrar, field
from LiuXin_alpha.core.program_endpoints.handlers import ProviderHandlers

if TYPE_CHECKING:
    from LiuXin_alpha.core.runtime import CoreRuntime


def _managed_sources(runtime: CoreRuntime) -> str | None:
    from pathlib import Path

    directory = getattr(runtime, "provider_sources_directory", None)
    if not directory or not Path(directory).is_dir():
        return "Managed provider sources are not configured."
    if getattr(runtime, "_durable_jobs", None) is None:
        return "Provider workflows require the durable jobs ledger."
    return None


def install_commands(api: ProviderHandlers, runtime: ProgramEndpointRegistrar) -> None:
    """Expose configured source workflows through existing Core command recovery."""
    runtime.register_command_handler(
        "providers.acquire.start",
        api.providers_start,
        summary="Acquire one selected source asset into an existing Store.",
        payload_fields=(
            field("ref", required=True, field_type="object"),
            field("store_uuid", required=True, field_type="string"),
            field("destination_key", required=True, field_type="string"),
            field("expected_revision", field_type="string|null"),
            field("max_bytes", field_type="integer"),
        ),
        tags=("providers", "jobs", "write"),
        remote_capabilities=("execute",),
        capability_check=_managed_sources,
    )
    runtime.register_command_handler(
        "providers.refresh.start",
        api.providers_start,
        summary="Refresh a configured local source snapshot.",
        payload_fields=(field("provider_id", required=True, field_type="string"),),
        tags=("providers", "jobs", "write"),
        remote_capabilities=("admin", "execute"),
        capability_check=_managed_sources,
    )
    runtime.register_command_handler(
        "providers.promote",
        api.providers_promote,
        summary="Create the Work and Expression one source record describes, once.",
        description=(
            "Reads the record, then writes a Work, its primary Expression, author "
            "credits and description in one transaction, remembering the record. "
            "Promoting the same record again returns the earlier Work."
        ),
        payload_fields=(
            field(
                "ref",
                required=True,
                field_type="object",
                description="provider_id, kind and exact external_id.",
            ),
            field(
                "expected_revision",
                field_type="string|null",
                description="Refuse the record if its revision differs from this one.",
            ),
        ),
        tags=("providers", "metadata", "write"),
        remote_capabilities=("write", "execute"),
    )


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
            "browse",
            (provider, field("ref", field_type="object|null"), *paging),
            "Browse a source collection without crawling or acquiring files.",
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
    runtime.register_query_handler(
        "providers.promote.preview",
        api.providers_promote_preview,
        summary="Say what promoting one source record would create, without writing.",
        payload_fields=(ref,),
        tags=("providers", "metadata", "read"),
        remote_capabilities=("read", "execute"),
    )

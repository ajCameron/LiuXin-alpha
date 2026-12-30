"""
Declare Core routes for browsing Works and categories and for acquiring their files.

Each registration binds a route name to its handler with a summary, payload
fields, tags and the capability a remote caller needs (see ``common``). Nothing
runs at registration; the handlers live in ``program_services.browse`` and
``program_services.acquisition``.
"""

from __future__ import annotations

from LiuXin_alpha.core.program_endpoints.common import (
    ProgramEndpointRegistrar,
    field,
)
from LiuXin_alpha.core.program_endpoints.handlers import BrowseHandlers


def install_queries(api: BrowseHandlers, runtime: ProgramEndpointRegistrar) -> None:
    """
    Install the browse and acquisition read routes.

    Example:
        >>> from unittest.mock import Mock
        >>> registrar = Mock()
        >>> install_queries(Mock(), registrar)
        >>> registrar.register_query_handler.call_count
        9


    :param api: Facade supplying the browse and acquisition query handlers bound below.
    :param runtime: Registrar receiving these 9 query routes with their summaries, fields, tags and remote capabilities.
    :return: None once every query is registered; an error leaves earlier registrations in place.
    """

    query = runtime.register_query_handler

    query(
        "browse.categories",
        api.browse_categories,
        summary="List display-neutral top-level library browse categories.",
        payload_fields=(field("category", field_type="string"),),
        tags=("browse", "catalog", "read"),
        remote_capabilities=("read",),
        by_reader="pages",
    )
    query(
        "browse.category.items",
        api.browse_category_items,
        summary="List entities within one browse category.",
        payload_fields=(
            field("category", required=True, field_type="string"),
            field("limit", field_type="integer"),
            field("offset", field_type="integer"),
            field("sort", field_type="string"),
            field("ascending", field_type="boolean"),
        ),
        tags=("browse", "catalog", "read"),
        remote_capabilities=("read",),
        by_reader="pages",
    )
    query(
        "browse.works",
        api.browse_works,
        summary="Page works by category entity, search text, and sort order.",
        payload_fields=(
            field("category", field_type="string"),
            field("category_id", field_type="integer"),
            field("text", field_type="string"),
            field("limit", field_type="integer"),
            field("offset", field_type="integer"),
            field("sort", field_type="string"),
            field("ascending", field_type="boolean"),
        ),
        tags=("browse", "catalog", "read"),
        remote_capabilities=("read",),
        by_reader="pages",
    )
    query(
        "browse.work",
        api.browse_work,
        summary="Return one work projection with related entities and formats.",
        payload_fields=(field("work_id", required=True, field_type="integer"),),
        tags=("browse", "catalog", "acquisition", "read"),
        remote_capabilities=("read",),
        by_reader="pages",
    )
    query(
        "acquisition.formats",
        api.acquisition_formats,
        summary="List downloadable legacy files and managed replicas for one work.",
        payload_fields=(field("work_id", required=True, field_type="integer"),),
        tags=("acquisition", "storage", "read"),
        remote_capabilities=("read",),
    )
    query(
        "acquisition.resolve",
        api.acquisition_resolve,
        summary="Resolve one acquisition resource to Core delivery or redirect.",
        payload_fields=(
            field("kind", required=True, field_type="string"),
            field("id", required=True, field_type="integer"),
        ),
        tags=("acquisition", "storage", "read"),
        remote_capabilities=("read",),
    )
    query(
        "acquisition.read",
        api.acquisition_read,
        summary="Read one Core-accessible acquisition resource.",
        payload_fields=(
            field("kind", required=True, field_type="string"),
            field("id", required=True, field_type="integer"),
        ),
        tags=("acquisition", "storage", "read"),
        remote_capabilities=("read",),
    )
    query(
        "acquisition.read-range",
        api.acquisition_read_range,
        summary="Read at most one MiB with an optional resource version precondition.",
        payload_fields=(
            field("kind", required=True, field_type="string"),
            field("id", required=True, field_type="integer"),
            field("offset", field_type="integer"),
            field("length", field_type="integer"),
            field("if_version", field_type="string"),
        ),
        tags=("acquisition", "storage", "read"),
        remote_capabilities=("read",),
    )
    query(
        "acquisition.cover",
        api.acquisition_cover,
        summary="Return cover candidates for one work.",
        payload_fields=(field("work_id", required=True, field_type="integer"),),
        tags=("acquisition", "images", "read"),
        remote_capabilities=("read",),
    )

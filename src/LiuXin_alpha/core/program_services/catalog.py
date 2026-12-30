"""
Adapt Core field discovery, WEMI adjacency, identifiers, Agent names/links, and search to Catalog services.

Repositories retain level validation and semantic mutation policy. Write receipts
are projected and reconciled after repository calls without an adapter transaction.
Global search is a bounded materialized scan. Required table-read failures propagate;
it does not provide an indexed search or an authorization boundary.
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import TYPE_CHECKING, Any, cast

from LiuXin_alpha.core.errors import CoreDispatchError
from LiuXin_alpha.core.execution_bounds import SCAN_ROWS, bounded_table_rows
from LiuXin_alpha.core.payloads import boolean
from LiuXin_alpha.core.program_services.browse_pages import BrowsePage, find_text
from LiuXin_alpha.core.program_services.payloads import (
    _agent_role,
    _callable,
    _flatten_text,
    _optional_int,
    _payload,
    _required_int,
    _required_text,
    _text_list,
    plain,
)

if TYPE_CHECKING:
    from LiuXin_alpha.catalog.api.common import WemiLevel
    from LiuXin_alpha.core.commands import CoreCommand
    from LiuXin_alpha.core.queries import CoreQuery
    from LiuXin_alpha.core.runtime import CoreRuntime


def catalog_inherited_tags(runtime: CoreRuntime, query: CoreQuery) -> dict[str, Any]:
    """Inspect bounded WEMI tag contributions without installation or repair.

    :param runtime: Runtime supplying Catalog's read-only inherited-tag owner.
    :param query: Query with level, entity_id and optional max_rows (default 10000).
    :return: Distinct tags with all attributed source identities and WEMI paths.
    :raises CoreDispatchError: For invalid fields or an incomplete bounded scan.
    """
    from LiuXin_alpha.catalog.inspection import InspectionLimitExceeded

    payload = _payload(query)
    try:
        return runtime.catalog.retrieval.inherited.tags(
            level=_required_text(payload, "level").lower(),
            entity_id=payload.get("entity_id"),
            max_rows=payload.get("max_rows", 10000),
        )
    except InspectionLimitExceeded as error:
        raise CoreDispatchError(str(error), code="scan_limit_exceeded") from error
    except (ValueError, TypeError) as error:
        raise CoreDispatchError(str(error), code="invalid_payload") from error


def catalog_repair_merge(runtime: CoreRuntime, command: CoreCommand) -> dict[str, Any]:
    """Preview/apply the Catalog merge owner with explicit conflict decisions.

    :param runtime: Runtime supplying Catalog repairs and cache reconciliation.
    :param command: Merge request with repository, source_id, target_id, optional
        scalar/relationship resolutions, max_rows, dry_run and expected_state.
    :return: The complete preview, or the committed repair receipt after cache
        reconciliation. Domain validation and post-commit cache errors propagate.
    """
    payload = dict(_payload(command))
    result = runtime.catalog.mutations.repairs.merge(**payload)
    return runtime.services.reconcile(result) if result["merged"] else result


def catalog_repair_cleanup(
    runtime: CoreRuntime, command: CoreCommand
) -> dict[str, Any]:
    """Preview/apply explicitly selected disposal and preservation decisions.

    :param runtime: Runtime supplying Catalog repairs and cache reconciliation.
    :param command: Request with repository, candidates and optional max_rows,
        dry_run and expected_state. Each candidate supplies a decision and reason.
    :return: The complete preview, or the committed disposal receipt after cache
        reconciliation. Domain validation and post-commit cache errors propagate.
    """
    payload = dict(_payload(command))
    result = runtime.catalog.mutations.repairs.cleanup(**payload)
    return runtime.services.reconcile(result) if result["deleted"] else result


def catalog_repair_receipt(runtime: CoreRuntime, query: CoreQuery) -> dict[str, Any]:
    """Read a durable Catalog repair receipt without installing audit storage.

    :param runtime: Runtime supplying the Catalog database and read-only snapshot.
    :param query: Query with the nonempty receipt_id returned by an applied repair.
    :return: The requested identity and its stored receipt, or None when absent.
    """
    identity = _required_text(_payload(query), "receipt_id")
    with runtime.catalog.db.macros.read_transaction():
        receipt = runtime.catalog.db.macros.get_catalog_repair_receipt(identity)
    return {"receipt_id": identity, "receipt": receipt}


def catalog_fields_list(
    runtime: CoreRuntime,
    query: CoreQuery,
) -> dict[str, Any]:
    """
    Enumerate one field-metadata family and project each key's metadata in provider order.

    Kind is stripped/lowercased, with falsey input selecting all. include_composites
    must be a boolean but is used only for custom fields. Keys are not deduplicated or
    sorted by this adapter, and no per-key lookup failures are suppressed.

    Example:
        >>> fields = catalog_fields_list(runtime, query)  # doctest: +SKIP


    :param runtime: Runtime exposing the shared field_metadata service.
    :param query: Query with kind (all, sortable, displayable, standard, custom, searchable) and optional include_composites=True.
    :return: Normalized kind, ordered key/projected-metadata records, and their count.
    :raises CoreDispatchError: If the normalized kind is not supported.
    """
    payload = _payload(query)
    metadata = runtime.services.field_metadata
    kind = str(payload.get("kind") or "all").strip().lower()
    include_composites = boolean(payload, "include_composites", True)
    if kind == "sortable":
        keys = metadata.sortable_field_keys()
    elif kind == "displayable":
        keys = metadata.displayable_field_keys()
    elif kind == "standard":
        keys = metadata.standard_field_keys()
    elif kind == "custom":
        keys = metadata.custom_field_keys(include_composites=include_composites)
    elif kind == "searchable":
        keys = metadata.searchable_fields()
    elif kind == "all":
        keys = metadata.all_field_keys()
    else:
        raise CoreDispatchError(
            "`kind` must be all, sortable, displayable, standard, custom, or searchable."
        )
    fields = [{"key": str(key), "metadata": plain(metadata.get(key))} for key in keys]
    return {"kind": kind, "fields": fields, "count": len(fields)}


def catalog_fields_get(
    runtime: CoreRuntime,
    query: CoreQuery,
) -> dict[str, Any]:
    """
    Look up one required field key, distinguishing None from falsey-but-present metadata.

    Example:
        >>> field = catalog_fields_get(runtime, query)  # doctest: +SKIP


    :param runtime: Runtime supplying field_metadata.get.
    :param query: Query containing a required stripped key.
    :return: Key, exists based solely on non-None metadata, and its plain projection.
    """
    key = _required_text(_payload(query), "key")
    metadata = runtime.services.field_metadata
    value = metadata.get(key)
    return {
        "key": key,
        "exists": value is not None,
        "metadata": plain(value),
    }


def catalog_hierarchy_list(
    runtime: CoreRuntime,
    query: CoreQuery,
) -> dict[str, Any]:
    """
    Retrieve parent or child WEMI adjacency and project the returned entities without paging.

    Level and direction are lowercased; falsey direction selects children. Any
    ValueError from the chosen operation is wrapped as unavailable adjacency,
    including an internal ValueError unrelated to level selection. Other failures
    propagate. Returned labels come from the adjacency object, not the raw request.

    Example:
        >>> adjacency = catalog_hierarchy_list(runtime, query)  # doctest: +SKIP


    :param runtime: Runtime whose Catalog supplies hierarchy.parents and hierarchy.children.
    :param query: Query with level, entity_id, and optional children/parents direction.
    :return: Adjacency labels, related result_level, and projected entities in retriever order.
    :raises CoreDispatchError: For invalid request fields/direction or a ValueError during adjacency retrieval.
    """
    payload = _payload(query)
    level = _required_text(payload, "level").lower()
    entity_id = _required_int(payload, "entity_id")
    direction = str(payload.get("direction") or "children").strip().lower()
    if direction == "children":
        operation = runtime.catalog.retrieval.hierarchy.children
    elif direction == "parents":
        operation = runtime.catalog.retrieval.hierarchy.parents
    else:
        raise CoreDispatchError("`direction` must be `children` or `parents`.")
    try:
        # Catalog rejects other levels with the ValueError handled below.
        adjacency = operation(level=cast("WemiLevel", level), entity_id=entity_id)
    except ValueError as error:
        raise CoreDispatchError(
            f"No {direction} WEMI adjacency exists for level {level!r}."
        ) from error
    return {
        "level": adjacency.level,
        "entity_id": adjacency.entity_id,
        "direction": adjacency.direction,
        "result_level": adjacency.related_level,
        "entities": [plain(item) for item in adjacency.entities],
    }


def catalog_identifiers_list(
    runtime: CoreRuntime,
    query: CoreQuery,
) -> dict[str, Any]:
    """
    List identifiers for an Agent or WEMI entity through the corresponding repository capability.

    Lowercased agent selects list_for_agent; every other level is passed to
    list_for_wemi for repository validation. No adapter sorting, paging, or primary
    selection is applied.

    Example:
        >>> identifiers = catalog_identifiers_list(runtime, query)  # doctest: +SKIP


    :param runtime: Runtime exposing Catalog identifier repository capabilities.
    :param query: Query containing level and required integer entity_id.
    :return: Normalized requested level/ID, projected identifier list, and list count.
    """
    payload = _payload(query)
    level = _required_text(payload, "level").lower()
    entity_id = _required_int(payload, "entity_id")
    identifiers = runtime.catalog.repositories.identifiers
    if level == "agent":
        method = _callable(
            identifiers,
            "list_for_agent",
            area="Catalog identifiers",
        )
        rows = method(entity_id)
    else:
        method = _callable(
            identifiers,
            "list_for_wemi",
            area="Catalog identifiers",
        )
        rows = method(level=level, entity_id=entity_id)
    values = [plain(item) for item in rows]
    return {
        "level": level,
        "entity_id": entity_id,
        "identifiers": values,
        "count": len(values),
    }


def catalog_identifiers_primary_values(
    runtime: CoreRuntime,
    query: CoreQuery,
) -> dict[str, Any]:
    """
    Retrieve repository-selected primary identifier values for one WEMI entity.

    This path has no Agent-specific branch or capability wrapper. Identifier
    values are shallow-copied with dict, not recursively plain-projected here.

    Example:
        >>> identifiers = catalog_identifiers_primary_values(runtime, query)  # doctest: +SKIP


    :param runtime: Runtime whose identifier repository implements primary_values_for_wemi.
    :param query: Query containing required level text and integer entity_id.
    :return: Lowercased level/ID, identifier dictionary, and length of the original result.
    """
    payload = _payload(query)
    level = _required_text(payload, "level").lower()
    entity_id = _required_int(payload, "entity_id")
    values = runtime.catalog.repositories.identifiers.primary_values_for_wemi(
        level=cast("WemiLevel", level),  # Catalog validates the level.
        entity_id=entity_id,
    )
    return {
        "level": level,
        "entity_id": entity_id,
        "identifiers": dict(values),
        "count": len(values),
    }


def catalog_agents_list(
    runtime: CoreRuntime,
    query: CoreQuery,
) -> dict[str, Any]:
    """
    List WEMI-linked Agents and optionally retain only projected links matching a normalized role.

    Filtering requires a non-None, nonblank stringified role; otherwise all projected
    rows remain. Filtered entries must be Mappings with a Mapping _catalog_link
    whose type exactly equals the normalized role code. Missing link metadata is
    excluded, not inferred from Agent attributes. The response echoes raw role text.

    Example:
        >>> agents = catalog_agents_list(runtime, query)  # doctest: +SKIP


    :param runtime: Runtime providing the Agents repository's list_for_wemi capability.
    :param query: Query with level, entity_id, and optional role name/code.
    :return: Normalized level/ID, original role text or None, filtered projected Agents, and count.
    """
    payload = _payload(query)
    level = _required_text(payload, "level").lower()
    entity_id = _required_int(payload, "entity_id")
    role = payload.get("role")
    method = _callable(
        runtime.catalog.repositories.agents,
        "list_for_wemi",
        area="Catalog Agents",
    )
    rows = method(level=level, entity_id=entity_id)
    values = [plain(item) for item in rows]
    if role is not None and str(role).strip():
        role_token = _agent_role(role)
        matching: list[Any] = []
        for item in values:
            if not isinstance(item, Mapping):
                continue
            catalog_link = item.get("_catalog_link")
            if not isinstance(catalog_link, Mapping):
                continue
            if str(catalog_link.get("type") or "") == role_token:
                matching.append(item)
        values = matching
    return {
        "level": level,
        "entity_id": entity_id,
        "role": None if role is None else str(role),
        "agents": values,
        "count": len(values),
    }


# Where people write things, in the order in which matches are listed. Tables which LiuXin
# keeps for itself, its lists of types and languages, and links aren't here. They can still be
# asked for by name.
SEARCHED_TABLES = (
    "works",
    "agents",
    "human_agents",
    "org_agents",
    "series",
    "tags",
    "genres",
    "subjects",
    "labels",
    "expressions",
    "manifestations",
    "items",
    "entity_identifiers",
    "item_identifiers",
    "notes",
    "comments",
    "synopses",
    "annotations",
    "digital_assets",
    "files",
)


def _tables_to_search(source: Any) -> list[str]:
    """
    Choose the tables to search when nobody has said.

    Example:
        >>> from types import SimpleNamespace
        >>> _tables_to_search(SimpleNamespace(get_tables=lambda _force: ["tags", "preferences"]))
        ['tags']


    :param source: The read source, which may lack some of them.
    :return: Those of ``SEARCHED_TABLES`` which it has.
    """
    known = {str(name) for name in source.get_tables(False)}
    return [name for name in SEARCHED_TABLES if name in known]


def search_global(runtime: CoreRuntime, query: CoreQuery) -> dict[str, Any]:
    """
    Find rows which contain a text anywhere, and page through them table by table.

    A nonempty tables list is searched in the requested order; otherwise
    ``SEARCHED_TABLES`` is. The whole text is one substring rather than split terms, and
    case doesn't matter. Values are looked at, not column names.

    A table of the catalogue may have any size. A view, or a read source of the client's
    own, is read whole and at most 10,000 rows of all such relations together. Read errors
    propagate without returning a partial success. Zero limit still counts. Limit defaults
    to 100 and is capped at 1000; bounds are nonnegative, with explicit None reaching
    assertions.

    Example:
        >>> results = search_global(runtime, query)  # doctest: +SKIP


    :param runtime: Runtime whose selected read_source enumerates tables and rows.
    :param query: Query with required text and optional tables, offset, and limit.
    :return: Text, searched table names, page items, observed total, bounds, and has_more.
    """
    payload = _payload(query)
    text = _required_text(payload, "text")
    needle = text.casefold()
    source = runtime.read_source
    tables = _text_list(payload, "tables") or _tables_to_search(source)
    offset = _optional_int(payload, "offset", default=0, minimum=0)
    limit = _optional_int(payload, "limit", default=100, minimum=0)
    assert offset is not None and limit is not None
    limit = min(limit, 1000)
    items: list[dict[str, Any]] = []
    total = 0
    remaining = SCAN_ROWS
    for table in tables:
        # What is left of the page after the tables before this one.
        skipped, wanted = max(offset - total, 0), limit - len(items)
        page = find_text(runtime, table, needle, limit=wanted, offset=skipped)
        if page is None:
            rows = bounded_table_rows(source, table, maximum=remaining)
            remaining -= len(rows)
            matches = [
                rendered
                for rendered in map(plain, rows)
                if needle in _flatten_text(rendered)
            ]
            page = BrowsePage(matches[skipped : skipped + wanted], len(matches))
        items += ({"table": table, "row": plain(row)} for row in page.rows)
        total += page.total
    return {
        "text": text,
        "tables": tables,
        "items": items,
        "total": total,
        "offset": offset,
        "limit": limit,
        "has_more": offset + len(items) < total,
    }


def catalog_identifiers_replace(
    runtime: CoreRuntime,
    command: CoreCommand,
) -> dict[str, Any]:
    """
    Replace WEMI identifiers using the repository's own input policy, then project and reconcile.

    The identifiers key must exist, but its value is passed unchanged, including
    None. updated=True records a returned repository call rather than a readback
    comparison; projection/reconciliation can fail after the mutation.

    Example:
        >>> receipt = catalog_identifiers_replace(runtime, command)  # doctest: +SKIP


    :param runtime: Runtime providing replace_for_wemi and read-side reconciliation.
    :param command: Command with level, entity_id, and required identifiers value.
    :return: Reconciled lowercased level/ID, projected repository result, and updated=True.
    :raises CoreDispatchError: If the required payload/capability is unavailable.
    """
    payload = _payload(command)
    level = _required_text(payload, "level").lower()
    entity_id = _required_int(payload, "entity_id")
    if "identifiers" not in payload:
        raise CoreDispatchError("`identifiers` is required.")
    method = _callable(
        runtime.catalog.repositories.identifiers,
        "replace_for_wemi",
        area="Catalog identifiers",
    )
    result = method(
        level=level,
        entity_id=entity_id,
        identifiers=payload["identifiers"],
    )
    return runtime.services.reconcile(
        {
            "level": level,
            "entity_id": entity_id,
            "identifiers": plain(result),
            "updated": True,
        }
    )


def catalog_agent_rename(runtime: CoreRuntime, command: CoreCommand) -> dict[str, Any]:
    """Preview or apply Catalog's atomic Agent rename and sort policy.

    Core defaults to a preview. Catalog validates the name, sort policy and
    strict dry_run boolean. Only an applied change reconciles read-side caches.

    :param runtime: Runtime supplying Catalog Agent mutations and cache reconciliation.
    :param command: Request with agent_id, name and optional sort_mode, sort_name,
        person_sort_method and dry_run (default True).
    :return: The validated rename preview or applied result, reconciled only if updated.
    """
    payload = _payload(command)
    # Catalog validates the raw ID and name, so they pass through unchecked.
    result = runtime.catalog.repositories.agents.rename(
        payload.get("agent_id"),  # pyright: ignore[reportArgumentType]
        payload.get("name"),  # pyright: ignore[reportArgumentType]
        sort_mode=payload.get("sort_mode", "preserve"),
        sort_name=payload.get("sort_name"),
        person_sort_method=payload.get("person_sort_method", "comma"),
        dry_run=payload.get("dry_run", True),
    )
    return (
        runtime.services.reconcile(dict(result)) if result["updated"] else dict(result)
    )


def catalog_agent_sort_repair(
    runtime: CoreRuntime, command: CoreCommand
) -> dict[str, Any]:
    """Preview or atomically repair an explicit bounded set of Agent sorts.

    Preserve supplied ID types for Catalog validation and default to a preview.
    Only successful changes trigger the existing cache reconciliation boundary.

    :param runtime: Runtime supplying Catalog Agent mutations and cache reconciliation.
    :param command: Request with agent_ids and optional sort_mode, person_sort_method
        and dry_run (default True). Catalog owns ID and batch-bound validation.
    :return: The sort preview or applied result, reconciled only when rows were updated.
    """
    payload = _payload(command)
    result = runtime.catalog.repositories.agents.repair_sort_names(
        payload.get("agent_ids"),  # pyright: ignore[reportArgumentType]
        sort_mode=payload.get("sort_mode", "preserve"),
        person_sort_method=payload.get("person_sort_method", "comma"),
        dry_run=payload.get("dry_run", True),
    )
    return (
        runtime.services.reconcile(dict(result)) if result["updated"] else dict(result)
    )


def catalog_agent_link(
    runtime: CoreRuntime,
    command: CoreCommand,
) -> dict[str, Any]:
    """
    Link an Agent to a WEMI entity using normalized role and optional priority, then reconcile.

    Falsey roles select author/aut; known role names map to relator codes. Priority
    is omitted for missing/None values, otherwise uses required integer conversion
    without a range check here. Repository policy owns level, role, and link validity.
    linked=True follows returned delegation, before any independent link readback.

    Example:
        >>> receipt = catalog_agent_link(runtime, command)  # doctest: +SKIP


    :param runtime: Runtime supplying Agents.link_to_wemi and service reconciliation.
    :param command: Command with agent_id, level, entity_id, and optional role/priority.
    :return: Reconciled Agent/entity IDs, normalized level, projected link result, and linked=True.
    """
    payload = _payload(command)
    agent_id = _required_int(payload, "agent_id")
    level = _required_text(payload, "level").lower()
    entity_id = _required_int(payload, "entity_id")
    method = _callable(
        runtime.catalog.repositories.agents,
        "link_to_wemi",
        area="Catalog Agents",
    )
    kwargs: dict[str, Any] = {}
    kwargs["role"] = _agent_role(payload.get("role"))
    if payload.get("priority") is not None:
        kwargs["priority"] = _required_int(payload, "priority")
    result = method(
        agent_id=agent_id,
        level=level,
        entity_id=entity_id,
        **kwargs,
    )
    return runtime.services.reconcile(
        {
            "agent_id": agent_id,
            "level": level,
            "entity_id": entity_id,
            "link": plain(result),
            "linked": True,
        }
    )

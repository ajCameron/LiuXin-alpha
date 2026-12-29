"""
Create agents, link WEMI stacks, attach metadata and write fields for Core.

Writes go through Catalog repositories or the configured field writer, then
reconcile Core's caches before returning a receipt; a reconciliation failure
can follow an applied write. Request shapes are declared by the
``catalog_entities`` endpoint provider.
"""

# pyright: reportImportCycles=false

from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import TYPE_CHECKING, Any

from LiuXin_alpha.catalog.api.common import CatalogNotFoundError
from LiuXin_alpha.core.errors import CoreDispatchError
from LiuXin_alpha.core.payloads import boolean, integer_value, optional_int
from LiuXin_alpha.core.payloads import required_int as _required_int
from LiuXin_alpha.core.payloads import required_text as _required_text
from LiuXin_alpha.core.payloads import wemi_level as _wemi_level
from LiuXin_alpha.core.program_services.payloads import _mapping, _payload

if TYPE_CHECKING:
    from LiuXin_alpha.core.commands import CoreCommand
    from LiuXin_alpha.core.runtime import CoreRuntime


# Todo: This should not be a matter for an API - in general API code and appliance code is very mixed
def _array(
    payload: Mapping[str, Any],
    name: str,
) -> tuple[Any, ...]:
    """
    Copy a non-string Sequence request field to a tuple, using an empty tuple when absent.

    Explicit None, sets, and generators are rejected; bytearray remains a
    Sequence and is not excluded by the str/bytes check. Elements are not validated.

    Example:
        >>> _array({"notes": ["first", "second"]}, "notes")
        ('first', 'second')


    :param payload: Request mapping containing the optional array field.
    :param name: Exact field key used for lookup and validation errors.
    :return: Tuple retaining element identities and input order.
    :raises CoreDispatchError: If the present value is not a non-str/non-bytes Sequence.
    """
    raw = payload.get(name, ())
    if not isinstance(raw, Sequence) or isinstance(raw, (str, bytes)):
        raise CoreDispatchError(f"`{name}` must be an array.")
    return tuple(raw)


def catalog_agent_create_person(
    runtime: CoreRuntime,
    command: CoreCommand,
) -> dict[str, Any]:
    """
    Create a Person Agent with optional details, identifiers, languages, and notes, then reconcile.

    Data and identifier entries must be Mappings; details may also be None.
    Optional arrays default empty but reject explicit None. Language IDs use
    plain int conversion, accepting bool unlike ordinary request ID helpers.
    Notes are passed through without element validation. Required Agent readback
    and reconciliation follow the repository call outside any adapter transaction.

    Example:
        >>> receipt = catalog_agent_create_person(runtime, command)  # doctest: +SKIP


    :param runtime: Runtime supplying the Agent repository and reconciliation services.
    :param command: Command with data and optional details, identifiers, language_ids, and notes.
    :return: Reconciled receipt with integer agent_id, required Agent readback, and kind="person".
    """
    payload = _payload(command)
    details = payload.get("details")
    if details is not None and not isinstance(details, Mapping):
        raise CoreDispatchError("`details` must be an object or null.")
    identifiers = _array(payload, "identifiers")
    if any(not isinstance(value, Mapping) for value in identifiers):
        raise CoreDispatchError("Every `identifiers` entry must be an object.")
    agent_id = runtime.services.catalog.repositories.agents.create_person(
        _mapping(payload, "data"),
        details=None if details is None else dict(details),
        identifiers=tuple(dict(value) for value in identifiers),
        language_ids=tuple(
            integer_value(value, "language_ids")
            for value in _array(payload, "language_ids")
        ),
        notes=_array(payload, "notes"),
    )
    return runtime.services.reconcile(
        {
            "agent_id": int(agent_id),
            "agent": runtime.services.catalog.repositories.agents.require(agent_id),
            "kind": "person",
        },
    )


def catalog_agent_create_organisation(
    runtime: CoreRuntime,
    command: CoreCommand,
) -> dict[str, Any]:
    """
    Create an Organisation Agent and optional parent relation, then read back and reconcile.

    Mapping/array handling matches Person creation, with additional synopses.
    Parent ID may be None; otherwise it rejects bool and uses int conversion.
    relation_type defaults to "imprint_of" but explicit None becomes "None";
    relation_note is None or unstripped text. Language IDs use plain int, while
    note/synopsis entries remain unvalidated by this adapter.

    Example:
        >>> receipt = catalog_agent_create_organisation(runtime, command)  # doctest: +SKIP


    :param runtime: Runtime providing Agent creation, required readback, and reconciliation.
    :param command: Command with data and optional details, parent_id, relation_type, relation_note, identifiers, language_ids, notes, and synopses.
    :return: Reconciled receipt with agent_id, Agent readback, and kind="organisation"; later failures do not roll back creation here.
    """
    payload = _payload(command)
    details = payload.get("details")
    if details is not None and not isinstance(details, Mapping):
        raise CoreDispatchError("`details` must be an object or null.")
    identifiers = _array(payload, "identifiers")
    if any(not isinstance(value, Mapping) for value in identifiers):
        raise CoreDispatchError("Every `identifiers` entry must be an object.")
    agent_id = runtime.services.catalog.repositories.agents.create_organisation(
        _mapping(payload, "data"),
        details=None if details is None else dict(details),
        parent_id=(
            None
            if payload.get("parent_id") is None
            else _required_int(payload, "parent_id")
        ),
        relation_type=str(payload.get("relation_type", "imprint_of")),
        relation_note=(
            None
            if payload.get("relation_note") is None
            else str(payload.get("relation_note"))
        ),
        identifiers=tuple(dict(value) for value in identifiers),
        language_ids=tuple(
            integer_value(value, "language_ids")
            for value in _array(payload, "language_ids")
        ),
        notes=_array(payload, "notes"),
        synopses=_array(payload, "synopses"),
    )
    return runtime.services.reconcile(
        {
            "agent_id": int(agent_id),
            "agent": runtime.services.catalog.repositories.agents.require(agent_id),
            "kind": "organisation",
        },
    )


def catalog_wemi_create(
    runtime: CoreRuntime,
    command: CoreCommand,
) -> dict[str, Any]:
    """
    Delegate creation of a WEMI stack to the semantic writer and reconcile its assigned IDs.

    Work, Expression, and Manifestation mappings are required even when work_id
    selects an existing Work. Items default empty and must be a non-string
    Sequence of Mappings. Origin is None or unstripped text. The writer owns
    atomicity; converting its returned IDs and reconciling happen afterwards.

    Example:
        >>> receipt = catalog_wemi_create(runtime, command)  # doctest: +SKIP


    :param runtime: Runtime exposing the Catalog's semantic WEMI writer.
    :param command: Command with work, expression, manifestation, optional items, origin, and work_id.
    :return: Reconciled integer work_id/expression_id/manifestation_id and list of integer item_ids.
    """
    payload = _payload(command)
    raw_items = payload.get("items", ())
    if not isinstance(raw_items, Sequence) or isinstance(
        raw_items,
        (str, bytes),
    ):
        raise CoreDispatchError("`items` must be an array.")
    if any(not isinstance(item, Mapping) for item in raw_items):
        raise CoreDispatchError("Every `items` entry must be an object.")
    created = runtime.services.catalog.mutations.writer.create_wemi_stack(
        work=_mapping(payload, "work"),
        expression=_mapping(payload, "expression"),
        manifestation=_mapping(payload, "manifestation"),
        items=tuple(dict(item) for item in raw_items),
        origin=(None if payload.get("origin") is None else str(payload.get("origin"))),
        work_id=(
            None
            if payload.get("work_id") is None
            else _required_int(payload, "work_id")
        ),
    )
    receipt = {
        "work_id": int(created.work_id),
        "expression_id": int(created.expression_id),
        "manifestation_id": int(created.manifestation_id),
        "item_ids": [int(value) for value in created.item_ids],
    }
    return runtime.services.reconcile(receipt)


def catalog_wemi_link(
    runtime: CoreRuntime,
    command: CoreCommand,
) -> dict[str, Any]:
    """
    Link two WEMI entities using semantic writer policy and reconcile its receipt.

    Levels must be exact lowercase WEMI names; legal adjacency and endpoint
    existence belong to the writer. primary requires bool or None, priority
    is None or a nonnegative integer, and origin is None or unstripped text.

    Example:
        >>> receipt = catalog_wemi_link(runtime, command)  # doctest: +SKIP


    :param runtime: Runtime supplying semantic relationship mutation and reconciliation.
    :param command: Command with parent_level/parent_id, child_level/child_id, and optional primary, priority, and origin.
    :return: Shallow copy of the writer's link receipt passed through service reconciliation.
    """
    payload = _payload(command)
    raw_primary = payload.get("primary")
    if raw_primary is not None and not isinstance(raw_primary, bool):
        raise CoreDispatchError("`primary` must be a boolean or null.")
    receipt = runtime.services.catalog.mutations.writer.link_wemi(
        parent_level=_wemi_level(payload, "parent_level"),
        parent_id=_required_int(payload, "parent_id"),
        child_level=_wemi_level(payload, "child_level"),
        child_id=_required_int(payload, "child_id"),
        primary=raw_primary,
        priority=optional_int(
            payload,
            "priority",
            default=None,
            minimum=0,
        ),
        origin=(None if payload.get("origin") is None else str(payload["origin"])),
    )
    return runtime.services.reconcile(dict(receipt))


def catalog_wemi_unlink(
    runtime: CoreRuntime,
    command: CoreCommand,
) -> dict[str, Any]:
    """
    Request semantic WEMI unlinking and reconcile the writer's unmodified outcome value.

    The adapter validates level names and integer endpoint IDs;
    relationship legality, absence, and mutation behavior belong to the writer.

    Example:
        >>> receipt = catalog_wemi_unlink(runtime, command)  # doctest: +SKIP


    :param runtime: Runtime providing semantic relationship removal and reconciliation.
    :param command: Command specifying parent_level/parent_id and child_level/child_id.
    :return: Reconciled endpoint identifiers and writer result as unlinked, without boolean coercion.
    """
    payload = _payload(command)
    parent_level = _wemi_level(payload, "parent_level")
    parent_id = _required_int(payload, "parent_id")
    child_level = _wemi_level(payload, "child_level")
    child_id = _required_int(payload, "child_id")
    unlinked = runtime.services.catalog.mutations.writer.unlink_wemi(
        parent_level=parent_level,
        parent_id=parent_id,
        child_level=child_level,
        child_id=child_id,
    )
    return runtime.services.reconcile(
        {
            "parent_level": parent_level,
            "parent_id": parent_id,
            "child_level": child_level,
            "child_id": child_id,
            "unlinked": unlinked,
        },
    )


def catalog_metadata_attach(
    runtime: CoreRuntime,
    command: CoreCommand,
) -> dict[str, Any]:
    """
    Attach metadata through the WEMI writer and reconcile after the call returns.

    Merge/attachment policy belongs to the writer. Its return value is ignored;
    attached=True means the call returned, not that a separate readback verified
    each requested field or established that anything changed.

    Example:
        >>> receipt = catalog_metadata_attach(runtime, command)  # doctest: +SKIP


    :param runtime: Runtime exposing the semantic metadata writer and reconciliation.
    :param command: Command with WEMI level, entity_id, and Mapping data to attach.
    :return: Reconciled level/entity_id receipt with attached=True after successful delegation.
    """
    payload = _payload(command)
    level = _wemi_level(payload, "level")
    entity_id = _required_int(payload, "entity_id")
    runtime.services.catalog.mutations.writer.attach_metadata(
        level=level,
        entity_id=entity_id,
        data=_mapping(payload, "data"),
    )
    return runtime.services.reconcile(
        {
            "level": level,
            "entity_id": entity_id,
            "attached": True,
        },
    )


def catalog_metadata_replace(
    runtime: CoreRuntime,
    command: CoreCommand,
) -> dict[str, Any]:
    """
    Replace metadata according to the WEMI writer's field policy, then reconcile.

    Replacement semantics and mutation scope belong to the writer. Its return
    value is ignored, with no field readback before reporting replaced=True.

    Example:
        >>> receipt = catalog_metadata_replace(runtime, command)  # doctest: +SKIP


    :param runtime: Runtime supplying semantic metadata replacement and reconciliation.
    :param command: Command with WEMI level, entity_id, and Mapping replacement data.
    :return: Reconciled level/entity_id receipt with replaced=True after the writer returns.
    """
    payload = _payload(command)
    level = _wemi_level(payload, "level")
    entity_id = _required_int(payload, "entity_id")
    runtime.services.catalog.mutations.writer.replace_metadata(
        level=level,
        entity_id=entity_id,
        data=_mapping(payload, "data"),
    )
    return runtime.services.reconcile(
        {
            "level": level,
            "entity_id": entity_id,
            "replaced": True,
        },
    )


def catalog_metadata_merge(
    runtime: CoreRuntime,
    command: CoreCommand,
) -> dict[str, Any]:
    """
    Preview or apply a WEMI merge through the shared Catalog repair policy.

    Preview is read-only. Apply requires dry_run=False, the inspected state
    fingerprint and explicit conflict decisions. The writer owns the complete
    reference check, serialized transaction and durable receipt. Unsupported
    references block source deletion. Return the authoritative plan/receipt.

    Example:
        >>> receipt = catalog_metadata_merge(runtime, command)  # doctest: +SKIP


    :param runtime: Runtime whose Catalog supplies the shared merge owner.
    :param command: Level, source/target IDs, decisions and preview/apply controls.
    :return: Complete preview or committed receipt, including conflicts and attribution.
    """
    payload = _payload(command)
    level = _wemi_level(payload, "level")
    source_id = _required_int(payload, "source_id")
    target_id = _required_int(payload, "target_id")
    result = runtime.services.catalog.mutations.writer.merge_entities(
        level=level,
        source_id=source_id,
        target_id=target_id,
        resolutions=payload.get("resolutions"),
        relationship_resolutions=payload.get("relationship_resolutions"),
        max_rows=payload.get("max_rows", 10000),
        dry_run=payload.get("dry_run", True),
        expected_state=payload.get("expected_state"),
    )
    return runtime.services.reconcile(result) if result["merged"] else result


def _writer_target(runtime: CoreRuntime) -> tuple[Any, bool]:
    """
    Select Core's composed field writer and report whether a cache is configured.

    Native caches use CatalogCache through CoreServices. Injected writer
    services retain their routing. Failure never triggers a Catalog retry.

    Example:
        >>> from types import SimpleNamespace
        >>> from LiuXin_alpha.core.services import CoreServices
        >>> catalog = object()
        >>> services = CoreServices(library=SimpleNamespace(database=object()), catalog=catalog)
        >>> runtime = SimpleNamespace(services=services)
        >>> target, cache_aware = _writer_target(runtime)
        >>> target is catalog, cache_aware
        (True, False)


    :param runtime: Runtime exposing cache and Catalog services.
    :return: Chosen writer facade and whether Core has a configured cache.
    """
    return runtime.services.field_writer, runtime.services.cache is not None


def catalog_field_write(
    runtime: CoreRuntime,
    command: CoreCommand,
) -> dict[str, Any]:
    """
    Forward a multi-value field write to the cache-aware facade or uncached Catalog.

    args must be a non-string Sequence and kwargs a Mapping. force_refresh is
    truth-tested; destination_owned passes through unchanged. Keyword collisions
    with those explicit arguments raise TypeError rather than overriding them.
    No separate service reconciliation runs: the reconciled flag records facade
    selection, not an independent refresh check.

    Example:
        >>> receipt = catalog_field_write(runtime, command)  # doctest: +SKIP


    :param runtime: Runtime supplying the selected field writer and cache-configuration flag.
    :param command: Command with src_table, dst_column, optional args/kwargs, force_refresh, and destination_owned.
    :return: Writer result and cache configured/reconciled flags; backend failures propagate.
    """
    payload = _payload(command)
    args = payload.get("args", ())
    kwargs = payload.get("kwargs", {})
    if not isinstance(args, Sequence) or isinstance(args, (str, bytes)):
        raise CoreDispatchError("`args` must be an array.")
    if not isinstance(kwargs, Mapping):
        raise CoreDispatchError("`kwargs` must be an object.")
    target, cache_aware = _writer_target(runtime)
    result = target.write(
        _required_text(payload, "src_table"),
        _required_text(payload, "dst_column"),
        *tuple(args),
        force_refresh=boolean(payload, "force_refresh", False),
        destination_owned=payload.get("destination_owned"),
        **dict(kwargs),
    )
    return {
        "result": result,
        "cache": {
            "configured": runtime.services.cache is not None,
            "reconciled": cache_aware,
        },
    }


def _require_source(runtime: CoreRuntime, table: str, row_id: object) -> None:
    """
    Refuse to write a field of a row which another client has deleted.

    The database would refuse a link to it too, but as a fault rather than a missing row.

    Example:
        >>> _require_source(runtime, "works", 7)  # doctest: +SKIP


    :param runtime: Runtime with the catalogue.
    :param table: Table holding the row; an unknown one is left for the writer to report.
    :param row_id: Its ID. Anything but an integer is left for the writer too.
    :return: None.
    :raises CatalogNotFoundError: If the row is not there.
    """
    database = getattr(runtime, "database", None)
    macros = getattr(database, "macros", None)
    if type(row_id) is not int or database is None or macros is None:
        return
    if table in database.get_tables() and not macros.get_rows_by_ids(table, (row_id,)):
        raise CatalogNotFoundError(f"{table} row not found: {row_id}")


def catalog_field_write_one(
    runtime: CoreRuntime,
    command: CoreCommand,
) -> dict[str, Any]:
    """
    Forward one source/destination field pair to the selected cache-aware or Catalog writer.

    dst_value must be present but may be None. src_id is passed through and
    defaults to None here despite its required public metadata declaration.
    kwargs must be a Mapping; collisions with explicit writer keywords raise.
    Cache flags describe selected routing, with no separate reconciliation call.

    Example:
        >>> receipt = catalog_field_write_one(runtime, command)  # doctest: +SKIP


    :param runtime: Runtime supplying the selected field-write facade.
    :param command: Command with src_table, dst_column, dst_value, and optional src_id, kwargs, force_refresh, and destination_owned.
    :return: write_one result and cache configured/reconciled routing flags.
    :raises CoreDispatchError: If dst_value is absent or request text/kwargs validation fails.
    :raises CatalogNotFoundError: If the source row is gone.
    """
    payload = _payload(command)
    if "dst_value" not in payload:
        raise CoreDispatchError("`dst_value` is required.")
    kwargs = payload.get("kwargs", {})
    if not isinstance(kwargs, Mapping):
        raise CoreDispatchError("`kwargs` must be an object.")
    target, cache_aware = _writer_target(runtime)
    src_table = _required_text(payload, "src_table")
    _require_source(runtime, src_table, payload.get("src_id"))
    result = target.write_one(
        src_table,
        _required_text(payload, "dst_column"),
        payload.get("src_id"),
        payload.get("dst_value"),
        force_refresh=boolean(payload, "force_refresh", False),
        destination_owned=payload.get("destination_owned"),
        **dict(kwargs),
    )
    return {
        "result": result,
        "cache": {
            "configured": runtime.services.cache is not None,
            "reconciled": cache_aware,
        },
    }

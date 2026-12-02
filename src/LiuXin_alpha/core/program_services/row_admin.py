"""
Apply administrative row and relation writes for Core.

Writes go through Catalog-owned repositories or portable macros and reconcile
caches after the commit; the remote ``admin`` capability guards them. Request
shapes are declared by the ``rows`` endpoint provider.
"""

# pyright: reportImportCycles=false

from __future__ import annotations

from collections.abc import Mapping
from typing import TYPE_CHECKING, Any

from LiuXin_alpha.core.errors import CoreDispatchError
from LiuXin_alpha.core.payloads import optional_int
from LiuXin_alpha.core.payloads import required_int as _required_int
from LiuXin_alpha.core.payloads import required_text as _required_text
from LiuXin_alpha.core.program_services.payloads import (
    _mapping,
    _payload,
)

if TYPE_CHECKING:
    from LiuXin_alpha.core.commands import CoreCommand
    from LiuXin_alpha.core.queries import CoreQuery
    from LiuXin_alpha.core.runtime import CoreRuntime
from LiuXin_alpha.core.program_services.rows import row_record


def admin_row_delete_impact(
    runtime: CoreRuntime,
    query: CoreQuery,
) -> dict[str, Any]:
    """
    Ask the library to describe a raw row deletion's impact without deleting it.

    The sample limit defaults to three and must be nonnegative; explicit None
    becomes zero. Dependency discovery and report semantics belong to the library.

    Example:
        >>> impact = admin_row_delete_impact(runtime, query)  # doctest: +SKIP


    :param runtime: Runtime whose library supports deletion-impact inspection.
    :param query: Query containing table, row_id, and optional sample_limit.
    :return: Shallow dictionary copy of the library's impact report.
    """
    payload = _payload(query)
    return dict(
        runtime.services.library.describe_row_delete_impact(
            table=_required_text(payload, "table"),
            row_id=_required_int(payload, "row_id"),
            sample_limit=int(
                optional_int(
                    payload,
                    "sample_limit",
                    default=3,
                    minimum=0,
                )
                or 0
            ),
        )
    )


def admin_row_create(
    runtime: CoreRuntime,
    command: CoreCommand,
) -> dict[str, Any]:
    """
    Create a row through its Catalog owner and reconcile read-side state.

    Tables outside Catalog retain the low-level administrative Row adapter.
    Projection or reconciliation may fail after creation.

    Example:
        >>> receipt = admin_row_create(runtime, command)  # doctest: +SKIP


    :param runtime: Runtime providing the database, ID introspection, and reconciliation.
    :param command: Command with table text and Mapping values for Row.from_idless_row_dict.
    :return: Reconciled table and newly created row record.
    """
    from LiuXin_alpha.databases.row import Row

    payload = _payload(command)
    table = _required_text(payload, "table")
    repository = runtime.services.catalog.repositories.for_table(table)
    if repository is not None:
        row_id = repository.create(_mapping(payload, "values"))
        row = repository.require(row_id)
    else:
        row = Row.from_idless_row_dict(
            runtime.services.database,
            row_dict=_mapping(payload, "values"),
            table=table,
        )
    return runtime.services.reconcile(
        {
            "table": table,
            "record": row_record(runtime, table, row),
        },
    )


def admin_row_update(
    runtime: CoreRuntime,
    command: CoreCommand,
) -> dict[str, Any]:
    """
    Update through the semantic repository when Catalog owns the table.

    Other tables retain the Library administrative adapter. Reconciliation
    is a separate post-write operation.

    Example:
        >>> receipt = admin_row_update(runtime, command)  # doctest: +SKIP


    :param runtime: Runtime whose library updates raw row fields.
    :param command: Command with table, row_id, and Mapping updates.
    :return: Reconciled table/row_id and a record wrapping the library's update result.
    """
    payload = _payload(command)
    table = _required_text(payload, "table")
    row_id = _required_int(payload, "row_id")
    repository = runtime.services.catalog.repositories.for_table(table)
    if repository is not None:
        repository.update(row_id, _mapping(payload, "updates"))
        row = dict(repository.require(row_id))
    else:
        row = runtime.services.library.update_row_fields(
            table=table,
            row_id=row_id,
            updates=_mapping(payload, "updates"),
        )
    return runtime.services.reconcile(
        {
            "table": table,
            "row_id": row_id,
            "record": {
                "table": table,
                "row_id": row_id,
                "values": row,
            },
        },
    )


def admin_row_delete(
    runtime: CoreRuntime,
    command: CoreCommand,
) -> dict[str, Any]:
    """
    Delete through the semantic repository when Catalog owns the table.

    No confirmation field or separate impact query is required by this
    handler. Other tables retain the Library administrative adapter;
    reconciliation failure does not introduce an adapter-level rollback.

    Example:
        >>> receipt = admin_row_delete(runtime, command)  # doctest: +SKIP


    :param runtime: Runtime providing library deletion and post-write reconciliation.
    :param command: Command with required table and integer row_id.
    :return: Reconciled identifiers and the library result as deleted, without coercion.
    """
    payload = _payload(command)
    table = _required_text(payload, "table")
    row_id = _required_int(payload, "row_id")
    repository = runtime.services.catalog.repositories.for_table(table)
    if repository is not None:
        deleted = dict(repository.require(row_id))
        repository.delete(row_id)
    else:
        deleted = runtime.services.library.delete_row(
            table=table,
            row_id=row_id,
        )
    return runtime.services.reconcile(
        {
            "table": table,
            "row_id": row_id,
            "deleted": deleted,
        },
    )


def admin_relation_link(
    runtime: CoreRuntime,
    command: CoreCommand,
) -> dict[str, Any]:
    """
    Resolve both raw endpoint rows, delegate linking to the database, and reconcile.

    Both rows must exist. Priority defaults to "highest", including explicit
    None, and is otherwise passed through without the advertised integer-type
    check. Type and extra Mapping values pass through too; collisions with
    explicit keywords raise TypeError. linked=True means interlink_rows returned,
    not that an additional existence check verified a newly created link.

    Example:
        >>> receipt = admin_relation_link(runtime, command)  # doctest: +SKIP


    :param runtime: Runtime supplying raw database row lookup, linking, and reconciliation.
    :param command: Command with table/row_id, related_table/related_row_id, and optional priority, type, and Mapping extra.
    :return: Reconciled endpoint identifiers and linked=True after successful delegation.
    :raises CoreDispatchError: If either endpoint is absent or request validation fails.
    """
    payload = _payload(command)
    table = _required_text(payload, "table")
    row_id = _required_int(payload, "row_id")
    related_table = _required_text(payload, "related_table")
    related_row_id = _required_int(payload, "related_row_id")
    database = runtime.services.database
    primary = database.get_row_from_id(table, row_id)
    secondary = database.get_row_from_id(
        related_table,
        related_row_id,
    )
    if primary is None or secondary is None:
        raise CoreDispatchError("Both relationship endpoint rows must exist.")
    extra = payload.get("extra", {})
    if not isinstance(extra, Mapping):
        raise CoreDispatchError("`extra` must be an object.")
    priority = payload.get("priority", "highest")
    if priority is None:
        priority = "highest"
    from LiuXin_alpha.catalog.row_mutations import link_rows

    link_rows(
        runtime.services.catalog,
        primary_row=primary,
        secondary_row=secondary,
        priority=priority,
        type=payload.get("type"),
        **dict(extra),
    )
    return runtime.services.reconcile(
        {
            "table": table,
            "row_id": row_id,
            "related_table": related_table,
            "related_row_id": related_row_id,
            "linked": True,
        },
    )


def admin_relation_unlink(
    runtime: CoreRuntime,
    command: CoreCommand,
) -> dict[str, Any]:
    """
    Require both raw endpoint rows and delegate their unlinking before reconciliation.

    The database unlink result is ignored; unlinked=True reports that the call
    returned, not a removed-link count or an independent absence check.

    Example:
        >>> receipt = admin_relation_unlink(runtime, command)  # doctest: +SKIP


    :param runtime: Runtime supplying database row lookup, unlinking, and reconciliation.
    :param command: Command with table/row_id and related_table/related_row_id.
    :return: Reconciled endpoint identifiers and unlinked=True after successful delegation.
    :raises CoreDispatchError: If either endpoint is absent or request validation fails.
    """
    payload = _payload(command)
    table = _required_text(payload, "table")
    row_id = _required_int(payload, "row_id")
    related_table = _required_text(payload, "related_table")
    related_row_id = _required_int(payload, "related_row_id")
    database = runtime.services.database
    primary = database.get_row_from_id(table, row_id)
    secondary = database.get_row_from_id(
        related_table,
        related_row_id,
    )
    if primary is None or secondary is None:
        raise CoreDispatchError("Both relationship endpoint rows must exist.")
    from LiuXin_alpha.catalog.row_mutations import unlink_rows

    unlink_rows(runtime.services.catalog, primary, secondary)
    return runtime.services.reconcile(
        {
            "table": table,
            "row_id": row_id,
            "related_table": related_table,
            "related_row_id": related_row_id,
            "unlinked": True,
        },
    )

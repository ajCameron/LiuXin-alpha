"""
List, read, create, update and delete managed-storage resources for Core.

These are portable macro-backed row operations, not the storage manager's
byte-transfer or placement workflows. Asset/Replica and Composite-member
resources are inspectable only; mutations use storage's owned operations.
Policy definitions and Composites delegate to that owner, preserving record,
revision and transaction rules. Other writable families use the retained row
adapters. Request shapes are declared by the ``storage_graph`` endpoint
provider.
"""

# pyright: reportImportCycles=false

from __future__ import annotations

from collections.abc import Callable, Iterable, Mapping, Sequence
from typing import TYPE_CHECKING, Any, cast

from LiuXin_alpha.core.errors import CoreDispatchError
from LiuXin_alpha.core.payloads import integer_value
from LiuXin_alpha.core.payloads import required_int as _required_int
from LiuXin_alpha.core.program_services.payloads import _mapping, _payload
from LiuXin_alpha.core.program_services.storage_resource_specs import (
    RESOURCE_SPECS,
    ResourceSpec,
    resource_record,
    resource_spec,
    storage_macros,
)
from LiuXin_alpha.core.services import CoreServiceReconciliationError

if TYPE_CHECKING:
    from LiuXin_alpha.core.commands import CoreCommand
    from LiuXin_alpha.core.queries import CoreQuery
    from LiuXin_alpha.core.runtime import CoreRuntime


def _headings(runtime: CoreRuntime, spec: ResourceSpec) -> set[str]:
    """
    Try database then driver-wrapper headings, returning an empty set if neither call yields a result.

    Call/iteration/text-conversion Exceptions trigger fallback; attribute access is
    outside that catch and may propagate. An empty successful result stops fallback.
    Empty headings disable field-membership checks in the normalizer.

    Example:
        >>> from types import SimpleNamespace
        >>> from unittest.mock import Mock
        >>> database = SimpleNamespace(get_column_headings=Mock(side_effect=OSError("unavailable")))
        >>> _headings(SimpleNamespace(database=database), RESOURCES["asset"])
        set()


    :param runtime: Runtime exposing database and optional driver-wrapper schema introspection.
    :param spec: Resource specification whose physical table name is queried.
    :return: Set of stringified headings from the first successful method, or an empty set after fallback.
    """
    for target in (runtime.database, getattr(runtime.database, "driver_wrapper", None)):
        method = getattr(target, "get_column_headings", None)
        if callable(method):
            try:
                headings = cast(Iterable[object], method(spec.table))
                return {str(value) for value in headings}
            except Exception:
                continue
    return set()


def _column_name(
    spec: ResourceSpec,
    key: str,
    *,
    headings: set[str],
) -> str:
    """
    Translate public id or field text to a resource column, optionally enforcing known schema headings.

    The literal id alias returns immediately without a heading-membership check.
    Other tokens preserve an existing resource prefix or receive one; empty
    headings permit any such candidate, including fields absent from the schema.

    Example:
        >>> _column_name(RESOURCES["asset"], "size_bytes", headings={"digital_asset_size_bytes"})
        'digital_asset_size_bytes'


    :param spec: Resource prefix and physical identity-column mapping.
    :param key: Public or physical field name, converted to stripped text.
    :param headings: Known physical headings; an empty set disables candidate-membership checks.
    :return: Physical column name; this helper does not validate writability or value type.
    :raises CoreDispatchError: For empty names or candidates absent from a nonempty headings set.
    """
    token = str(key).strip()
    if not token:
        raise CoreDispatchError("Storage resource field names may not be empty.")
    if token == "id":
        return spec.id_column
    if token == spec.id_column or token.startswith(spec.prefix):
        candidate = token
    else:
        candidate = f"{spec.prefix}{token}"
    if headings and candidate not in headings:
        raise CoreDispatchError(
            f"Unknown `{spec.name}` field `{token}`.",
            code="unknown_storage_field",
            details={"resource": spec.name, "field": token},
        )
    return candidate


def _normalise_values(
    runtime: CoreRuntime,
    spec: ResourceSpec,
    values: Mapping[str, Any],
    *,
    allow_id: bool = False,
) -> dict[str, Any]:
    """
    Normalize field names and reject managed IDs/timestamps while leaving supplied values unchanged.

    Converted-key collisions overwrite earlier entries. Timestamp suffixes are
    rejected even for list filters with allow_id=True. If heading introspection
    fails or returns empty, other candidate names are not checked against schema.

    Example:
        >>> from types import SimpleNamespace
        >>> runtime = SimpleNamespace(database=SimpleNamespace())
        >>> _normalise_values(runtime, RESOURCES["asset"], {"size_bytes": 4})
        {'digital_asset_size_bytes': 4}


    :param runtime: Runtime used to obtain resource-table headings when available.
    :param spec: Resource-specific field prefix and managed identity column.
    :param values: Mapping whose keys are translated and whose values are preserved by reference.
    :param allow_id: Permit identity-column entries, as used by read filters; timestamps remain forbidden.
    :return: New dictionary keyed by physical column names, without value coercion or deep copying.
    :raises CoreDispatchError: For unknown/empty fields, prohibited IDs, or managed timestamp suffixes.
    """
    headings = _headings(runtime, spec)
    normalised: dict[str, Any] = {}
    for key, value in values.items():
        column = _column_name(spec, str(key), headings=headings)
        if column == spec.id_column and not allow_id:
            raise CoreDispatchError("`id` is managed by Core and may not be written.")
        if column.endswith(("_created_timestamp_ep_k", "_modified_timestamp_ep_k")):
            raise CoreDispatchError("Core manages storage resource timestamps.")
        normalised[column] = value
    return normalised


def _reconcile_resource_write(
    runtime: CoreRuntime,
    spec: ResourceSpec,
    receipt: dict[str, Any],
    *,
    owned_commit: bool,
) -> dict[str, Any]:
    """Read back a write and retain owned-commit evidence if projection fails."""
    try:
        row = storage_macros(runtime).get_row(
            spec.table, receipt["id"], id_column=spec.id_column
        )
        receipt["record"] = None if row is None else resource_record(spec, row)
    except Exception as error:
        if not owned_commit:
            raise
        raise CoreServiceReconciliationError(
            "Storage write committed but Core resource readback failed.",
            receipt=receipt,
        ) from error
    return runtime.services.reconcile(receipt)


def storage_resources_describe(
    runtime: CoreRuntime,
    query: CoreQuery,
) -> dict[str, Any]:
    """
    Describe every registered resource and report whether the database has a non-None macros attribute.

    available does not check macro callability, table existence, or backend
    reachability. Resource order follows the static registry even when unavailable.

    Example:
        >>> from types import SimpleNamespace
        >>> runtime = SimpleNamespace(database=SimpleNamespace(macros=object()))
        >>> storage_resources_describe(runtime, None)["available"]
        True


    :param runtime: Runtime whose database is inspected for the macros attribute only.
    :param query: Query envelope, ignored; no payload options are read.
    :return: available flag and ordered name/kind/writable declarations for all thirteen resource types.
    """
    del query
    available = getattr(runtime.database, "macros", None) is not None
    return {
        "available": available,
        "resources": [
            {
                "name": spec.name,
                "kind": spec.kind,
                "writable": spec.writable,
            }
            for spec in RESOURCE_SPECS
        ],
    }


def storage_resource_list(
    runtime: CoreRuntime,
    query: CoreQuery,
) -> dict[str, Any]:
    """
    Read a bounded page of matching resource rows in physical ID order.

    limit defaults to 100 and is validated as integers and clamped to 0..10,000; offset
    defaults to zero and is clamped nonnegative. Booleans/fractions follow int
    conversion, while explicit None raises. Filters allow IDs but still reject
    managed timestamp fields. Production SQL reads at most limit + 1 rows;
    older macro adapters retain their in-memory pagination fallback.

    Example:
        >>> result = storage_resource_list(runtime, query)  # doctest: +SKIP


    :param runtime: Runtime providing macro reads and optional schema headings for field validation.
    :param query: Query with resource, optional Mapping where, and optional limit/offset; where=None is invalid.
    :return: Resource name, projected records, normalized pagination, and complete indicating that no matching row follows the page.
    """
    payload = _payload(query)
    spec = resource_spec(payload)
    where_raw = payload.get("where", {})
    if not isinstance(where_raw, Mapping):
        raise CoreDispatchError("`where` must be an object.")
    where = _normalise_values(runtime, spec, where_raw, allow_id=True)
    limit = max(0, min(integer_value(payload.get("limit", 100), "limit"), 10_000))
    offset = max(0, integer_value(payload.get("offset", 0), "offset"))
    macros = storage_macros(runtime)
    page_reader: Callable[..., tuple[Sequence[Mapping[str, Any]], bool]] | None = (
        getattr(macros, "get_rows_page", None)
    )
    if callable(page_reader):
        selected, complete = page_reader(
            spec.table,
            where=where or None,
            limit=limit,
            offset=offset,
        )
    else:
        rows = macros.get_rows(
            spec.table,
            where=where or None,
            order_by=(spec.id_column,),
        )
        selected = rows[offset : offset + limit]
        complete = offset + len(selected) >= len(rows)
    return {
        "resource": spec.name,
        "records": [resource_record(spec, row) for row in selected],
        "offset": offset,
        "limit": limit,
        "complete": complete,
    }


def storage_resource_get(
    runtime: CoreRuntime,
    query: CoreQuery,
) -> dict[str, Any]:
    """
    Read one resource row by integer-converted ID, representing absence with record=None.

    Example:
        >>> result = storage_resource_get(runtime, query)  # doctest: +SKIP


    :param runtime: Runtime providing the complete portable persistence macro surface.
    :param query: Query with a registered resource name and required non-None/non-boolean id.
    :return: Resource label and projected record, or None when the macro reports no row.
    """
    payload = _payload(query)
    spec = resource_spec(payload)
    resource_id = _required_int(payload, "id")
    row = storage_macros(runtime).get_row(
        spec.table,
        resource_id,
        id_column=spec.id_column,
    )
    return {
        "resource": spec.name,
        "record": None if row is None else resource_record(spec, row),
    }


def storage_resource_create(
    runtime: CoreRuntime,
    command: CoreCommand,
) -> dict[str, Any]:
    """
    Insert a writable resource row, read it back, and reconcile the service cache.

    Policy definitions and Composites use storage's domain validation and committed
    record/revision mutation. Readback/cache failure retains that commit receipt.
    Composites require complete nonempty membership at creation.
    Other writable families retain macro insertion and schema validation.
    A missing readback becomes record=None; no compensating deletion occurs.

    Example:
        >>> receipt = storage_resource_create(runtime, command)  # doctest: +SKIP


    :param runtime: Runtime providing macro insertion/readback, optional headings, and cache reconciliation.
    :param command: Command with writable resource name and required Mapping values; empty mappings are passed through.
    :return: Reconciled resource/id/record receipt with created=True after insertion and readback finish.
    :raises CoreDispatchError: If the resource is workflow-owned/read-only or payload/field validation fails.
    """
    payload = _payload(command)
    spec = resource_spec(payload)
    if not spec.writable:
        raise CoreDispatchError(
            f"`{spec.name}` is workflow-owned and read-only.",
            code="storage_resource_read_only",
        )
    receipt: dict[str, Any] = {"resource": spec.name, "created": True}
    if spec.kind == "policy":
        from LiuXin_alpha.core.storage_policy_mutations import create_policy

        record = create_policy(
            runtime.library.storage, spec.name, _mapping(payload, "values")
        )
        receipt.update(
            id=int(getattr(record, spec.id_column)), revision=record.revision
        )
    elif spec.name == "composite":
        from LiuXin_alpha.core.storage_composite_mutations import create_composite

        composite = create_composite(
            runtime.library.storage, _mapping(payload, "values")
        )
        receipt.update(
            id=int(composite.composite_digital_asset_id),
            revision=composite.revision,
        )
    else:
        values = _normalise_values(runtime, spec, _mapping(payload, "values"))
        receipt["id"] = storage_macros(runtime).insert_row(
            spec.table, values, id_column=spec.id_column
        )
    return _reconcile_resource_write(
        runtime,
        spec,
        receipt,
        owned_commit=spec.kind == "policy" or spec.name == "composite",
    )


def storage_resource_update(
    runtime: CoreRuntime,
    command: CoreCommand,
) -> dict[str, Any]:
    """
    Require an existing writable resource row, normalize edits, update it, read it back, and reconcile.

    Policy and Composite patches use storage's current record and a revision precondition,
    optionally supplied by the client. Readback/cache failures retain the
    committed receipt. Other families retain raw updates without revision
    support. No transaction spans a committed write and subsequent readback.

    Example:
        >>> receipt = storage_resource_update(runtime, command)  # doctest: +SKIP


    :param runtime: Runtime providing portable macro persistence and post-write service reconciliation.
    :param command: Writable resource, integer id, Mapping values and optional policy/Composite if_revision.
    :return: Reconciled updated=True receipt with the readback record, possibly None after concurrent removal.
    :raises CoreDispatchError: For read-only/unknown resources, missing rows, or invalid payload/field names.
    """
    payload = _payload(command)
    spec = resource_spec(payload)
    if not spec.writable:
        raise CoreDispatchError(
            f"`{spec.name}` is workflow-owned and read-only.",
            code="storage_resource_read_only",
        )
    resource_id = _required_int(payload, "id")
    if (
        spec.kind != "policy"
        and spec.name != "composite"
        and payload.get("if_revision") is not None
    ):
        raise CoreDispatchError(
            "if_revision is supported only for policy and Composite updates."
        )
    macros = storage_macros(runtime)
    if (
        macros.get_row(
            spec.table,
            resource_id,
            id_column=spec.id_column,
        )
        is None
    ):
        raise CoreDispatchError(
            f"Unknown {spec.name} {resource_id}.",
            code="storage_resource_not_found",
        )
    receipt: dict[str, Any] = {
        "resource": spec.name,
        "id": resource_id,
        "updated": True,
    }
    if spec.kind == "policy":
        from LiuXin_alpha.core.storage_policy_mutations import update_policy

        record = update_policy(
            runtime.library.storage,
            spec.name,
            resource_id,
            _mapping(payload, "values"),
            if_revision=payload.get("if_revision"),
        )
        receipt["revision"] = record.revision
    elif spec.name == "composite":
        from LiuXin_alpha.core.storage_composite_mutations import update_composite

        composite = update_composite(
            runtime.library.storage,
            resource_id,
            _mapping(payload, "values"),
            if_revision=payload.get("if_revision"),
        )
        receipt["revision"] = composite.revision
    else:
        values = _normalise_values(runtime, spec, _mapping(payload, "values"))
        macros.update_row(spec.table, resource_id, values, id_column=spec.id_column)
    return _reconcile_resource_write(
        runtime,
        spec,
        receipt,
        owned_commit=spec.kind == "policy" or spec.name == "composite",
    )


def storage_resource_delete(
    runtime: CoreRuntime,
    command: CoreCommand,
) -> dict[str, Any]:
    """
    Delete a writable resource row if present, reconciling only when deletion was attempted.

    Policies and Composites use storage's reference guards and report their
    deletion outcome. Composites also support if_revision. Other families
    retain macro deletion and schema constraints.
    Missing rows return deleted=False. The returned record describes pre-delete
    state; no bytes are deleted and post-commit cache errors retain the receipt.

    Example:
        >>> receipt = storage_resource_delete(runtime, command)  # doctest: +SKIP


    :param runtime: Runtime providing macro get/delete and service reconciliation.
    :param command: Writable resource, integer id and optional Composite-only if_revision.
    :return: Plain deleted=False receipt for absence, or reconciled deleted=True receipt with the former record.
    :raises CoreDispatchError: For read-only/unknown resources or invalid request fields.
    """
    payload = _payload(command)
    spec = resource_spec(payload)
    if not spec.writable:
        raise CoreDispatchError(
            f"`{spec.name}` is workflow-owned and read-only.",
            code="storage_resource_read_only",
        )
    resource_id = _required_int(payload, "id")
    if spec.name != "composite" and payload.get("if_revision") is not None:
        raise CoreDispatchError(
            "if_revision is supported only for Composite deletions."
        )
    macros = storage_macros(runtime)
    row = macros.get_row(
        spec.table,
        resource_id,
        id_column=spec.id_column,
    )
    if row is None:
        return {
            "resource": spec.name,
            "id": resource_id,
            "deleted": False,
        }
    deleted = True
    if spec.kind == "policy":
        from LiuXin_alpha.core.storage_policy_mutations import delete_policy

        deleted = delete_policy(runtime.library.storage, spec.name, resource_id)
    elif spec.name == "composite":
        from LiuXin_alpha.core.storage_composite_mutations import delete_composite

        deleted = delete_composite(
            runtime.library.storage,
            resource_id,
            if_revision=payload.get("if_revision"),
        )
    else:
        macros.delete_row(
            spec.table,
            resource_id,
            id_column=spec.id_column,
        )
    return runtime.services.reconcile(
        {
            "resource": spec.name,
            "id": resource_id,
            "deleted": deleted,
            "record": resource_record(spec, row),
        }
    )

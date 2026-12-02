"""
Read, derive, resolve, audit and migrate normalized database identities for Core.

Each handler requires one identity method on the database, calls it with the
request's values and projects the report into plain containers; the
normalization policy belongs to the database. Request shapes are declared by
the ``database_semantics`` endpoint provider.
"""

# pyright: reportImportCycles=false

from __future__ import annotations

import dataclasses
from collections.abc import Iterable, Mapping, Sequence
from typing import TYPE_CHECKING, Any

from LiuXin_alpha.core.errors import CoreDispatchError
from LiuXin_alpha.core.payloads import required_text as _required_text
from LiuXin_alpha.core.program_services.payloads import _payload

if TYPE_CHECKING:
    from LiuXin_alpha.core.commands import CoreCommand
    from LiuXin_alpha.core.queries import CoreQuery
    from LiuXin_alpha.core.runtime import CoreRuntime


def _plain(value: object) -> Any:
    """
    Recursively project identity reports into basic containers, stringifying otherwise unsupported objects.

    Scalars and bytes pass through. Mappings stringify keys, followed by dataclass
    fields, row_dict mappings, sequences, then other iterables. Key collisions after
    conversion overwrite earlier values. Iterables are fully consumed; no cycle,
    depth, or size guard exists. Bytes still need outer Core wire encoding.

    Example:
        >>> _plain({1: ("tag", 2), "raw": b"x"})
        {'1': ['tag', 2], 'raw': b'x'}


    :param value: Scalar, mapping, row-like value, dataclass instance, iterable, or fallback object.
    :return: Recursively projected value, with unsupported leaves converted using str.
    """
    if value is None or isinstance(value, (str, bytes, bool, int, float)):
        return value
    if isinstance(value, Mapping):
        return {str(key): _plain(item) for key, item in value.items()}
    if dataclasses.is_dataclass(value) and not isinstance(value, type):
        return {
            field.name: _plain(getattr(value, field.name))
            for field in dataclasses.fields(value)
        }
    row_dict = getattr(value, "row_dict", None)
    if isinstance(row_dict, Mapping):
        return _plain(row_dict)
    if isinstance(value, Sequence) and not isinstance(value, (str, bytes)):
        return [_plain(item) for item in value]
    if isinstance(value, Iterable):
        return [_plain(item) for item in value]
    return str(value)


def _method(runtime: CoreRuntime, name: str, *, area: str) -> Any:
    """
    Require a callable directly on runtime.database without a driver-wrapper fallback.

    Lookup may execute a descriptor; such errors propagate. Callability does not
    establish signature compatibility or authorize the eventual operation.

    Example:
        >>> from types import SimpleNamespace
        >>> _method(SimpleNamespace(database={}), "get", area="mapping")("missing", 3)
        3


    :param runtime: Runtime exposing the database object to inspect.
    :param name: Exact database attribute name required by the handler.
    :param area: Human-readable capability area included in missing-operation error details.
    :return: The bound callable itself, without invoking it.
    :raises CoreDispatchError: With capability_unavailable if the attribute is absent or not callable.
    """
    value = getattr(runtime.database, name, None)
    if not callable(value):
        raise CoreDispatchError(
            f"{area} does not support `{name}`.",
            code="capability_unavailable",
            details={"area": area, "operation": name},
        )
    return value


def schema_identities_list(
    runtime: CoreRuntime,
    query: CoreQuery,
) -> dict[str, Any]:
    """
    Enumerate the database's normalized-identity declarations and project them into basic containers.

    Example:
        >>> result = schema_identities_list(runtime, query)  # doctest: +SKIP


    :param runtime: Runtime whose database provides iter_normalized_identity_specs.
    :param query: Query envelope, ignored; no payload fields are consumed or validated.
    :return: identities list in database iteration order, with each declaration passed through _plain.
    :raises CoreDispatchError: If the database lacks the required callable.
    """
    del query
    values = _method(
        runtime,
        "iter_normalized_identity_specs",
        area="normalized identities",
    )()
    return {"identities": [_plain(value) for value in values]}


def schema_identity_get(
    runtime: CoreRuntime,
    query: CoreQuery,
) -> dict[str, Any]:
    """
    Look up one normalized-identity declaration by text-normalized table and value-column names.

    Missing-result behavior belongs to the database: None is projected as None,
    while raised lookup errors propagate to the outer dispatch boundary.

    Example:
        >>> result = schema_identity_get(runtime, query)  # doctest: +SKIP


    :param runtime: Runtime whose database provides get_normalized_identity_spec.
    :param query: Query payload containing required table and value_column values converted to stripped text.
    :return: Dictionary with identity containing the projected database result.
    """
    payload = _payload(query)
    value = _method(
        runtime,
        "get_normalized_identity_spec",
        area="normalized identities",
    )(
        _required_text(payload, "table"),
        _required_text(payload, "value_column"),
    )
    return {"identity": _plain(value)}


def schema_identity_derive(
    runtime: CoreRuntime,
    query: CoreQuery,
) -> dict[str, Any]:
    """
    Derive an identity using the database's policy for the requested table/value column.

    The value key must be present but may be None; no normalization policy or
    row lookup is implemented independently by this handler.

    Example:
        >>> result = schema_identity_derive(runtime, query)  # doctest: +SKIP


    :param runtime: Runtime whose database provides derive_identity_value.
    :param query: Query with required table, value_column, and value; the value is forwarded unchanged.
    :return: identity_value containing the projected derivation result, without storing a row.
    :raises CoreDispatchError: If value is absent or payload/names/capability validation fails.
    """
    payload = _payload(query)
    if "value" not in payload:
        raise CoreDispatchError("`value` is required.")
    value = _method(
        runtime,
        "derive_identity_value",
        area="normalized identities",
    )(
        _required_text(payload, "table"),
        _required_text(payload, "value_column"),
        payload["value"],
    )
    return {"identity_value": _plain(value)}


def schema_identity_resolve(
    runtime: CoreRuntime,
    query: CoreQuery,
) -> dict[str, Any]:
    """
    Resolve a display value through the database's canonical-identity lookup with optional scope and ID column.

    Scope is shallow-copied when present. id_column is stringified but not
    stripped, unlike the required table/value_column names. Canonical matching,
    ambiguity, and missing-result semantics remain database-owned.

    Example:
        >>> result = schema_identity_resolve(runtime, query)  # doctest: +SKIP


    :param runtime: Runtime whose database provides get_canonical_identity.
    :param query: Query with table, value_column, value, optional Mapping/null scope_values, and optional id_column.
    :return: identity containing the projected canonical-lookup result.
    :raises CoreDispatchError: If value is absent, scope is not Mapping/null, or required names/capability are unavailable.
    """
    payload = _payload(query)
    if "value" not in payload:
        raise CoreDispatchError("`value` is required.")
    scope = payload.get("scope_values")
    if scope is not None and not isinstance(scope, Mapping):
        raise CoreDispatchError("`scope_values` must be an object or null.")
    value = _method(
        runtime,
        "get_canonical_identity",
        area="normalized identities",
    )(
        _required_text(payload, "table"),
        _required_text(payload, "value_column"),
        payload["value"],
        scope_values=None if scope is None else dict(scope),
        id_column=(
            None if payload.get("id_column") is None else str(payload["id_column"])
        ),
    )
    return {"identity": _plain(value)}


def schema_identities_audit(
    runtime: CoreRuntime,
    query: CoreQuery,
) -> dict[str, Any]:
    """
    Request the database's normalized-identity audit and project its report without invoking migration.

    Example:
        >>> report = schema_identities_audit(runtime, query)  # doctest: +SKIP


    :param runtime: Runtime whose database supplies audit_normalized_identities.
    :param query: Query envelope, ignored; auditing options are not forwarded.
    :return: report containing the projected audit result; audit scope and diagnostics belong to the database.
    """
    del query
    report = _method(
        runtime,
        "audit_normalized_identities",
        area="normalized identities",
    )()
    return {"report": _plain(report)}


def schema_identities_migrate(
    runtime: CoreRuntime,
    command: CoreCommand,
) -> dict[str, Any]:
    """
    Invoke normalized-identity migration and reconcile the service cache after projecting its report.

    The migrated flag means the migration call returned, not that every report
    item succeeded or data changed. Projection/reconciliation can fail after
    database effects; this handler supplies no rollback or extra confirmation.

    Example:
        >>> receipt = schema_identities_migrate(runtime, command)  # doctest: +SKIP


    :param runtime: Runtime providing migrate_normalized_identities and service reconciliation.
    :param command: Command envelope, ignored; no payload options or confirmation flag are read.
    :return: Reconciled migrated=True receipt with the database's projected report.
    """
    del command
    report = _method(
        runtime,
        "migrate_normalized_identities",
        area="normalized identities",
    )()
    return runtime.services.reconcile({"migrated": True, "report": _plain(report)})

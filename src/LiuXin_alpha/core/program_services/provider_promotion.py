"""
Promote one Provider record into a new Work and Expression through Core.

The record is read through the runtime's Provider registry outside Core's command
lock, so a slow source delays neither other clients nor the catalogue writer. The
lock is then taken again for the write, which is one metadata batch (see :mod:`LiuXin_alpha.ingest.provider_records`).

Repeating a promotion is safe even with a new command ID: the catalogue
remembers which record made which Work, and a repeat returns that Work. An
``expected_revision`` refuses a record that changed since it was previewed.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping
from typing import TYPE_CHECKING, Any

from LiuXin_alpha_plugins.providers.api import (
    ProviderError,
    ProviderRecordRef,
    SourceRecord,
)

from LiuXin_alpha.core.commands import CoreCommand
from LiuXin_alpha.core.dispatch import OutsideLock
from LiuXin_alpha.core.errors import CoreDispatchError
from LiuXin_alpha.core.program_services.providers import _object
from LiuXin_alpha.core.queries import CoreQuery
from LiuXin_alpha.plugins.management.models import PluginManagementError

if TYPE_CHECKING:
    from LiuXin_alpha.core.runtime import CoreRuntime
    from LiuXin_alpha.ingest.provider_records import Promotion


def providers_promote_preview(runtime: CoreRuntime, query: CoreQuery) -> object:
    """
    Read one record and say what promoting it would create, without writing.

    Example:
        >>> runtime.query("providers.promote.preview", {"ref": ref})["outcome"]  # doctest: +SKIP
        'new'


    :param runtime: Runtime with a Provider registry and a catalogue.
    :param query: Query whose payload names the record's ``ref``.
    :return: Deferred work: the source read, then the promotion plan, which is
        ``new`` with how names resolve, or ``existing``.
    :raises CoreDispatchError: The request is invalid, the source fails, or the
        record cannot become a Work.
    """
    from LiuXin_alpha.ingest.provider_records import plan_promotion

    def finish(record: SourceRecord) -> object:
        catalog = runtime.services.catalog
        return _promotion(
            lambda: plan_promotion(record, catalog=catalog, database=runtime.database)
        )

    return OutsideLock(_record_reader(runtime, query.payload), finish)


def providers_promote(runtime: CoreRuntime, command: CoreCommand) -> object:
    """
    Create the Work and Expression one record describes, or return the earlier ones.

    Example:
        >>> runtime.command("providers.promote", {"ref": ref})["outcome"]  # doctest: +SKIP
        'created'


    :param runtime: Runtime with a Provider registry, metadata API and catalogue.
    :param command: Command with the record's ``ref`` and an optional ``expected_revision``.
    :return: Deferred work: the source read, then the promotion, which is
        ``created`` with the new ids, or ``existing``.
    :raises CoreDispatchError: The request is invalid, the source fails, the
        record changed, or it cannot become a Work; nothing is written.
    """
    from LiuXin_alpha.ingest.provider_records import promote_record

    payload = command.payload
    expected = payload.get("expected_revision")
    if expected is not None and (not isinstance(expected, str) or not expected):
        raise CoreDispatchError(
            "expected_revision must be non-empty text or null.",
            code="invalid_payload",
            details={"parameter": "expected_revision"},
        )

    def finish(record: SourceRecord) -> object:
        if expected is not None and record.revision != expected:
            raise CoreDispatchError(
                "The source record changed since it was previewed.",
                code="provider_record_changed",
                details={"expected_revision": expected, "revision": record.revision},
            )
        services = runtime.services
        return _promotion(
            lambda: promote_record(
                record,
                metadata=services.metadata,
                catalog=services.catalog,
                database=runtime.database,
            )
        )

    return OutsideLock(_record_reader(runtime, payload), finish)


def _record_reader(
    runtime: CoreRuntime, payload: Mapping[str, Any]
) -> Callable[[], SourceRecord]:
    """
    Check the reference now, and return the source read to do outside the lock.

    Example:
        >>> _record_reader(runtime, {"ref": ref})().ref == ProviderRecordRef(**ref)  # doctest: +SKIP
        True


    :param runtime: Runtime holding the configured Provider registry.
    :param payload: Request payload with a ``ref`` object.
    :return: Reads the record, one call at a time per source, and keeps the
        source's stable error codes.
    :raises CoreDispatchError: The reference is invalid.
    """
    try:
        ref = ProviderRecordRef(**_object(payload, "ref"))
    except (TypeError, ValueError) as exc:
        raise CoreDispatchError(
            "Invalid Provider record reference.",
            code="invalid_payload",
            details={"parameter": "ref"},
        ) from exc

    def read() -> SourceRecord:
        try:
            with runtime.provider_turn(ref.provider_id):
                return runtime.providers.get_record(ref)
        except (ProviderError, PluginManagementError) as exc:
            raise CoreDispatchError(str(exc), code=exc.code) from exc

    return read


def _promotion(run: Callable[[], Promotion]) -> dict[str, Any]:
    """
    Run a plan or promotion and report a record that cannot become a Work.

    Example:
        >>> _promotion(lambda: plan_promotion(record, catalog=catalog, database=db))["outcome"]  # doctest: +SKIP
        'new'


    :param run: Plans or promotes one record.
    :return: The promotion as JSON-ready values.
    :raises CoreDispatchError: The record has no usable title or an author
        lookup failed.
    """
    from LiuXin_alpha.metadata.providers.promotion import PromotionError

    try:
        return run().to_dict()
    except PromotionError as exc:
        raise CoreDispatchError(str(exc), code="promotion_rejected") from exc

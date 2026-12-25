"""Translate explicit Core queries into source-neutral Provider reads.

No catalogue promotion, storage acquisition or plugin discovery happens here.
Wire references and tokens are parsed without trimming source-owned text.
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import TYPE_CHECKING, Any

from LiuXin_alpha_plugins.providers.api import (
    ExternalIdentifier,
    ProviderCursor,
    ProviderError,
    ProviderRecordRef,
)

from LiuXin_alpha.core.commands import CoreCommand
from LiuXin_alpha.core.dispatch import OutsideLock
from LiuXin_alpha.core.errors import CoreDispatchError
from LiuXin_alpha.core.queries import CoreQuery
from LiuXin_alpha.plugins.management.models import PluginManagementError

if TYPE_CHECKING:
    from LiuXin_alpha.core.runtime import CoreRuntime


def providers_start(runtime: CoreRuntime, command: CoreCommand) -> object:
    """Capture a managed provider refresh or create-only acquisition workflow.

    :param runtime: Runtime with managed source configuration and durable jobs.
    :param command: Selected source reference and bounded acquisition intent.
    :return: Durable job acceptance receipt, not a completed acquisition.
    """
    import hashlib
    from pathlib import Path
    from uuid import UUID

    from LiuXin_alpha_plugins.providers.api import ProviderAssetRef

    from LiuXin_alpha.core.payloads import integer_value
    from LiuXin_alpha.core.program_services.payloads import (
        _database_connection,
        _job_submit,
    )
    from LiuXin_alpha.core.provider_workflows import configuration_fingerprint
    from LiuXin_alpha.plugins.provider_sources import ProviderSources

    directory = runtime.provider_sources_directory
    if directory is None:
        raise CoreDispatchError(
            "Managed provider sources are not configured.",
            code="capability_unavailable",
        )
    payload = command.payload
    try:
        acquire = command.name == "providers.acquire.start"
        ref = ProviderAssetRef(**_object(payload, "ref")) if acquire else None
        provider_id = ref.provider_id if ref is not None else payload["provider_id"]
        sources = ProviderSources(Path(directory))
        config = sources.get(provider_id)
        runtime.plugin_manager.policy.require(config.plugin, provider_id)
        plugin_settings = runtime.plugin_preferences.capture_provider(config)
        workflow_id = hashlib.sha256(
            (str(runtime.database.uuid) + ":" + command.command_id).encode()
        ).hexdigest()
        kwargs = {
            **_database_connection(runtime),
            "source_directory": str(sources.directory),
            "workflow_id": workflow_id,
            "provider_id": provider_id,
            "configuration_revision": config.revision,
            "plugin_preferences": plugin_settings,
            "plugin_policy_path": str(runtime.plugin_manager.policy.path),
        }
        if ref is not None:
            if (
                config.plugin in ("local-files", "calibre", "gutenberg")
                and config.snapshot is None
            ):
                raise ValueError(
                    "Refresh a managed snapshot before submitting acquisition."
                )
            if "?" in ref.external_id or len(ref.external_id) > 8192:
                raise ValueError(
                    "Acquisition identity must not contain query credentials or exceed its size bound."
                )
            store = runtime.library.storage.get_store(UUID(payload["store_uuid"]))
            key = payload["destination_key"]
            if not isinstance(key, str) or not key or len(key) > 4096:
                raise ValueError("Invalid destination key.")
            store.location(key)
            expected = payload.get("expected_revision")
            if expected is not None and (
                not isinstance(expected, str) or not expected or len(expected) > 4096
            ):
                raise ValueError("Invalid expected source revision.")
            maximum = integer_value(
                payload.get("max_bytes", 1024 * 1024 * 1024), "max_bytes"
            )
            if maximum <= 0:
                raise ValueError("max_bytes must be positive.")
            kwargs.update(
                snapshot=config.snapshot,
                asset_id=ref.external_id,
                store_uuid=str(store.configuration.store_uuid),
                destination_key=key,
                store_fingerprint=configuration_fingerprint(store),
                expected_revision=expected,
                max_bytes=maximum,
            )
        return _job_submit(
            runtime,
            payload,
            function_name="run_provider_acquire_job"
            if acquire
            else "run_provider_refresh_job",
            kwargs=kwargs,
            default_label="Acquire provider asset"
            if acquire
            else "Refresh provider snapshot",
        )
    except (ProviderError, PluginManagementError) as exc:
        raise CoreDispatchError(str(exc), code=exc.code) from exc
    except (KeyError, TypeError, ValueError, OSError) as exc:
        raise CoreDispatchError(
            "Invalid managed Provider request.", code="invalid_payload"
        ) from exc


def _object(payload: Mapping[str, Any], name: str) -> dict[str, Any]:
    value = payload.get(name)
    if not isinstance(value, Mapping) or any(not isinstance(key, str) for key in value):
        raise CoreDispatchError(
            f"{name} must be an object with string keys.",
            code="invalid_payload",
            details={"parameter": name},
        )
    return dict(value)


def _provider_page(registry: Any, name: str, payload: Mapping[str, Any]) -> object:
    """Run one paged Provider read named by a normalized query name.

    :param registry: Runtime Provider registry that classifies adapter failures.
    :param name: Lowercased query name.
    :param payload: Query payload with typed references and bounded page intent.
    :return: A page of records, assertions or assets.
    :raises CoreDispatchError: The name is not a Provider query.
    """
    cursor = (
        None
        if payload.get("cursor") is None
        else ProviderCursor(**_object(payload, "cursor"))
    )
    limit = payload.get("limit", 100)
    if name == "providers.browse":
        ref = (
            None
            if payload.get("ref") is None
            else ProviderRecordRef(**_object(payload, "ref"))
        )
        return registry.browse(payload["provider_id"], ref, cursor=cursor, limit=limit)
    if name == "providers.search":
        return registry.search(
            payload["provider_id"], payload["query"], cursor=cursor, limit=limit
        )
    if name == "providers.lookup":
        return registry.lookup(
            payload["provider_id"],
            ExternalIdentifier(**_object(payload, "identifier")),
            cursor=cursor,
            limit=limit,
        )
    if name == "providers.enumerate":
        return registry.enumerate_records(
            payload["provider_id"], cursor=cursor, limit=limit
        )
    if name == "providers.assets":
        return registry.assets(
            ProviderRecordRef(**_object(payload, "ref")), cursor=cursor, limit=limit
        )
    raise CoreDispatchError("Unknown Provider query.")


def providers_query(runtime: CoreRuntime, query: CoreQuery) -> object:
    """Dispatch validated provider reads and preserve stable domain error codes.

    :param runtime: Runtime holding explicitly configured, borrowed providers.
    :param query: Named Provider query with typed references and bounded page intent.
    :return: Passive descriptors, a source record, or a page of source assertions.
    """
    registry = runtime.providers
    payload = query.payload
    name = str(query.name).strip().lower()
    try:
        if name == "providers.list":
            return {"providers": registry.descriptions()}
        if name == "providers.describe":
            return registry.describe(payload["provider_id"])
        # Source I/O can take as long as a remote service does, so finish it outside
        # the command lock. Adapters still see one call at a time, as they expect.
        source = (
            _object(payload, "ref").get("provider_id")
            if name in ("providers.get_record", "providers.assets")
            else payload["provider_id"]
        )
        turn = runtime.provider_turn(source)

        def read() -> object:
            with turn:
                return _provider_read(registry, name, payload)

        return OutsideLock(read)
    except (ProviderError, PluginManagementError) as exc:
        raise CoreDispatchError(str(exc), code=exc.code) from exc
    except (TypeError, ValueError, KeyError) as exc:
        raise CoreDispatchError(
            "Invalid Provider request.", code="invalid_payload"
        ) from exc


def _provider_read(registry: Any, name: str, payload: Mapping[str, Any]) -> object:
    """Call one source and keep its stable domain error codes."""
    try:
        if name == "providers.get_record":
            return registry.get_record(ProviderRecordRef(**_object(payload, "ref")))
        return _provider_page(registry, name, payload)
    except (ProviderError, PluginManagementError) as exc:
        raise CoreDispatchError(str(exc), code=exc.code) from exc
    except (TypeError, ValueError, KeyError) as exc:
        # Adapter exceptions have already been classified by ProviderRegistry;
        # only request construction/validation reaches this branch.
        raise CoreDispatchError(
            "Invalid Provider request.", code="invalid_payload"
        ) from exc

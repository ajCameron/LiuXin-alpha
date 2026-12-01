"""Central plugin settings service, usable before a catalogue is opened.

Core owns selection, declarations and store routing. Plugins depend only on the
neutral client contract. This service is a trusted local composition object;
remote requests reach it through admin-authorized Core endpoints.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from typing import Any, cast
from uuid import uuid4

from LiuXin_alpha.configuration import capture_preferences
from LiuXin_alpha.plugins.management.service import PluginManager
from LiuXin_alpha.plugins.preferences import PreferenceError, PreferenceScope
from LiuXin_alpha.plugins.preferences.models import literal_copy
from LiuXin_alpha.plugins.preferences.schema import PreferenceDeclaration
from LiuXin_alpha.plugins.preferences.store import PreferenceStore, digest


class PluginPreferencesService:
    """Bind one deployment and explicit declarations for its hosted contributions."""

    def __init__(
        self,
        manager: PluginManager,
        application: Any,
        declarations: Iterable[PreferenceDeclaration] = (),
    ) -> None:
        self.manager = manager
        self.application = capture_preferences(application)
        self.store = PreferenceStore(manager.policy)
        self._declarations: dict[str, PreferenceDeclaration] = {}
        for declaration in declarations:
            if declaration.contribution in self._declarations:
                raise PreferenceError("Duplicate plugin preference declaration.")
            self._declarations[declaration.contribution] = declaration

    def declaration(self, scope: PreferenceScope) -> PreferenceDeclaration:
        """Resolve host-approved passive schema data without loading plugin code."""
        if scope.contribution in self._declarations:
            return self._declarations[scope.contribution]
        if scope.contribution.startswith("provider:"):
            from urllib.parse import unquote

            from LiuXin_alpha.plugins.management.schema import descriptor

            spec = descriptor(unquote(scope.contribution[9:]))
            if spec.get("limited") or spec.get("additional_options"):
                raise PreferenceError(
                    "A complete settings descriptor is required.", "schema_unavailable"
                )
            fields = literal_copy(spec["fields"])
            for field in fields.values():
                if field["type"] == "array":
                    field.setdefault("items", {"type": "string"})
                if field["type"] == "string":
                    field.setdefault("min_length", 1)
            return PreferenceDeclaration(
                scope.contribution,
                fields,
                application_keys=tuple(spec.get("application_keys", ())),
                version=spec["version"],
            )
        raise PreferenceError(
            "Plugin settings are not declared by this host.", "not_found"
        )

    @staticmethod
    def scope(payload: Mapping[str, Any]) -> PreferenceScope:
        if payload.get("scope") != "plugin":
            raise PreferenceError("This operation requires explicit plugin scope.")
        contribution = payload.get("contribution")
        if not isinstance(contribution, str):
            raise PreferenceError("A contribution identity is required.")
        return PreferenceScope(
            contribution, payload.get("instance"), payload.get("profile")
        )

    def _application(self, declaration: PreferenceDeclaration) -> dict[str, Any]:
        read = getattr(self.application, "read_snapshot", None)
        source = (
            cast(Mapping[str, Any], read())["values"]
            if callable(read)
            else dict(self.application)
        )
        result = literal_copy(
            {key: source[key] for key in declaration.application_keys if key in source}
        )
        from LiuXin_alpha.utils.config.secret_references import (
            validate_secret_references,
        )

        try:
            validate_secret_references(result)
        except ValueError, TypeError:
            raise PreferenceError(
                "Shared settings cannot expose credential values."
            ) from None
        return result

    def _store(self, scope: PreferenceScope):
        if scope.contribution.startswith("provider:"):
            from LiuXin_alpha.plugins.management.preference_profiles import (
                ProviderProfileStore,
            )

            return ProviderProfileStore(self.manager.sources, self.manager.policy)
        return self.store

    def describe(self, scope: PreferenceScope) -> dict[str, Any]:
        declaration = self.declaration(scope)
        before = self._application(declaration)
        state = self._store(scope).read(scope)
        values, defaults = declaration.validate(
            state["overrides"], before, complete=False
        )
        if before != self._application(declaration):
            raise PreferenceError(
                "Application preferences changed during capture.",
                "configuration_conflict",
            )
        return {
            "target": {
                "contribution": scope.contribution,
                "instance": scope.instance,
                "profile": state["profile"],
            },
            "revision": state["revision"],
            "selection_revision": state["selection_revision"],
            "schema": declaration.document(),
            "schema_revision": digest(declaration.document()),
            "application": before,
            "application_revision": digest(before),
            "values": values,
            "defaults": defaults,
            "overrides": state["overrides"],
            "durable_writes": True,
            "effective": "explicit_refresh_or_future_operation",
        }

    def query(self, name: str, payload: dict[str, Any] | None = None) -> Any:
        """Dispatch the neutral client's read operations in process."""
        name = name.strip().lower()
        request = dict(payload or {})
        scope = self.scope(request)
        self.declaration(scope)
        if name == "preferences.profiles.list":
            return self._store(scope).profiles(scope)
        if name == "preferences.capture":
            state = self.describe(scope)
            if (
                "expected_revision" not in request
                or request["expected_revision"] != state["revision"]
            ):
                raise PreferenceError(
                    "Plugin preferences changed before capture.",
                    "configuration_conflict",
                )
            for field in ("schema_revision", "application_revision"):
                if field in request and request[field] != state[field]:
                    raise PreferenceError(
                        "Settings dependencies changed before capture.",
                        "configuration_conflict",
                    )
            changes = request.get("values")
            if not isinstance(changes, dict):
                raise PreferenceError("Operation overrides must be an object.")
            changes = literal_copy(changes)
            allowed = {
                key
                for key, field in state["schema"]["fields"].items()
                if field.get("operation_override") is True
            }
            if changes.keys() - allowed:
                raise PreferenceError(
                    "These settings do not permit operation-only overrides."
                )
            declaration = PreferenceDeclaration(
                scope.contribution,
                state["schema"]["fields"],
                application_keys=tuple(state["schema"]["application_keys"]),
                version=state["schema"]["version"],
            )
            overrides = {**state["overrides"], **changes}
            values, defaults = declaration.validate(overrides, state["application"])
            return {
                **state,
                "values": values,
                "defaults": defaults,
                "overrides": overrides,
                "operation_overrides": changes,
                "durable_writes": False,
                "effective": "captured_operation",
            }
        if name == "preferences.describe":
            return self.describe(scope)
        raise PreferenceError("Unknown plugin preferences query.")

    def command(
        self,
        name: str,
        payload: dict[str, Any] | None = None,
        *,
        command_id: str | None = None,
    ) -> dict[str, Any]:
        """Validate a bounded mutation and commit it with a historical receipt."""
        name = name.strip().lower()
        request = literal_copy(dict(payload or {}))
        scope = self.scope(request)
        command_id = str(uuid4()) if command_id is None else command_id
        if (
            not isinstance(command_id, str)
            or not command_id.strip()
            or len(command_id) > 200
            or "\x00" in command_id
        ):
            raise PreferenceError("Invalid command identity.")
        operation = name.removeprefix("preferences.")
        replayed = self.manager.policy.replay(
            command_id, digest([operation, scope.payload(), request])
        )
        if replayed is not None:
            return replayed
        declaration = self.declaration(scope)
        application = self._application(declaration)
        keys = request.get("keys")
        if keys is not None and (
            not isinstance(keys, list)
            or any(
                not isinstance(key, str) or key not in declaration.document()["fields"]
                for key in keys
            )
        ):
            raise PreferenceError("Reset requires declared preference keys.")

        def validate(values: dict[str, Any]) -> None:
            declaration.validate(values, application)
            if application != self._application(declaration):
                raise PreferenceError(
                    "Application preferences changed during validation.",
                    "configuration_conflict",
                )
            for field, actual in (
                ("schema_revision", digest(declaration.document())),
                ("application_revision", digest(application)),
            ):
                if field in request and request[field] != actual:
                    raise PreferenceError(
                        "Settings dependencies changed; refresh before writing.",
                        "configuration_conflict",
                    )

        return self._store(scope).change(
            scope,
            name.removeprefix("preferences."),
            request,
            command_id,
            validate,
        )

    def capture_provider(self, config) -> dict[str, Any]:
        """Pin effective provider settings with the canonical revision before queueing."""
        from LiuXin_alpha.plugins.management.models import (
            PluginManagementError,
            plugin_id,
        )
        from LiuXin_alpha.plugins.management.preference_profiles import (
            ProviderProfileStore,
        )
        from LiuXin_alpha.plugins.provider_host import standalone_preferences

        scope = PreferenceScope(
            plugin_id("provider", config.plugin), config.provider_id
        )
        try:
            declaration = self.declaration(scope)
        except (PreferenceError, PluginManagementError) as error:
            if error.code not in ("schema_unavailable", "plugin_unavailable"):
                raise
            # Older explicit factories retain their accepted options. They have
            # no declared shared preferences and cannot inherit application keys.
            document = (
                standalone_preferences(
                    config.plugin,
                    config.provider_id,
                    config.options,
                    revision=config.revision,
                )
                .snapshot()
                .document()
            )
            state = ProviderProfileStore(
                self.manager.sources, self.manager.policy
            ).read(scope)
            document["target"]["profile"] = state["profile"]
            document["selection_revision"] = state["selection_revision"]
        else:
            document = self.describe(scope)
            declaration.validate(document["overrides"], document["application"])
        if document["revision"] != config.revision:
            raise PreferenceError(
                "Provider settings changed during capture.", "configuration_conflict"
            )
        return document

    def client(self, scope: PreferenceScope):
        """Compose a live client before application resources or a catalogue open."""
        from LiuXin_alpha.plugins.preferences import PluginPreferencesClient

        return PluginPreferencesClient(self, scope)

    def open_provider(self, instance: str):
        """Open a managed source with a live Core client bound before its factory runs.

        The instance keeps its admitted options until reopened. Client writes
        persist future settings; refreshing the client's view is explicit.
        """
        from LiuXin_alpha.plugins.management.models import plugin_id

        config = self.manager.sources.get(instance)
        client = self.client(
            PreferenceScope(plugin_id("provider", config.plugin), instance)
        )
        if client.snapshot().revision != config.revision:
            raise PreferenceError(
                "Provider settings changed during composition.",
                "configuration_conflict",
            )
        self.declaration(client.scope).validate(
            client.snapshot().document()["overrides"], client.application
        )
        return self.manager.sources.open(
            instance, config.revision, config.snapshot, preferences=client
        )

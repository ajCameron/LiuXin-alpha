"""Provide the format-neutral lifecycle base for loadable LiuXin plugins."""

from __future__ import annotations

import pathlib
import sys
import typing as _typing
import zipfile
from collections.abc import Callable, Iterator, Mapping
from contextlib import ExitStack, contextmanager, nullcontext
from threading import RLock
from typing import Any

from LiuXin_alpha_plugins.api.application import PluginHostUnavailable
from LiuXin_alpha_plugins.application import (
    PluginBase,
    current_plugin_services,
    plugin_services,
)
from LiuXin_alpha_plugins.application import (
    PluginPreferences as PluginPreferences,
)

from LiuXin_alpha.plugins.lifecycle import callback_scope
from LiuXin_alpha.utils.libraries.calibre_zipfile import ZipFile as LiuXinZipFile
from LiuXin_alpha.utils.localization import trans as _
from LiuXin_alpha.utils.ptempfiles import PersistentTemporaryFile, TemporaryDirectory

__license__ = "GPL v3"
__copyright__ = "2008, Kovid Goyal <kovid at kovidgoyal.net>"


class _PluginRuntime:
    def __init__(
        self, services: Mapping[str, Callable[..., Any]] | None = None
    ) -> None:
        self._services = dict(services or {})

    def _call(self, name: str, *args: Any, **kwargs: Any) -> Any:
        try:
            callback = self._services[name]
        except KeyError:
            raise PluginHostUnavailable(
                f"The owning host did not supply {name}"
            ) from None
        return callback(*args, **kwargs)

    def initialize_plugin(self, plugin: Any) -> None:
        plugin._operation_lock = RLock()
        plugin._resource_contexts: list[ExitStack] = []
        plugin._active_operations = 0
        plugin._retired = False

    def retire(self, plugin: Any) -> None:
        """Stop admitting work and call the shutdown hook at most once.

        Waiting for an operation does not cancel it. A failed shutdown leaves the
        instance retired; hosts must report the failure rather than reuse it.
        """
        with plugin._zip_execution(current=False), plugin._operation_lock:
            if plugin._retired:
                return
            if plugin._resource_contexts or plugin._active_operations:
                raise RuntimeError("Cannot retire a plugin from its own operation.")
            plugin._retired = True
            with callback_scope():
                plugin.shutdown()

    def _zip_execution(self, plugin: Any, *, current: bool = True):
        """Use the compatibility loader's admission lock only for ZIP classes."""
        if getattr(type(plugin), "__liuxin_zip_generation__", None) is None:
            return nullcontext()
        from LiuXin_alpha.plugins.zipplugin import loader

        return loader.execution(type(plugin), current=current)

    @contextmanager
    def operation(self, plugin: Any, **attributes: Any) -> Iterator[Plugin]:
        """Serialize a synchronous call and restore its temporary attributes.

        Reentrant calls restore the enclosing call's state. Hosts must use this
        boundary when invoking shared instances; direct method calls are the
        caller's responsibility. Asynchronous plugins need a separate async host.
        """
        with (
            plugin_services(self),
            plugin._zip_execution(),
            plugin._operation_lock,
            callback_scope(),
        ):
            if plugin._retired:
                raise RuntimeError("Plugin instance has been retired.")
            missing = object()
            previous = {name: plugin.__dict__.get(name, missing) for name in attributes}
            plugin._active_operations += 1
            try:
                for name, value in attributes.items():
                    setattr(plugin, name, value)
                with plugin:
                    yield plugin
            finally:
                try:
                    for name, value in previous.items():
                        if value is missing:
                            plugin.__dict__.pop(name, None)
                        else:
                            setattr(plugin, name, value)
                finally:
                    plugin._active_operations -= 1

    def load_resources(self, plugin: Any, names: list[str]) -> dict[str, bytes]:
        """Load selected resources from a ZIP-backed plugin."""
        if plugin.plugin_path is None:
            raise ValueError("This plugin was not loaded from a ZIP file")
        resources: dict[str, bytes] = {}
        with zipfile.ZipFile(plugin.plugin_path, "r") as plugin_zip:
            for candidate in plugin_zip.namelist():
                if candidate in names:
                    resources[candidate] = plugin_zip.read(candidate)
        return resources

    @staticmethod
    def temporary_file(suffix: str) -> PersistentTemporaryFile:
        """Create a persistent temporary file for plugin output."""
        return PersistentTemporaryFile(suffix)

    def __enter__(self, plugin: Any, *args: Any, **kwargs: Any) -> None:
        """Admit a synchronous call and expose ZIP resources until its matching exit."""
        resources = ExitStack()
        resources.enter_context(plugin._zip_execution())
        resources.enter_context(callback_scope())
        plugin._operation_lock.acquire()
        try:
            if plugin._retired:
                raise RuntimeError("Plugin instance has been retired.")
            if plugin.plugin_path is not None:
                with LiuXinZipFile(plugin.plugin_path) as plugin_zip:
                    extensions = {
                        name.rpartition(".")[-1].lower()
                        for name in plugin_zip.namelist()
                    }
                    if extensions.intersection({"pyd", "so", "dll", "dylib"}):
                        path = resources.enter_context(
                            TemporaryDirectory("plugin_unzip")
                        )
                        plugin_zip.extractall(path)
                    else:
                        path = str(plugin.plugin_path)
                entry = _ResourcePath(path)
                sys.path.insert(0, entry)
                resources.callback(_remove_resource_path, entry)
            plugin._resource_contexts.append(resources)
        except BaseException:
            try:
                resources.close()
            finally:
                plugin._operation_lock.release()
            raise

    def __exit__(self, plugin: Any, *args: Any) -> None:
        """Release exactly this context's resources, including after a failed call."""
        try:
            plugin._resource_contexts.pop().__exit__(*args)
        finally:
            plugin._operation_lock.release()

    def preferences(self, plugin):
        from LiuXin_alpha.plugins.management.models import plugin_id
        from LiuXin_alpha.plugins.preferences.host import initializing_preferences

        return initializing_preferences(plugin_id("application", plugin.name))

    def conversion_InputFormatPlugin_call(
        self,
        plugin: Any,
        stream: _typing.Any,
        options: _typing.Any,
        file_ext: _typing.Any,
        log: _typing.Any,
        accelerators: _typing.Any,
        output_dir: _typing.Any,
    ) -> _typing.Any:
        """Delegate to the services supplied by the owning composition."""
        return self._call(
            "conversion_InputFormatPlugin_call",
            plugin,
            stream,
            options,
            file_ext,
            log,
            accelerators,
            output_dir,
        )

    def metadata_sources_Source_get_prefs(self, plugin: Any):
        """Delegate to the services supplied by the owning composition."""
        return self._call("metadata_sources_Source_get_prefs", plugin)

    def metadata_sources_Source_user_agent(self, plugin: Any):
        """Delegate to the services supplied by the owning composition."""
        return self._call("metadata_sources_Source_user_agent", plugin)

    def metadata_sources_Source_create_browser(self, plugin: Any):
        """Delegate to the services supplied by the owning composition."""
        return self._call("metadata_sources_Source_create_browser", plugin)

    def metadata_sources_Source_identify_results_keygen(
        self,
        plugin: Any,
        title=None,
        authors=None,
        identifiers={},  # noqa: B006 - legacy service signature
    ):
        """Delegate to the services supplied by the owning composition."""
        return self._call(
            "metadata_sources_Source_identify_results_keygen",
            plugin,
            title,
            authors,
            identifiers,
        )

    def native_families_CatalogPlugin_search_sort_db(self, plugin: Any, db, opts):
        """Delegate to the services supplied by the owning composition."""
        return self._call(
            "native_families_CatalogPlugin_search_sort_db", plugin, db, opts
        )

    def native_families_CatalogPlugin_get_output_fields(
        self, plugin: Any, db, opts
    ) -> list[str]:
        """Delegate to the services supplied by the owning composition."""
        return self._call(
            "native_families_CatalogPlugin_get_output_fields", plugin, db, opts
        )

    def native_families_CatalogPlugin_initialize(self, plugin: Any) -> None:
        """Delegate to the services supplied by the owning composition."""
        return self._call("native_families_CatalogPlugin_initialize", plugin)

    def native_families_InterfaceActionBase_load_actual_plugin(self, plugin: Any, gui):
        """Delegate to the services supplied by the owning composition."""
        return self._call(
            "native_families_InterfaceActionBase_load_actual_plugin", plugin, gui
        )

    def native_families_PreferencesPlugin_create_widget(self, plugin: Any, parent=None):
        """Delegate to the services supplied by the owning composition."""
        return self._call(
            "native_families_PreferencesPlugin_create_widget", plugin, parent
        )

    def native_families_StoreBase_load_actual_plugin(self, plugin: Any, gui):
        """Delegate to the services supplied by the owning composition."""
        return self._call("native_families_StoreBase_load_actual_plugin", plugin, gui)

    def source_log_exception(self, *args):
        """Delegate to the services supplied by the owning composition."""
        return self._call("source_log_exception", *args)


class _ResourcePath(str):
    """Give each temporary sys.path insertion a distinct identity."""


def _remove_resource_path(entry: str) -> None:
    for index, path in enumerate(sys.path):
        if path is entry:
            del sys.path[index]
            break


class Plugin(PluginBase):
    """Compatibility constructor supplying LiuXin's native runtime services."""

    description = _("Does absolutely nothing")
    author = _("Unknown")
    plugin_type = _("Base")

    def __init__(self, plugin_path: str | pathlib.Path | None) -> None:
        with plugin_services(current_plugin_services() or _PluginRuntime()):
            super().__init__(plugin_path)

    @staticmethod
    def temporary_file(suffix: str) -> PersistentTemporaryFile:
        return PersistentTemporaryFile(suffix)

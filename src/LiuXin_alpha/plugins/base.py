"""Provide the format-neutral lifecycle base for loadable LiuXin plugins."""

from __future__ import annotations

import pathlib
import sys
import zipfile
from collections.abc import Iterator
from contextlib import ExitStack, contextmanager, nullcontext
from threading import RLock
from typing import Any

from LiuXin_alpha.plugins.lifecycle import callback_scope
from LiuXin_alpha.utils.libraries.calibre_zipfile import ZipFile as LiuXinZipFile
from LiuXin_alpha.utils.localization import trans as _
from LiuXin_alpha.utils.ptempfiles import PersistentTemporaryFile, TemporaryDirectory

__license__ = "GPL v3"
__copyright__ = "2008, Kovid Goyal <kovid at kovidgoyal.net>"


class PluginPreferences:
    """Store the mutable preference defaults associated with one plugin instance."""

    def __init__(self) -> None:
        self.defaults: dict[str, Any] = {}


class Plugin:
    """Base lifecycle and resource contract shared by all LiuXin plugin families."""

    supported_platforms: list[str] = []
    name = "Trivial Plugin"
    version = (1, 0, 0)
    description = _("Does absolutely nothing")
    author = _("Unknown")
    priority = 1
    minimum_calibre_version = (0, 4, 118)
    can_be_disabled = True
    plugin_type = _("Base")
    preference_fields: dict[str, Any] | None = None
    preference_application_keys: tuple[str, ...] = ()
    preference_schema_version = 1

    def __init__(self, plugin_path: str | pathlib.Path | None) -> None:
        self.plugin_path = plugin_path
        self.site_customization: str | None = None
        self._operation_lock = RLock()
        self._resource_contexts: list[ExitStack] = []
        self._active_operations = 0
        self._retired = False
        from LiuXin_alpha.plugins.management.models import plugin_id
        from LiuXin_alpha.plugins.preferences.host import initializing_preferences

        self.settings = initializing_preferences(plugin_id("application", self.name))
        self.prefs = PluginPreferences()

    def initialize(self) -> None:
        """Initialize the plugin after discovery."""

    def shutdown(self) -> None:
        """Release instance resources, including resources from partial initialization.

        Hosts call this through ``retire`` after admitted synchronous operations
        finish. Implementations must tolerate incomplete initialization. This is
        separate from a format/archive's per-operation ``close`` method.
        """

    def retire(self) -> None:
        """Stop admitting work and call the shutdown hook at most once.

        Waiting for an operation does not cancel it. A failed shutdown leaves the
        instance retired; hosts must report the failure rather than reuse it.
        """
        with self._zip_execution(current=False), self._operation_lock:
            if self._retired:
                return
            if self._resource_contexts or self._active_operations:
                raise RuntimeError("Cannot retire a plugin from its own operation.")
            self._retired = True
            with callback_scope():
                self.shutdown()

    def _zip_execution(self, *, current: bool = True):
        """Use the compatibility loader's admission lock only for ZIP classes."""
        if getattr(type(self), "__liuxin_zip_generation__", None) is None:
            return nullcontext()
        from LiuXin_alpha.plugins.zipplugin import loader

        return loader.execution(type(self), current=current)

    @contextmanager
    def operation(self, **attributes: Any) -> Iterator[Plugin]:
        """Serialize a synchronous call and restore its temporary attributes.

        Reentrant calls restore the enclosing call's state. Hosts must use this
        boundary when invoking shared instances; direct method calls are the
        caller's responsibility. Asynchronous plugins need a separate async host.
        """
        with self._zip_execution(), self._operation_lock, callback_scope():
            if self._retired:
                raise RuntimeError("Plugin instance has been retired.")
            missing = object()
            previous = {name: self.__dict__.get(name, missing) for name in attributes}
            self._active_operations += 1
            try:
                for name, value in attributes.items():
                    setattr(self, name, value)
                with self:
                    yield self
            finally:
                try:
                    for name, value in previous.items():
                        if value is missing:
                            self.__dict__.pop(name, None)
                        else:
                            setattr(self, name, value)
                finally:
                    self._active_operations -= 1

    def config_widget(self) -> Any:
        """Return a custom configuration widget when the plugin provides one."""
        raise NotImplementedError

    def save_settings(self, config_widget: Any) -> None:
        """Persist settings supplied by a plugin configuration widget."""
        raise NotImplementedError

    def do_user_config(self, parent: Any = None) -> Any:
        """Run the environment-selected configuration interface."""
        raise NotImplementedError

    def pyqt5_do_user_config(self, parent: Any = None) -> Any:
        """Run the PyQt configuration interface."""
        raise NotImplementedError

    def command_line_do_user_config(self, parent: Any = None) -> Any:
        """Run the command-line configuration interface."""
        raise NotImplementedError

    def load_resources(self, names: list[str]) -> dict[str, bytes]:
        """Load selected resources from a ZIP-backed plugin."""
        if self.plugin_path is None:
            raise ValueError("This plugin was not loaded from a ZIP file")
        resources: dict[str, bytes] = {}
        with zipfile.ZipFile(self.plugin_path, "r") as plugin_zip:
            for candidate in plugin_zip.namelist():
                if candidate in names:
                    resources[candidate] = plugin_zip.read(candidate)
        return resources

    def customization_help(self, gui: bool = False) -> str:
        """Return help for the plugin's supported customization values."""
        raise NotImplementedError

    @staticmethod
    def temporary_file(suffix: str) -> PersistentTemporaryFile:
        """Create a persistent temporary file for plugin output."""
        return PersistentTemporaryFile(suffix)

    def is_customizable(self) -> bool:
        """Return whether the plugin implements customization help."""
        try:
            self.customization_help()
            return True
        except NotImplementedError:
            return False

    def __enter__(self, *args: Any, **kwargs: Any) -> None:
        """Admit a synchronous call and expose ZIP resources until its matching exit."""
        resources = ExitStack()
        resources.enter_context(self._zip_execution())
        resources.enter_context(callback_scope())
        self._operation_lock.acquire()
        try:
            if self._retired:
                raise RuntimeError("Plugin instance has been retired.")
            if self.plugin_path is not None:
                with LiuXinZipFile(self.plugin_path) as plugin_zip:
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
                        path = str(self.plugin_path)
                # A distinct object lets nested contexts remove their own entry,
                # even if a caller already had an equal path on sys.path.
                entry = _ResourcePath(path)
                sys.path.insert(0, entry)
                resources.callback(_remove_resource_path, entry)
            self._resource_contexts.append(resources)
        except BaseException:
            try:
                resources.close()
            finally:
                self._operation_lock.release()
            raise

    def __exit__(self, *args: Any) -> None:
        """Release exactly this context's resources, including after a failed call."""
        try:
            self._resource_contexts.pop().__exit__(*args)
        finally:
            self._operation_lock.release()

    def cli_main(self, args: Any) -> None:
        """Run the plugin command-line entry point when implemented."""
        raise NotImplementedError(
            f"The {self.name} plugin has no command line interface"
        )


class _ResourcePath(str):
    """Give each temporary sys.path insertion a distinct identity."""


def _remove_resource_path(entry: str) -> None:
    for index, path in enumerate(sys.path):
        if path is entry:
            del sys.path[index]
            break

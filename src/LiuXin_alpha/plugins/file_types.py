"""Passive file-hook and metadata-I/O contracts for loadable plugins.

These contracts describe streams and lifecycle hooks, without discovering
providers or importing format implementations, persistence, or application UI.
"""

from __future__ import annotations

import pathlib
from typing import Any, BinaryIO

from LiuXin_alpha_plugins.application import current_plugin_services, plugin_services

from LiuXin_alpha.constants import CALIBRE_NUMERIC_VERSION as calibre_numeric_version
from LiuXin_alpha.plugins.base import Plugin, _PluginRuntime
from LiuXin_alpha.utils.localization import trans as _

__license__ = "GPL v3"
__copyright__ = "2008, Kovid Goyal <kovid at kovidgoyal.net>"
from LiuXin_alpha_plugins.file_hooks import FileTypePluginBase as _SDKFileTypePlugin


class FileTypePlugin(_SDKFileTypePlugin, Plugin):
    """Compatibility adapter for the SDK-owned FileTypePluginBase."""

    def __init__(self, plugin_path):
        with plugin_services(current_plugin_services() or _PluginRuntime()):
            super().__init__(plugin_path)

    plugin_type = _("File plugin_type")


from LiuXin_alpha_plugins.file_hooks import (
    MetadataReaderMixinBase as _SDK_MetadataReaderPlugin,
)


class _MetadataReaderPlugin(_SDK_MetadataReaderPlugin):
    """Compatibility adapter for the SDK-owned MetadataReaderMixinBase."""

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        with plugin_services(current_plugin_services() or _PluginRuntime()):
            super().__init__(*args, **kwargs)

    version = calibre_numeric_version
    plugin_type = _("Metadata reader")


from LiuXin_alpha_plugins.file_hooks import (
    MetadataReaderPluginBase as _SDKMetadataReaderPlugin,
)


class MetadataReaderPlugin(_SDKMetadataReaderPlugin, Plugin, _MetadataReaderPlugin):
    """Compatibility adapter for the SDK-owned MetadataReaderPluginBase."""

    def __init__(
        self, plugin_path: str | pathlib.Path | None, *args: Any, **kwargs: Any
    ) -> None:
        with plugin_services(current_plugin_services() or _PluginRuntime()):
            super().__init__(plugin_path, *args, **kwargs)


from LiuXin_alpha_plugins.file_hooks import (
    MetadataWriterPluginBase as _SDKMetadataWriterPlugin,
)


class MetadataWriterPlugin(_SDKMetadataWriterPlugin, Plugin):
    """Compatibility adapter for the SDK-owned MetadataWriterPluginBase."""

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        with plugin_services(current_plugin_services() or _PluginRuntime()):
            super().__init__(*args, **kwargs)

    version = calibre_numeric_version
    plugin_type = _("Metadata writer")

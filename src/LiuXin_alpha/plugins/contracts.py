"""
Define application plugin families and their retained resource contracts.

Generic lifecycle and file contracts live in ``plugins.base`` and
``plugins.file_types``. Conversion contracts belong to ``file_formats``.
This module houses application-specific families formerly defined by customize.

Example:
    Exercise   init   through a consuming regression::

        python -m pytest -q tests/plugins/test_plugin_base.py
"""

from __future__ import annotations, print_function, with_statement

import importlib
import os
import pathlib
import sys
import zipfile
from copy import deepcopy
from datetime import datetime
from typing import (
    Any,
    BinaryIO,
    ClassVar,
    Iterable,
    Literal,
    NamedTuple,
    Optional,
    Protocol,
    Tuple,
    TypeVar,
    Union,
    runtime_checkable,
)

from LiuXin_alpha_plugins.application import current_plugin_services, plugin_services

from LiuXin_alpha.constants import CALIBRE_NUMERIC_VERSION as calibre_numeric_version
from LiuXin_alpha.constants import CALIBRE_NUMERIC_VERSION as numeric_version
from LiuXin_alpha.errors import InvalidPlugin, PluginNotFound
from LiuXin_alpha.plugins.base import _PluginRuntime
from LiuXin_alpha.preferences import preferences
from LiuXin_alpha.utils.libraries.liuxin_six import six_unicode
from LiuXin_alpha.utils.localization import _
from LiuXin_alpha.utils.logging import default_log
from LiuXin_alpha.utils.which_os import isosx, iswindows


class Base:
    """
    Provide the base contract for validated ebook processing.

    Example:
        Exercise Base through a consuming regression::

            python -m pytest -q tests/plugins/test_plugin_base.py
    """

    ...


T = TypeVar("T", bound=Base)
platform = "linux"
if iswindows:
    platform = "windows"
elif isosx:
    platform = "osx"
__license__ = "GPL v3"
__copyright__ = "2008, Kovid Goyal <kovid at kovidgoyal.net>"
from LiuXin_alpha.plugins.base import Plugin, PluginPreferences
from LiuXin_alpha.plugins.file_types import (
    FileTypePlugin,
    MetadataReaderPlugin,
    MetadataWriterPlugin,
    _MetadataReaderPlugin,
)


def _native_families_CatalogPlugin_search_sort_db(self, db, opts):
    """
    Generate a catalog off a db search.

    Example:
        Exercise CatalogPlugin.search sort db through a consuming regression::

            python -m pytest -q tests/plugins/test_plugin_base.py


    :param db: Value supplied for db under the utility contract.
    :param opts: Value supplied for opts under the utility contract.
    :return: The normalized value, metadata record, path, stream result or collection
        described above.
    """
    from LiuXin_alpha.databases.utils import get_data_as_dict

    db.search(opts.search_text)
    if opts.sort_by:
        db.sort(opts.sort_by, True)
    return get_data_as_dict(ids=opts.ids)


def _native_families_CatalogPlugin_get_output_fields(self, db, opts) -> list[str]:
    """
    Returns a list of the requested fields.

    Example:
        Exercise CatalogPlugin.get output fields through a consuming regression::

            python -m pytest -q tests/plugins/test_plugin_base.py


    :param db: Value supplied for db under the utility contract.
    :param opts: Value supplied for opts under the utility contract.
    :return: The normalized value, metadata record, path, stream result or collection
        described above.
    """
    all_std_fields = {
        "author_sort",
        "authors",
        "comments",
        "cover",
        "formats",
        "id",
        "isbn",
        "library_name",
        "ondevice",
        "pubdate",
        "publisher",
        "rating",
        "series_index",
        "series",
        "size",
        "tags",
        "timestamp",
        "title_sort",
        "title",
        "uuid",
        "languages",
        "identifiers",
    }
    all_custom_fields = set(db.custom_field_keys())
    for field in list(all_custom_fields):
        fm = db.field_metadata[field]
        if fm["datatype"] == "series":
            all_custom_fields.add(field + "_index")
    all_fields = all_std_fields.union(all_custom_fields)
    if opts.fields != "all":
        of = [x.strip() for x in opts.fields.split(",")]
        requested_fields = set(of)
        if requested_fields - all_fields:
            from LiuXin_alpha.utils.calibre.library import current_library_name

            invalid_fields = sorted(list(requested_fields - all_fields))
            err_str = "invalid --fields specified: %s" % ", ".join(invalid_fields)
            err_str += "available fields in '%s': %s" % (
                current_library_name(),
                ", ".join(sorted(list(all_fields))),
            )
            default_log.error(err_str)
            raise ValueError("unable to generate catalog with specified fields")
        fields = [x for x in of if x in all_fields]
    else:
        fields = sorted(all_fields, key=self._field_sorter)
    if not opts.connected_device["is_device_connected"] and "ondevice" in fields:
        fields.pop(int(fields.index("ondevice")))
    return fields


def _native_families_CatalogPlugin_initialize(self) -> None:
    """
    If plugin is not a built-in, copy the plugin's .ui and .py files from the zip file to $TMPDIR.

    Example:
        Exercise CatalogPlugin.initialize through a consuming regression::

            python -m pytest -q tests/plugins/test_plugin_base.py


    :return: None; the operation mutates state, writes output or performs cleanup in
        place.
    """
    from LiuXin_alpha.plugins.builtins.registry import plugins as builtin_plugins
    from LiuXin_alpha.plugins.configuration import config
    from LiuXin_alpha.utils.ptempfiles import PersistentTemporaryDirectory

    if (
        not type(self) in builtin_plugins
        and self.name not in config["disabled_plugins"]
    ):
        files_to_copy = ["%s.%s" % (self.name.lower(), ext) for ext in ["ui", "py"]]
        resources = zipfile.ZipFile(self.plugin_path, "r")
        if self.resources_path is None:
            self.resources_path = PersistentTemporaryDirectory(
                "_plugin_resources", prefix=""
            )
        for file in files_to_copy:
            try:
                resources.extract(file, self.resources_path)
            except:
                print(
                    " plugins.contracts.CatalogPlugin.initialize(): %s not found in %s"
                    % (file, os.path.basename(self.plugin_path))
                )
                continue
        resources.close()


def _native_families_InterfaceActionBase_load_actual_plugin(self, gui):
    """
    This method must return the actual interface action plugin object.

    Example:
        Exercise InterfaceActionBase.load actual plugin through a consuming regression::

            python -m pytest -q tests/plugins/test_plugin_base.py


    :param gui: Value supplied for gui under the utility contract.
    :return: The normalized value, metadata record, path, stream result or collection
        described above.
    """
    ac = self.actual_plugin_
    if ac is None:
        mod, cls = self.actual_plugin.split(":")
        ac = getattr(importlib.import_module(mod), cls)(gui, self.site_customization)
        self.actual_plugin_ = ac
    return ac


def _native_families_PreferencesPlugin_create_widget(self, parent=None):
    """
    Create and return the actual Qt widget used for setting this group of preferences. The widget must implement the

    Example:
        Exercise PreferencesPlugin.create widget through a consuming regression::

            python -m pytest -q tests/plugins/test_plugin_base.py


    :param parent: Value supplied for parent under the utility contract.
    :return: The normalized value, metadata record, path, stream result or collection
        described above.
    """
    base, _, wc = self.config_widget.partition(":")
    if not wc:
        wc = "ConfigWidget"
    base = importlib.import_module(base)
    widget = getattr(base, wc)
    return widget(parent)


def _native_families_StoreBase_load_actual_plugin(self, gui):
    """
    This method must return the actual interface action plugin object.

    Example:
        Exercise StoreBase.load actual plugin through a consuming regression::

            python -m pytest -q tests/plugins/test_plugin_base.py


    :param gui: Value supplied for gui under the utility contract.
    :return: The normalized value, metadata record, path, stream result or collection
        described above.
    """
    mod, cls = self.actual_plugin.split(":")
    self.actual_plugin_object = getattr(importlib.import_module(mod), cls)(
        gui, self.name
    )
    return self.actual_plugin_object


from LiuXin_alpha_plugins.native_families import CatalogCLIOption as CatalogCLIOption
from LiuXin_alpha_plugins.native_families import CatalogPluginBase as _SDKCatalogPlugin
from LiuXin_alpha_plugins.native_families import ZipInfoLike as ZipInfoLike


class CatalogPlugin(_SDKCatalogPlugin, Plugin):
    """Compatibility adapter for the SDK-owned CatalogPluginBase."""

    def __init__(self, plugin_path):
        with plugin_services(
            current_plugin_services() or _PluginRuntime(FAMILY_SERVICES)
        ):
            super().__init__(plugin_path)

    plugin_type = _("Catalog generator")


from LiuXin_alpha_plugins.native_families import (
    InterfaceActionBase as _SDKInterfaceActionBase,
)


class InterfaceActionBase(_SDKInterfaceActionBase, Plugin):
    """Compatibility adapter for the SDK-owned InterfaceActionBase."""

    def __init__(self, *args, **kwargs):
        with plugin_services(
            current_plugin_services() or _PluginRuntime(FAMILY_SERVICES)
        ):
            super().__init__(*args, **kwargs)

    plugin_type = _("User Interface Action")


from LiuXin_alpha_plugins.native_families import (
    PreferencesPluginBase as _SDKPreferencesPlugin,
)


class PreferencesPlugin(_SDKPreferencesPlugin, Plugin):
    """Compatibility adapter for the SDK-owned PreferencesPluginBase."""

    def __init__(self, plugin_path):
        with plugin_services(
            current_plugin_services() or _PluginRuntime(FAMILY_SERVICES)
        ):
            super().__init__(plugin_path)

    plugin_type = _("Preferences")


from LiuXin_alpha_plugins.native_families import EbookStoreBase as _SDKStoreBase


class StoreBase(_SDKStoreBase, Plugin):
    """Compatibility adapter for the SDK-owned EbookStoreBase."""

    def __init__(self, plugin_path):
        with plugin_services(
            current_plugin_services() or _PluginRuntime(FAMILY_SERVICES)
        ):
            super().__init__(plugin_path)

    plugin_type = _("Store")
    description = _("An ebook store.")


from LiuXin_alpha_plugins.native_families import ViewerPluginBase as _SDKViewerPlugin


class ViewerPlugin(_SDKViewerPlugin, Plugin):
    """Compatibility adapter for the SDK-owned ViewerPluginBase."""

    def __init__(self, plugin_path):
        with plugin_services(
            current_plugin_services() or _PluginRuntime(FAMILY_SERVICES)
        ):
            super().__init__(plugin_path)

    plugin_type = _("Viewer")


from LiuXin_alpha_plugins.native_families import (
    LibraryClosedPluginBase as _SDKLibraryClosedPlugin,
)


class LibraryClosedPlugin(_SDKLibraryClosedPlugin, Plugin):
    """Compatibility adapter for the SDK-owned LibraryClosedPluginBase."""

    def __init__(self, plugin_path):
        with plugin_services(
            current_plugin_services() or _PluginRuntime(FAMILY_SERVICES)
        ):
            super().__init__(plugin_path)

    plugin_type = _("Library Closed")


from LiuXin_alpha_plugins.native_families import (
    EditBookToolPluginBase as _SDKEditBookToolPlugin,
)


class EditBookToolPlugin(_SDKEditBookToolPlugin, Plugin):
    """Compatibility adapter for the SDK-owned EditBookToolPluginBase."""

    def __init__(self, plugin_path):
        with plugin_services(
            current_plugin_services() or _PluginRuntime(FAMILY_SERVICES)
        ):
            super().__init__(plugin_path)

    plugin_type = _("Edit Book Tool")


from LiuXin_alpha_plugins.native_families import LiuXinPluginBase as _SDKLiuXinPlugin


class LiuXinPlugin(_SDKLiuXinPlugin, Plugin):
    """Compatibility adapter for the SDK-owned LiuXinPluginBase."""

    def __init__(self, plugin_path):
        with plugin_services(
            current_plugin_services() or _PluginRuntime(FAMILY_SERVICES)
        ):
            super().__init__(plugin_path)


from LiuXin_alpha_plugins.native_families import (
    MetadataTransformBase as _SDKMDInputTransform,
)


class MDInputTransform(_SDKMDInputTransform, LiuXinPlugin):
    """Compatibility adapter for the SDK-owned MetadataTransformBase."""


from LiuXin_alpha_plugins.native_families import (
    LXMetadataReaderPluginBase as _SDKLXMetadataReaderPlugin,
)


class LXMetadataReaderPlugin(_SDKLXMetadataReaderPlugin, LiuXinPlugin):
    """Compatibility adapter for the SDK-owned LXMetadataReaderPluginBase."""

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        with plugin_services(
            current_plugin_services() or _PluginRuntime(FAMILY_SERVICES)
        ):
            super().__init__(*args, **kwargs)


from LiuXin_alpha_plugins.native_families import ArchiveBase as _SDKArchive


class Archive(_SDKArchive, LiuXinPlugin):
    """Compatibility adapter for the SDK-owned ArchiveBase."""

    def __init__(
        self,
        file_path: Union[pathlib.Path, str],
        *,
        mode: Literal["r", "w", "a"],
        compression_flags=None,
        write_type: Optional[str] = None,
        password: str,
    ) -> None:
        with plugin_services(
            current_plugin_services() or _PluginRuntime(FAMILY_SERVICES)
        ):
            super().__init__(
                file_path,
                mode=mode,
                compression_flags=compression_flags,
                write_type=write_type,
                password=password,
            )


FAMILY_SERVICES = {
    "native_families_StoreBase_load_actual_plugin": _native_families_StoreBase_load_actual_plugin,
    "native_families_PreferencesPlugin_create_widget": _native_families_PreferencesPlugin_create_widget,
    "native_families_InterfaceActionBase_load_actual_plugin": _native_families_InterfaceActionBase_load_actual_plugin,
    "native_families_CatalogPlugin_initialize": _native_families_CatalogPlugin_initialize,
    "native_families_CatalogPlugin_get_output_fields": _native_families_CatalogPlugin_get_output_fields,
    "native_families_CatalogPlugin_search_sort_db": _native_families_CatalogPlugin_search_sort_db,
}

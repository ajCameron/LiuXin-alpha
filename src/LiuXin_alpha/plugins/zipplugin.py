#!/usr/bin/env python
# vim:fileencoding=UTF-8:ts=4:sw=4:sta:et:sts=4:ai

"""
Install and inspect customization plugins packaged as ZIP archives.

The module keeps compatibility policy, normalization and resource ownership explicit
for callers.

Example:
    Exercise zipplugin through a consuming regression::

        python -m pytest -q tests/plugins/test_plugin_base.py
"""

from __future__ import absolute_import, division, print_function, unicode_literals

import hashlib
import importlib
import os
import posixpath
import re
import threading
import zipfile
from builtins import map
from contextlib import contextmanager

try:
    import imp
except ModuleNotFoundError:
    import importlib
    import types

    class _ImpCompat(object):
        """
        Provide the impcompat contract for validated ebook processing.

        Example:
            Exercise  ImpCompat through a consuming regression::

                python -m pytest -q tests/plugins/test_plugin_base.py
        """

        @staticmethod
        def new_module(name):
            """
            Perform the new module operation under explicit file-format and conversion rules.

            Example:
                Exercise  ImpCompat.new module through a consuming regression::

                    python -m pytest -q tests/plugins/test_plugin_base.py


            :param name: Field, file, function or resource name addressed by the operation.
            :return: The normalized value, metadata record, path, stream result or collection
                described above.
            """
            return types.ModuleType(name)

        @staticmethod
        def reload(module):
            """
            Perform the reload operation under explicit file-format and conversion rules.

            Example:
                Exercise  ImpCompat.reload through a consuming regression::

                    python -m pytest -q tests/plugins/test_plugin_base.py


            :param module: Value supplied for module under the utility contract.
            :return: The normalized value, metadata record, path, stream result or collection
                described above.
            """
            return importlib.reload(module)

    imp = _ImpCompat()
import sys
from collections import OrderedDict
from functools import partial
from gettext import GNUTranslations
from io import BytesIO
from types import ModuleType
from typing import Any, Optional, Union

try:
    from past.builtins import basestring
except ModuleNotFoundError:
    basestring = str


from LiuXin_alpha.constants import CALIBRE_NUMERIC_VERSION as numeric_version
from LiuXin_alpha.errors import InvalidPlugin, PluginNotFound
from LiuXin_alpha.plugins.base import Plugin
from LiuXin_alpha.utils.which_os import isosx, iswindows

platform = "windows" if iswindows else "osx" if isosx else "linux"


from LiuXin_alpha.constants import as_unicode
from LiuXin_alpha.utils.libraries.liuxin_six import dict_itervalues, six_unicode

__license__ = "GPL v3"
__copyright__ = "2011, Kovid Goyal <kovid@kovidgoyal.net>"
__docformat__ = "restructuredtext en"


# PEP 302 based plugin loading mechanism, works around the bug in zipimport in
# python 2.x that prevents importing from zip files in locations whose paths
# have non ASCII characters


def get_resources(
    zfp: str, name_or_list_of_names: Union[str, list[str]]
) -> dict[str, bytes]:
    """
    Load resources from the plugin zip file

    Example:
        Exercise get resources through a consuming regression::

            python -m pytest -q tests/plugins/test_plugin_base.py


    :param zfp: Value supplied for zfp under the utility contract.
    :param name_or_list_of_names: Value supplied for name or list of names under the
        utility contract.
    :return: The normalized value, metadata record, path, stream result or collection
        described above.
    """
    names = name_or_list_of_names
    if isinstance(names, basestring):
        names = [
            names,
        ]

    ans = {}
    with zipfile.ZipFile(zfp) as zf:
        for file_name in names:
            try:
                ans[file_name] = zf.read(file_name)
            except:
                import traceback

                traceback.print_exc()
    if len(names) == 1:
        ans = ans.pop(names[0], None)

    return ans


_translations_cache: dict[str, Optional[GNUTranslations]] = {}


def load_translations(namespace: dict[str, Any], zfp: str) -> None:
    """
    Translations are stored in zip files and have to be loaded before use.

    Example:
        Exercise load translations through a consuming regression::

            python -m pytest -q tests/plugins/test_plugin_base.py


    :param namespace: Value supplied for namespace under the utility contract.
    :param zfp: Value supplied for zfp under the utility contract.
    :return: None; the operation mutates state, writes output or performs cleanup in
        place.
    """
    null = object()
    trans = _translations_cache.get(zfp, null)
    if trans is None:
        return
    if trans is null:
        from LiuXin_alpha.utils.localization import get_lang

        lang = get_lang()
        if not lang or lang == "en":  # performance optimization
            _translations_cache[zfp] = None
            return
        with zipfile.ZipFile(zfp) as zf:
            try:
                mo = zf.read("translations/%s.mo" % lang)
            except KeyError:
                mo = None  # No translations for this language present
        if mo is None:
            _translations_cache[zfp] = None
            return

        trans = _translations_cache[zfp] = GNUTranslations(BytesIO(mo))

    namespace["_"] = trans.gettext
    namespace["ngettext"] = trans.ngettext


class PluginLoader:
    """
    Class used to load a plugin stored in a zip file.

    Example:
        Exercise PluginLoader through a consuming regression::

            python -m pytest -q tests/plugins/test_plugin_base.py
    """

    def __init__(self) -> None:
        """
        Initialize and validate the pluginloader state.

        Example:
            Exercise PluginLoader.  init   through a consuming regression::

                python -m pytest -q tests/plugins/test_plugin_base.py


        :return: None; validated state is stored on the receiving object.
        """
        self.loaded_plugins: dict[
            str, tuple[str, OrderedDict[str, zipfile.ZipInfo | Any]]
        ] = {}
        self._archive_signatures: dict[str, tuple[str, str]] = {}
        self._classes: dict[str, type[Plugin]] = {}
        self._generations: dict[str, object] = {}
        self._lock = threading.RLock()
        self._identifier_pat = re.compile(r"[a-zA-Z][_0-9a-zA-Z]*")

        self.get_icons = self.get_icons_dummy

    @staticmethod
    def get_icons_dummy(
        zfp: str, name_or_list_of_names: Union[str, list[str]]
    ) -> dict[str, Any]:
        """
        This is intended to allow you to bundle icons for interfaces with your module.

        Example:
            Exercise PluginLoader.get icons dummy through a consuming regression::

                python -m pytest -q tests/plugins/test_plugin_base.py


        :param zfp: Value supplied for zfp under the utility contract.
        :param name_or_list_of_names: Value supplied for name or list of names under the
            utility contract.
        :return: None; the operation mutates state, writes output or performs cleanup in
            place.
        """

    def _get_actual_fullname(
        self, fullname: str
    ) -> tuple[Optional[str], Optional[str]]:
        """
        Return the name of the root of the plugin and the true name of the plugin.

        Example:
            Exercise PluginLoader. get actual fullname through a consuming regression::

                python -m pytest -q tests/plugins/test_plugin_base.py


        :param fullname: Value supplied for fullname under the utility contract.
        :return: The normalized value, metadata record, path, stream result or collection
            described above.
        """
        parts = fullname.split(".")
        if parts[0] == "calibre_plugins":
            if len(parts) == 1:
                return parts[0], None
            plugin_name = parts[1]
            with self._lock:
                names = self.loaded_plugins.get(plugin_name, None)
                if names is None:
                    raise ImportError("No plugin named %r loaded" % plugin_name)
                names = names[1]
                fullname = ".".join(parts[2:])
                if not fullname:
                    fullname = "__init__"
                if fullname in names:
                    return fullname, plugin_name
                if fullname + ".__init__" in names:
                    return fullname + ".__init__", plugin_name
        return None, None

    def find_spec(self, fullname: str, path: Any = None, target: Any = None) -> Any:
        """Expose the ZIP loader through Python's current import protocol."""
        from importlib.util import spec_from_loader

        actual, plugin_name = self._get_actual_fullname(fullname)
        if actual is None and plugin_name is None:
            return None
        is_package = actual in ("__init__", "calibre_plugins") or actual.endswith(
            ".__init__"
        )
        return spec_from_loader(fullname, self, is_package=is_package)

    def create_module(self, spec: Any) -> None:
        """Let the import machinery allocate the module before execution."""
        return None

    def exec_module(self, module: ModuleType) -> None:
        """Execute the archived module using the retained resource-aware loader."""
        self.load_module(module.__name__)

    def find_module(self, fullname: str, path: str = None) -> "Optional[PluginLoader]":
        """
        Locate a module and return an instance of the loader which can be used to load it.

        Example:
            Exercise PluginLoader.find module through a consuming regression::

                python -m pytest -q tests/plugins/test_plugin_base.py


        :param fullname: Value supplied for fullname under the utility contract.
        :param path: Filesystem path read, written, normalized or validated by the
            operation.
        :return: The normalized value, metadata record, path, stream result or collection
            described above.
        """
        fullname, plugin_name = self._get_actual_fullname(fullname)
        if fullname is None and plugin_name is None:
            return None
        return self

    def load_module(self, fullname: str) -> ModuleType:
        """
        Actually preform the load of the module - hopefully from within a zipfile.

        Example:
            Exercise PluginLoader.load module through a consuming regression::

                python -m pytest -q tests/plugins/test_plugin_base.py


        :param fullname: Value supplied for fullname under the utility contract.
        :return: The normalized value, metadata record, path, stream result or collection
            described above.
        """
        import_name, plugin_name = self._get_actual_fullname(fullname)
        if import_name is None and plugin_name is None:
            raise ImportError("No plugin named %r is loaded" % fullname)
        mod = sys.modules.setdefault(fullname, imp.new_module(fullname))
        mod.__file__ = "<calibre Plugin Loader>"
        mod.__loader__ = self

        if import_name.endswith(".__init__") or import_name in (
            "__init__",
            "calibre_plugins",
        ):
            # We have a package
            mod.__path__ = []

        if plugin_name is not None:
            # We have some actual code to load
            with self._lock:
                zfp, names = self.loaded_plugins.get(plugin_name, (None, None))
            if names is None:
                raise ImportError("No plugin named %r loaded" % plugin_name)
            zinfo = names.get(import_name, None)
            if zinfo is None:
                raise ImportError(
                    "Plugin %r has no module named %r" % (plugin_name, import_name)
                )
            with zipfile.ZipFile(zfp) as zf:
                try:
                    code = zf.read(zinfo)
                except:
                    # Maybe the zip file changed from under us
                    code = zf.read(zinfo.filename)
            compiled = compile(
                code,
                "calibre_plugins.%s.%s" % (plugin_name, import_name),
                "exec",
                dont_inherit=True,
            )
            mod.__dict__["get_resources"] = partial(get_resources, zfp)
            mod.__dict__["get_icons"] = partial(self.get_icons, zfp)
            mod.__dict__["load_translations"] = partial(
                load_translations, mod.__dict__, zfp
            )
            exec(compiled, mod.__dict__)

        return mod

    @contextmanager
    def transaction(self):
        """Restore the previous ZIP namespace if validation or publication aborts.

        Plugin execution uses the same reentrant lock. This restores loader and
        module publication, not arbitrary effects performed by trusted plugin code.
        """
        with self._lock:
            modules = {
                name: module
                for name, module in sys.modules.items()
                if name == "calibre_plugins" or name.startswith("calibre_plugins.")
            }
            namespaces = {
                name: dict(module.__dict__) for name, module in modules.items()
            }
            loaded = dict(self.loaded_plugins)
            signatures = dict(self._archive_signatures)
            classes = dict(self._classes)
            generations = dict(self._generations)
            try:
                yield
            except BaseException:
                for name in tuple(sys.modules):
                    if name == "calibre_plugins" or name.startswith("calibre_plugins."):
                        sys.modules.pop(name, None)
                for name, module in modules.items():
                    module.__dict__.clear()
                    module.__dict__.update(namespaces[name])
                sys.modules.update(modules)
                self.loaded_plugins.clear()
                self.loaded_plugins.update(loaded)
                self._archive_signatures = signatures
                self._classes = classes
                self._generations = generations
                raise

    @contextmanager
    def execution(self, plugin_type: type[Plugin], *, current: bool = True):
        """Pin a ZIP generation for one synchronous operation, including resources."""
        with self._lock:
            declaration = getattr(plugin_type, "__liuxin_zip_generation__", None)
            if current and declaration is not None:
                name, generation = declaration
                if self._generations.get(name) is not generation:
                    raise RuntimeError(
                        "ZIP plugin generation was replaced; reopen the plugin."
                    )
            yield

    def load(self, path_to_zip_file):
        """Validate and publish an entire ZIP module generation atomically."""
        with self.transaction():
            return self._load(path_to_zip_file)

    def _load(self, path_to_zip_file):
        """
        Load a plugin from a zip file.

        Example:
            Exercise PluginLoader.load through a consuming regression::

                python -m pytest -q tests/plugins/test_plugin_base.py


        :param path_to_zip_file: Value supplied for path to zip file under the utility
            contract.
        :return: The normalized value, metadata record, path, stream result or collection
            described above.
        """
        if not os.access(path_to_zip_file, os.R_OK):
            raise PluginNotFound("Cannot access %r" % path_to_zip_file)

        path_to_zip_file = os.path.abspath(path_to_zip_file)
        with open(path_to_zip_file, "rb") as source:
            signature = (
                path_to_zip_file,
                hashlib.file_digest(source, "sha256").hexdigest(),
            )

        with zipfile.ZipFile(path_to_zip_file) as zf:
            plugin_name = self._locate_code(zf, path_to_zip_file)

        if self._archive_signatures.get(plugin_name) == signature and (
            "calibre_plugins." + plugin_name in sys.modules
        ):
            return self._classes[plugin_name]

        try:
            plugin_module = "calibre_plugins.%s" % plugin_name
            for name in tuple(sys.modules):
                if name == plugin_module or name.startswith(plugin_module + "."):
                    del sys.modules[name]
            parent = sys.modules.get("calibre_plugins")
            if parent is not None:
                parent.__dict__.pop(plugin_name, None)
            m = importlib.import_module(plugin_module)
            plugin_classes = []
            for obj in dict_itervalues(m.__dict__):
                if (
                    isinstance(obj, type)
                    and issubclass(obj, PluginBase)
                    and obj.name != "Trivial Plugin"
                ):
                    plugin_classes.append(obj)
            if not plugin_classes:
                raise InvalidPlugin(
                    "No plugin class found in %s:%s"
                    % (as_unicode(path_to_zip_file), plugin_name)
                )
            if len(plugin_classes) > 1:
                plugin_classes.sort(
                    key=lambda c: (getattr(c, "__module__", None) or "").count(".")
                )

            ans = plugin_classes[0]

            if ans.minimum_calibre_version > numeric_version:
                raise InvalidPlugin(
                    "The plugin at %s needs a version of calibre >= %s"
                    % (
                        as_unicode(path_to_zip_file),
                        ".".join(map(six_unicode, ans.minimum_calibre_version)),
                    )
                )

            if platform not in ans.supported_platforms:
                raise InvalidPlugin(
                    "The plugin at %s cannot be used on %s"
                    % (as_unicode(path_to_zip_file), platform)
                )

            generation = object()
            ans.__liuxin_zip_generation__ = (plugin_name, generation)
            self._generations[plugin_name] = generation
            self._archive_signatures[plugin_name] = signature
            self._classes[plugin_name] = ans
            return ans
        except:
            with self._lock:
                del self.loaded_plugins[plugin_name]
            raise

    def _locate_code(self, zf: zipfile.ZipFile, path_to_zip_file: str) -> str:
        """
        Locate the code to load from within the plugin.

        Example:
            Exercise PluginLoader. locate code through a consuming regression::

                python -m pytest -q tests/plugins/test_plugin_base.py


        :param zf: Value supplied for zf under the utility contract.
        :param path_to_zip_file: Value supplied for path to zip file under the utility
            contract.
        :return: The normalized value, metadata record, path, stream result or collection
            described above.
        """
        names = [x for x in zf.namelist()]
        names = [x[1:] if x[0] == "/" else x for x in names]

        plugin_name = None
        for name in names:
            name, ext = posixpath.splitext(name)
            if name.startswith("plugin-import-name-") and ext == ".txt":
                plugin_name = name.rpartition("-")[-1]

        if plugin_name is None:
            c = 0
            while True:
                c += 1
                plugin_name = "dummy%d" % c
                if plugin_name not in self.loaded_plugins:
                    break
        else:
            if self._identifier_pat.match(plugin_name) is None:
                raise InvalidPlugin(
                    (
                        "The plugin at %r uses an invalid import name: %r"
                        % (path_to_zip_file, plugin_name)
                    )
                )

        pynames = [_ for _ in names if _.endswith(".py")]

        candidates = [
            posixpath.dirname(_) for _ in pynames if _.endswith("/__init__.py")
        ]
        candidates.sort(key=lambda x: x.count("/"))
        valid_packages = set()

        for candidate in candidates:
            parts = candidate.split("/")
            parent = ".".join(parts[:-1])
            if parent and parent not in valid_packages:
                continue
            valid_packages.add(".".join(parts))

        names = OrderedDict()

        for candidate in pynames:
            parts = posixpath.splitext(candidate)[0].split("/")
            package = ".".join(parts[:-1])
            if package and package not in valid_packages:
                continue
            name = ".".join(parts)
            names[name] = zf.getinfo(candidate)

        # Legacy plugins
        if "__init__" not in names:
            for name in list(names.keys()):
                if "." not in name and name.endswith("plugin"):
                    names["__init__"] = names[name]
                    break

        if "__init__" not in names:
            raise InvalidPlugin(
                (
                    "The plugin in %r is invalid. It does not "
                    "contain a top-level __init__.py file"
                )
                % path_to_zip_file
            )

        with self._lock:
            self.loaded_plugins[plugin_name] = (path_to_zip_file, names)

        return plugin_name


loader = PluginLoader()
# Todo: Really not sure what this is doing, or if it's working as intended
sys.meta_path.insert(0, loader)

from LiuXin_alpha_plugins.application import PluginBase

"""Process-owned plugin configuration, independent of application composition.

The module singleton captures the component directory at import. Refreshing its
proxy rereads that same file; selecting another Core profile does not relocate it
or reconfigure the process plugin registry. Use separate processes for distinct
plugin registries. Application preferences remain separately context-scoped.
"""

from __future__ import annotations

from pathlib import Path
from threading import RLock

from LiuXin_alpha.plugins.base import Plugin
from LiuXin_alpha.utils.config.config_base import Config, ConfigProxy
from LiuXin_alpha.utils.localization import trans as _

__license__ = "GPL v3"
__copyright__ = "2008, Kovid Goyal <kovid at kovidgoyal.net>"


def _config() -> ConfigProxy:
    """
    Return a ConfigProxy for the config - customized with the plugin information.

    Example:
        Exercise  config through a consuming regression::

            python -m pytest -q tests/plugins/test_plugin_base.py


    :return: The normalized value, metadata record, path, stream result or collection
        described above.
    """
    c = Config("customize")
    c.add_opt("plugins", default={}, help=_("Installed plugins"))
    c.add_opt("filetype_mapping", default={}, help=_("Mapping for filetype plugins"))
    c.add_opt("plugin_customization", default={}, help=_("Local plugin customization"))
    c.add_opt("disabled_plugins", default=set([]), help=_("Disabled plugins"))
    c.add_opt("enabled_plugins", default=set([]), help=_("Enabled plugins"))

    return ConfigProxy(c)


config = _config()
_configuration_stamp: tuple[object, ...] | None = None
_configuration_lock = RLock()


def refresh_configuration() -> None:
    """Notice external edits while retaining this process's captured file owner."""
    global _configuration_stamp
    path = getattr(config, "configuration_path", None)
    if path is None:
        return
    with _configuration_lock:
        try:
            stat = Path(path).stat()
            stamp = (id(config), path, stat.st_mtime_ns, stat.st_size, stat.st_ino)
        except FileNotFoundError:
            stamp = (id(config), path, None)
        if stamp != _configuration_stamp:
            config.refresh()
            _configuration_stamp = stamp


def configuration_directory() -> str:
    """Return this process registry's captured owner, independent of Core scopes."""
    return str(config.configuration_directory)


def name_is_disabled(name: str) -> bool:
    """Check policy before importing or initializing a named contribution."""
    refresh_configuration()
    return name not in config["enabled_plugins"] and (
        name in config["disabled_plugins"] or name in default_disabled_plugins
    )


default_disabled_plugins = frozenset(
    [
        "Overdrive",
        "Douban Books",
        "OZON.ru",
        "Edelweiss",
        "Google Images",
        "Big Book Search",
        # Fixed-rule PDF readers; "Read PDF metadata" follows the preference instead.
        "Read PDF metadata (newest source wins)",
        "Read PDF metadata (calibre's rule)",
        "Read PDF metadata (Info and XMP together)",
    ]
)


def is_disabled(plugin: Plugin) -> bool:
    """
    Is the given plugin disable?

    Example:
        Exercise is disabled through a consuming regression::

            python -m pytest -q tests/plugins/test_plugin_base.py


    :param plugin: Value supplied for plugin under the utility contract.
    :return: True when the documented condition holds; otherwise False.
    """
    return name_is_disabled(plugin.name)


def customize_plugin(plugin: Plugin, custom: str) -> None:
    """
    Update config with customization for the given plugin.

    Example:
        Exercise customize plugin through a consuming regression::

            python -m pytest -q tests/plugins/test_plugin_base.py


    :param plugin: Value supplied for plugin under the utility contract.
    :param custom: Value supplied for custom under the utility contract.
    :return: None; the operation mutates state, writes output or performs cleanup in
        place.
    """
    d = config["plugin_customization"]
    d[plugin.name] = custom.strip()
    config["plugin_customization"] = d


def plugin_customization(plugin: Plugin) -> str:
    """
    Return the customisation string for the given plugin.

    Example:
        Exercise plugin customization through a consuming regression::

            python -m pytest -q tests/plugins/test_plugin_base.py


    :param plugin: Value supplied for plugin under the utility contract.
    :return: The normalized value, metadata record, path, stream result or collection
        described above.
    """
    refresh_configuration()
    return config["plugin_customization"].get(plugin.name, "")

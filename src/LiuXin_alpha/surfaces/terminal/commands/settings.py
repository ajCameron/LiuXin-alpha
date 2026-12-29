"""
Show and change this library's settings.

Example:
    ``settings`` lists them, ``settings cover_store default`` changes one, and
    ``settings cover_store --reset`` puts it back.
"""

from __future__ import annotations

from typing import Any

from LiuXin_alpha_plugins.api.terminal.commands import TerminalCommandAPI

from LiuXin_alpha.core.library_settings import LIBRARY_SETTINGS


class SettingsCommand(TerminalCommandAPI):
    """
    List, show, change or reset the settings in ``LIBRARY_SETTINGS``.

    Example:
        >>> SettingsCommand().name
        'settings'
    """

    name = "settings"
    aliases = ("setting",)
    summary = "Show or change this library's settings."
    usage = "settings [name [value | --reset]]"

    def execute(self, browser: Any, args: list[str]) -> bool:
        """
        List every setting, or show, change or reset one.

        Example:
            >>> from unittest.mock import Mock
            >>> host = Mock()
            >>> host.execute_core_query.return_value = {"exists": False, "value": None}
            >>> SettingsCommand().execute(host, [])
            True
            >>> host.emit.call_args_list[0].args[0]
            'cover_store = book (not set)'


        :param browser: Terminal host which talks to Core.
        :param args: Setting name and new value; a value may have several words.
        :return: True, so that the terminal carries on.
        """
        if not args:
            for name in LIBRARY_SETTINGS:
                self._show(browser, name)
            return True
        name, words = args[0], args[1:]
        if name not in LIBRARY_SETTINGS:
            known = ", ".join(LIBRARY_SETTINGS)
            browser.emit(f"No setting is called {name!r}. There are: {known}.")
            return True
        if words == ["--reset"]:
            browser.execute_core_command("preferences.delete", payload={"key": name})
        elif words:
            browser.execute_core_command(
                "preferences.set", payload={"key": name, "value": " ".join(words)}
            )
        self._show(browser, name)
        return True

    def _show(self, browser: Any, name: str) -> None:
        """
        Print one setting's value, what it decides and what it can be.

        Example:
            >>> SettingsCommand()._show(host, "cover_store")  # doctest: +SKIP


        :param browser: Terminal host which talks to Core.
        :param name: The setting.
        :return: None.
        """
        setting = LIBRARY_SETTINGS[name]
        found = browser.execute_core_query("preferences.get", payload={"key": name})
        value = found["value"] if found["exists"] else f"{setting.default} (not set)"
        browser.emit(f"{name} = {value}")
        browser.emit(f"  {setting.summary}")
        for choice in setting.choices:
            browser.emit(f"  - {choice}")


__all__ = ["SettingsCommand"]

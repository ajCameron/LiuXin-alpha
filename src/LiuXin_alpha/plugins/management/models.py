"""Public management descriptions and operator-facing errors."""

from liuxin_alpha_plugins.registry.models import PluginDescription, plugin_id

__all__ = ("PluginDescription", "PluginManagementError", "plugin_id")


class PluginManagementError(ValueError):
    """A safe operator-facing rejection with a stable transport error code."""

    def __init__(self, message: str, code: str = "invalid_payload") -> None:
        super().__init__(message)
        self.code = code

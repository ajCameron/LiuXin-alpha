"""Describe the retired calibre device family without importing removed modules.

The device implementation package is absent. Availability is explicit in plugin
management; this declaration cannot be enabled into a working device integration.
"""

from LiuXin_alpha.plugins.availability import observe


def get_device_driver_plugins() -> list:
    """Return no drivers and record why this compatibility family is unavailable."""
    observe(
        "legacy:device-drivers",
        "discovery",
        "unavailable",
        reason="The calibre device implementation package was removed.",
    )
    return []

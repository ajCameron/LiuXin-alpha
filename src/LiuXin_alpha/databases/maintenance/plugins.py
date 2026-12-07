"""Compatibility exports; definitions are owned by the plugin SDK."""

from collections.abc import Callable as Callable
from collections.abc import Hashable as Hashable
from collections.abc import Iterable as Iterable
from LiuXin_alpha_plugins.api.maintenance.events import MaintenanceEvent as MaintenanceEvent
from LiuXin_alpha_plugins.api.maintenance.modes import MaintenanceMode as MaintenanceMode
from LiuXin_alpha_plugins.api.maintenance.plugins import MaintenancePluginBase as MaintenancePluginBase
from LiuXin_alpha_plugins.api.maintenance.plugins import MaintenancePluginContext as MaintenancePluginContext
from LiuXin_alpha_plugins.api.maintenance.plugins import MaintenancePluginResult as MaintenancePluginResult
from LiuXin_alpha_plugins.api.maintenance.plugins import MaintenancePluginUpgrade as MaintenancePluginUpgrade
from typing import TYPE_CHECKING as TYPE_CHECKING
import abc as abc
import dataclasses as dataclasses

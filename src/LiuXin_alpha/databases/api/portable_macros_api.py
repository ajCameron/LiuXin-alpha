"""Compatibility exports; definitions are owned by the plugin SDK."""

from contextlib import AbstractContextManager as AbstractContextManager
from typing import Any as Any
from collections.abc import Callable as Callable
from LiuXin_alpha_plugins.api.database.macro_types import CanonicalIdentity as CanonicalIdentity
from LiuXin_alpha_plugins.api.database.portable_macros_api import DatabaseMacrosAPI as DatabaseMacrosAPI
from collections.abc import Iterable as Iterable
from LiuXin_alpha_plugins.api.database.macro_types import LINK_TYPE_UNSET as LINK_TYPE_UNSET
from LiuXin_alpha_plugins.api.database.macro_types import LegacyLinkData as LegacyLinkData
from LiuXin_alpha_plugins.api.database.macro_types import LinkRow as LinkRow
from LiuXin_alpha_plugins.api.database.macro_types import LinkValue as LinkValue
from LiuXin_alpha_plugins.api.database.macro_types import LinkedTableRow as LinkedTableRow
from collections.abc import Mapping as Mapping
from LiuXin_alpha_plugins.api.database.macro_types import NormalizedIdentityMigrationReport as NormalizedIdentityMigrationReport
from LiuXin_alpha_plugins.api.database.portable_macros_api import PortableMacrosAPI as PortableMacrosAPI
from LiuXin_alpha_plugins.api.database.driver_types import QueryConnection as QueryConnection
from LiuXin_alpha_plugins.api.database.driver_types import SQLConnection as SQLConnection
from LiuXin_alpha_plugins.api.database.driver_types import SQLExecuteManyOperation as SQLExecuteManyOperation
from LiuXin_alpha_plugins.api.database.driver_types import SQLExecuteOperation as SQLExecuteOperation
from LiuXin_alpha_plugins.api.database.driver_types import SQLGetOperation as SQLGetOperation
from collections.abc import Sequence as Sequence
from LiuXin_alpha_plugins.api.database.schema import StorageLinkSpec as StorageLinkSpec
from typing import TYPE_CHECKING as TYPE_CHECKING
from LiuXin_alpha_plugins.api.database.macro_types import UnreferencedRowsSpec as UnreferencedRowsSpec
import abc as abc

__all__ = ["PortableMacrosAPI", "DatabaseMacrosAPI"]

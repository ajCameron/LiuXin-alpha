"""Compatibility exports; definitions are owned by the plugin SDK."""

from typing import Any as Any
from LiuXin_alpha_plugins.api.database.backend_capabilities import BackendCapabilities as BackendCapabilities
from collections.abc import Callable as Callable
from LiuXin_alpha_plugins.api.database.driver.driver_api import ConnectionT as ConnectionT
from LiuXin_alpha_plugins.api.database.driver.driver_api import DatabaseDriverAPI as DatabaseDriverAPI
from LiuXin_alpha_plugins.api.database.portable_macros_api import DatabaseMacrosAPI as DatabaseMacrosAPI
from LiuXin_alpha_plugins.api.database.driver.mixins.add_mixin_api import DriverAddMixinAPI as DriverAddMixinAPI
from LiuXin_alpha_plugins.api.database.driver.mixins.properties_mixin_api import DriverDatabasePropertiesMixinAPI as DriverDatabasePropertiesMixinAPI
from LiuXin_alpha_plugins.api.database.driver.mixins.delete_mixin_api import DriverDeleteMixinAPI as DriverDeleteMixinAPI
from LiuXin_alpha_plugins.api.database.driver.mixins.interlink_mixin_api import DriverInterlinkMixinAPI as DriverInterlinkMixinAPI
from LiuXin_alpha_plugins.api.database.driver.mixins.intralink_mixin_api import DriverIntralinkMixinAPI as DriverIntralinkMixinAPI
from LiuXin_alpha_plugins.api.database.driver.mixins.metadata_mixin_api import DriverMetadataMixinAPI as DriverMetadataMixinAPI
from LiuXin_alpha_plugins.api.database.driver.mixins.names_mixin_api import DriverNamesMixinAPI as DriverNamesMixinAPI
from LiuXin_alpha_plugins.api.database.driver.mixins.new_books_compressed_files_mixin_api import DriverNewBooksCompressedFilesMixinAPI as DriverNewBooksCompressedFilesMixinAPI
from LiuXin_alpha_plugins.api.database.driver.mixins.search_mixin_api import DriverSearchMixinAPI as DriverSearchMixinAPI
from LiuXin_alpha_plugins.api.database.driver.mixins.tables_mixin_api import DriverTablesMixinAPI as DriverTablesMixinAPI
from LiuXin_alpha_plugins.api.database.driver.mixins.tree_mixin_api import DriverTreeMixinAPI as DriverTreeMixinAPI
from LiuXin_alpha_plugins.api.database.driver.mixins.triggers_mixin_api import DriverTriggersMixinAPI as DriverTriggersMixinAPI
from LiuXin_alpha_plugins.api.database.driver.mixins.update_mixin_api import DriverUpdateMixinAPI as DriverUpdateMixinAPI
from LiuXin_alpha_plugins.api.database.driver.mixins.view_mixin_api import DriverViewMixinAPI as DriverViewMixinAPI
from collections.abc import Iterable as Iterable
from collections.abc import Iterator as Iterator
from typing import Literal as Literal
from collections.abc import Mapping as Mapping
from typing import Optional as Optional
from os import PathLike as PathLike
from LiuXin_alpha_plugins.api.database.schema import PhysicalTableSpec as PhysicalTableSpec
from LiuXin_alpha_plugins.api.database.driver_types import QueryConnection as QueryConnection
from LiuXin_alpha_plugins.api.database.driver_types import QueryCursor as QueryCursor
from queue import Queue as Queue
from LiuXin_alpha_plugins.api.database.driver_types import RowSQLConnection as RowSQLConnection
from LiuXin_alpha_plugins.api.database.driver_types import SQLConnection as SQLConnection
from LiuXin_alpha_plugins.api.database.driver_types import SQLParameters as SQLParameters
from typing import Sequence as Sequence
from typing import TYPE_CHECKING as TYPE_CHECKING
from typing import TypeVar as TypeVar
from typing import Union as Union
import abc as abc
import pathlib as pathlib

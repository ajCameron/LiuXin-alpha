"""Compatibility exports; definitions are owned by the plugin SDK."""

from abc import abstractmethod as abstractmethod
from collections.abc import Callable as Callable
from collections.abc import Iterable as Iterable
from collections.abc import Iterator as Iterator
from collections.abc import Mapping as Mapping
from collections.abc import Sequence as Sequence
from dataclasses import dataclass as dataclass
from types import TracebackType as TracebackType
from typing import Any as Any
from typing import Protocol as Protocol
from typing import Self as Self

from LiuXin_alpha_plugins.api.database.driver_types import (
    QueryConnection as QueryConnection,
)
from LiuXin_alpha_plugins.api.database.driver_types import QueryCursor as QueryCursor
from LiuXin_alpha_plugins.api.database.driver_types import RowPage as RowPage
from LiuXin_alpha_plugins.api.database.driver_types import (
    RowSQLConnection as RowSQLConnection,
)
from LiuXin_alpha_plugins.api.database.driver_types import (
    SQLConnection as SQLConnection,
)
from LiuXin_alpha_plugins.api.database.driver_types import SQLCursor as SQLCursor
from LiuXin_alpha_plugins.api.database.driver_types import (
    SQLDescription as SQLDescription,
)
from LiuXin_alpha_plugins.api.database.driver_types import (
    SQLDescriptionColumn as SQLDescriptionColumn,
)
from LiuXin_alpha_plugins.api.database.driver_types import (
    SQLExecuteManyOperation as SQLExecuteManyOperation,
)
from LiuXin_alpha_plugins.api.database.driver_types import (
    SQLExecuteOperation as SQLExecuteOperation,
)
from LiuXin_alpha_plugins.api.database.driver_types import (
    SQLGetOperation as SQLGetOperation,
)
from LiuXin_alpha_plugins.api.database.driver_types import (
    SQLiteFunctionConnection as SQLiteFunctionConnection,
)
from LiuXin_alpha_plugins.api.database.driver_types import (
    SQLParameters as SQLParameters,
)
from LiuXin_alpha_plugins.api.database.driver_types import SQLRow as SQLRow

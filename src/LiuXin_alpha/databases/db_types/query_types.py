"""Compatibility exports; definitions are owned by the plugin SDK."""

from typing import Any as Any
from LiuXin_alpha_plugins.api.database.query_types import BooleanMatch as BooleanMatch
from LiuXin_alpha_plugins.api.database.query_types import ComparisonMatch as ComparisonMatch
from LiuXin_alpha_plugins.api.database.query_types import CountMatch as CountMatch
from LiuXin_alpha_plugins.api.database.errors import DatabaseIntegrityError as DatabaseIntegrityError
from LiuXin_alpha_plugins.api.database.query_types import ForeignMatch as ForeignMatch
from LiuXin_alpha_plugins.api.database.query_types import IdentifierMatch as IdentifierMatch
from LiuXin_alpha_plugins.api.database.macro_types import LINK_TYPE_UNSET as LINK_TYPE_UNSET
from LiuXin_alpha_plugins.api.database.query_types import LinkedMatch as LinkedMatch
from typing import Literal as Literal
from LiuXin_alpha_plugins.api.database.query_types import MissingSearchReference as MissingSearchReference
from LiuXin_alpha_plugins.api.database.query_types import ProvidedMatch as ProvidedMatch
from LiuXin_alpha_plugins.api.database.query_types import RowPredicate as RowPredicate
from LiuXin_alpha_plugins.api.database.query_types import SearchIndex as SearchIndex
from collections.abc import Sequence as Sequence
from LiuXin_alpha_plugins.api.database.schema import StorageLinkSpec as StorageLinkSpec
from LiuXin_alpha_plugins.api.database.query_types import TextMatch as TextMatch
from LiuXin_alpha_plugins.api.database.query_types import ValueMatch as ValueMatch
from dataclasses import dataclass as dataclass

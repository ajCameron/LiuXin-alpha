"""Compatibility exports; definitions are owned by the plugin SDK."""

from __future__ import annotations

# Private forwards preserve historical imports during extraction.
# pyright: reportPrivateUsage=false

from LiuXin_alpha_plugins.api.formats.html import HTMLBook as HTMLBook
from LiuXin_alpha_plugins.api.formats.html import HTMLBookError as HTMLBookError
from LiuXin_alpha_plugins.api.formats.html import HTMLBookPathError as HTMLBookPathError
from LiuXin_alpha_plugins.api.formats.html import HTMLBookStructureError as HTMLBookStructureError
from LiuXin_alpha_plugins.api.formats.html import HTMLPage as HTMLPage
from LiuXin_alpha_plugins.api.formats.html import HTMLTocEntry as HTMLTocEntry
from pathlib import Path as Path
from pathlib import PurePosixPath as PurePosixPath
from pathlib import PureWindowsPath as PureWindowsPath
from typing import Self as Self
from LiuXin_alpha_plugins.api.formats.html import _absolute_folder as _absolute_folder
from LiuXin_alpha_plugins.api.formats.html import _text as _text
from LiuXin_alpha_plugins.api.formats.html import _tuple_of as _tuple_of
from typing import cast as cast
from LiuXin_alpha_plugins.api.formats.html import checked_member_path as checked_member_path
import codecs as codecs
from dataclasses import dataclass as dataclass
from LiuXin_alpha_plugins.api.formats.html import has_visible_character as has_visible_character
from LiuXin_alpha_plugins.api.formats.html import member_path as member_path

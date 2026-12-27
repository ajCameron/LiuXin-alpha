"""Tell local paths from URIs, and turn ``file:`` URIs into paths, on every system."""

from __future__ import annotations

import os
from urllib.parse import unquote_to_bytes, urlsplit
from urllib.request import url2pathname


def location_scheme(value: str) -> str:
    """Return a location's URI scheme, or nothing for an ordinary path.

    A Windows drive reads as a scheme: ``C:\\books`` seems to be a ``c`` URI.
    """
    scheme = urlsplit(value).scheme
    return "" if os.name == "nt" and len(scheme) == 1 else scheme


def file_uri_path(quoted: str) -> str:
    """Decode the path part of a ``file:`` URI into this system's own form.

    Elsewhere than on Windows such a URI quotes the name's original bytes, which need not
    be text. On Windows it puts a slash before the drive, which is no part of the path.
    """
    if os.name == "nt":
        return url2pathname(quoted)
    return os.fsdecode(unquote_to_bytes(quoted))

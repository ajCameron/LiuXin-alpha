"""
Expose the remote-HTML catalogue-registration pipeline under its shared package name.

The exported functions are the implementation objects, not lifecycle wrappers.
Importing this package does not crawl, open a database, or register any files.
"""

from .remote_html import discover_html_store_files, ingest_html_discovery_store_files

__all__ = ["discover_html_store_files", "ingest_html_discovery_store_files"]

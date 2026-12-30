#!/usr/bin/env python3
"""Verify independent SDK plugins, then their explicit installed-host integration."""

import argparse
import sys
import tempfile
import venv
from pathlib import Path

from liuxin_testing import Run, run_process, supervised_main

PROBE = r'''
"""Exercise the real SDK and independent plugin wheels without the application."""
import importlib
import json
from importlib import metadata
from pathlib import Path
import pkgutil
import sys

assert importlib.util.find_spec("LiuXin_alpha") is None
assert importlib.util.find_spec("liuxin_alpha_plugins") is None
try:
    metadata.distribution("liuxin-alpha")
except metadata.PackageNotFoundError:
    pass
else:
    raise AssertionError("Application distribution leaked into standalone environment")

import LiuXin_alpha_plugins
from LiuXin_alpha_plugins.providers.plugin import ProviderPlugin
from LiuXin_alpha_plugins.registry import PluginRegistry
from LiuXin_alpha_plugins.registry.packages import discover_packages
from LiuXin_alpha_plugins.preferences.extensions import extension_declaration

for module in pkgutil.walk_packages(LiuXin_alpha_plugins.__path__, LiuXin_alpha_plugins.__name__ + "."):
    importlib.import_module(module.name)
snapshot = PluginRegistry((discover_packages,)).refresh()
assert not any(name.startswith("liuxin_provider_") or name in {"liuxin_context_example.commands", "liuxin_api_example"} for name in sys.modules)
providers = metadata.entry_points(group="liuxin.providers")
assert {entry.name for entry in providers} == {"openlibrary", "google-books", "internet-archive", "wikidata", "api_example"}
for entry in providers:
    spec = entry.load()
    assert isinstance(spec, ProviderPlugin)
    assert spec.name == entry.name
    options = {"api_key": "offline-test-placeholder"} if entry.name == "google-books" else {}
    with spec.factory("standalone-test", options) as provider:
        assert provider.description.provider_id == "standalone-test"
commands = [row for row in snapshot.registrations if row.description.family == "extension" and row.implementation is not None]
assert len(commands) == 1
command = commands[0]
schema = extension_declaration(command.description.id, json.loads(command.descriptor_json))
assert schema.validate({}, {})[0] == {"count": 2}
assert snapshot.resolve(command.description.id).load().__name__ == "inspect"
assert not any(name == "LiuXin_alpha" or name.startswith("LiuXin_alpha.") for name in sys.modules)
print("Standalone SDK, five provider factories, passive discovery, and CLI example schema/load passed")
'''

HOST_PROBE = r'''
"""Use the same SDK-only contribution through installed application registries."""
import inspect
import logging
from pathlib import Path
from uuid import uuid4

from liuxin_api_example import DATABASE, CopyText, DatabaseDriverTemplate, EchoJob, TextMetadata
from liuxin_api_example.storage import BACKEND
from LiuXin_alpha_plugins.api.database import DatabaseDriverAPI
from LiuXin_alpha_plugins.api.formats import ConversionReport, ProviderContext
from LiuXin_alpha_plugins.api.storage.stores import StoreAPI, StoreConfiguration
from LiuXin_alpha.databases.database_driver_plugins.registry import register_database_driver, load_database_driver
from LiuXin_alpha.file_formats.providers.registry import ProviderRegistry
from LiuXin_alpha.jobs.handler_api import JobHandlerRegistry
from LiuXin_alpha.storage.utils.backend_registry import StorageBackendRegistry

stores = StorageBackendRegistry((BACKEND,))
store = stores.build(StoreConfiguration(
    store_uuid=uuid4(), store_name="Example", store_kind=BACKEND.kind,
    store_root_uri="example-memory://", read_only=True,
))
assert isinstance(store, StoreAPI)
store.startup()
with store:
    assert store.read_file(store.location("book.txt")) == b"An example book"
assert not store.status().available

register_database_driver(DATABASE.canonical_name, driver_module=DATABASE.driver_module,
                         driver_attr=DATABASE.driver_attr)
driver = load_database_driver(DATABASE.canonical_name)
assert driver is DatabaseDriverTemplate and issubclass(driver, DatabaseDriverAPI)
assert inspect.isabstract(driver)  # This declaration intentionally remains a template.

formats = ProviderRegistry()
formats.register(TextMetadata)
formats.register(CopyText)
assert formats.calibre_metadata_readers("txt") == (TextMetadata,)
assert formats.converters("txt", "txt") == (CopyText,)
source, target = Path("source.txt"), Path("target.txt")
source.write_text("Example title\nBody", encoding="utf-8")
context = ProviderContext(Path.cwd(), {}, logging.getLogger(__name__), ConversionReport())
reader = formats.calibre_metadata_readers("txt")[0]()
assert "Example title" in reader.read_calibre_metadata(source, "txt", context).to_document()
formats.converters("txt", "txt")[0]().convert(source, "txt", target, "txt", context)
assert source.read_bytes() == target.read_bytes()

jobs = JobHandlerRegistry()
handler = EchoJob()
jobs.register(handler)
assert jobs.get(handler.job_kind) is handler
jobs.get(handler.job_kind).validate_payload('{"message":"example"}')
print("Installed host accepts external Store, database template, format and job contracts")
'''


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--wheel-dir", required=True, type=Path)
    args = parser.parse_args()
    with Run(), tempfile.TemporaryDirectory(prefix="liuxin-sdk-boundary-") as temporary:
        root = Path(temporary)
        venv.create(root / "venv", with_pip=True)
        python = (
            root
            / "venv"
            / ("Scripts/python.exe" if sys.platform == "win32" else "bin/python")
        )
        run_process(
            [
                str(python),
                "-m",
                "pip",
                "install",
                "--no-index",
                "--find-links",
                str(args.wheel_dir.resolve()),
                "liuxin-alpha-plugins",
                "liuxin-api-example",
                "liuxin-cli-context-example",
                "liuxin-provider-openlibrary",
                "liuxin-provider-google-books",
                "liuxin-provider-internet-archive",
                "liuxin-provider-wikidata",
            ],
            check=True,
            cwd=root,
        )
        run_process([str(python), "-I", "-B", "-c", PROBE], check=True, cwd=root)
        # Only after proving independence do we introduce the application wheel.
        run_process(
            [
                str(python),
                "-m",
                "pip",
                "install",
                "--no-index",
                "--no-deps",
                "--find-links",
                str(args.wheel_dir.resolve()),
                "liuxin-alpha",
            ],
            check=True,
            cwd=root,
        )
        run_process([str(python), "-I", "-B", "-c", HOST_PROBE], check=True, cwd=root)


if __name__ == "__main__":
    raise SystemExit(supervised_main(main, __file__))

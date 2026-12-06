#!/usr/bin/env python3
"""Install SDK-based plugin wheels in a fresh environment without LiuXin-alpha."""

import argparse
import subprocess
import sys
import tempfile
import venv
from pathlib import Path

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
assert not any(name.startswith("liuxin_provider_") or name == "liuxin_context_example.commands" for name in sys.modules)
providers = metadata.entry_points(group="liuxin.providers")
assert {entry.name for entry in providers} == {"openlibrary", "google-books", "internet-archive", "wikidata"}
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
print("Standalone SDK, four provider factories, passive discovery, and CLI example schema/load passed")
'''


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--wheel-dir", required=True, type=Path)
    args = parser.parse_args()
    with tempfile.TemporaryDirectory(prefix="liuxin-sdk-boundary-") as temporary:
        root = Path(temporary)
        venv.create(root / "venv", with_pip=True)
        python = (
            root
            / "venv"
            / ("Scripts/python.exe" if sys.platform == "win32" else "bin/python")
        )
        subprocess.run(
            [
                str(python),
                "-m",
                "pip",
                "install",
                "--no-index",
                "--find-links",
                str(args.wheel_dir.resolve()),
                "liuxin-alpha-plugins",
                "liuxin-cli-context-example",
                "liuxin-provider-openlibrary",
                "liuxin-provider-google-books",
                "liuxin-provider-internet-archive",
                "liuxin-provider-wikidata",
            ],
            check=True,
            cwd=root,
        )
        subprocess.run([str(python), "-I", "-B", "-c", PROBE], check=True, cwd=root)


if __name__ == "__main__":
    main()

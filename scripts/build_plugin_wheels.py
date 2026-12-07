#!/usr/bin/env python3
"""Build the sibling SDK before its application and external plugin consumers."""

import argparse
import os
import shutil
import subprocess
import sys
import tempfile
import tomllib
from pathlib import Path


def main() -> None:
    root = Path(__file__).resolve().parents[1]
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--sdk-source", type=Path, default=root.parent / "LiuXin-alpha-plugins"
    )
    parser.add_argument("--wheel-dir", type=Path, default=root / "dist")
    parser.add_argument("--sdk-only", action="store_true")
    parser.add_argument("--no-build-isolation", action="store_true")
    args = parser.parse_args()
    sdk = args.sdk_source.resolve()
    metadata = sdk / "pyproject.toml"
    if not metadata.is_file():
        parser.error(f"SDK checkout not found at {sdk}; pass --sdk-source PATH")
    project = tomllib.loads(metadata.read_text())["project"]
    if project["name"] != "liuxin-alpha-plugins" or not project["version"].startswith(
        "0.2."
    ):
        parser.error("Expected a liuxin-alpha-plugins 0.2.x checkout")
    wheels = args.wheel_dir.resolve()
    wheels.mkdir(parents=True, exist_ok=True)
    sources = [sdk]
    if not args.sdk_only:
        sources += [
            sdk / "examples/contracts",
            root,
            root / "examples/plugins/cli-context",
        ]
        sources += sorted(
            p.parent for p in (root / "external_plugins").glob("*/pyproject.toml")
        )
    env = dict(os.environ)
    # A file URL handles spaces and is inherited by nested dependency installers.
    env["PIP_FIND_LINKS"] = " ".join(
        filter(None, [wheels.as_uri(), env.get("PIP_FIND_LINKS", "")])
    )
    for source in sources:
        command = [
            sys.executable,
            "-m",
            "pip",
            "wheel",
            "--no-deps",
            "--wheel-dir",
            str(wheels),
        ]
        if args.no_build_isolation:
            command.append("--no-build-isolation")
        # Build away from the checkout: setuptools writes build/ and egg-info,
        # and concurrent application tests guard against root-directory leaks.
        with tempfile.TemporaryDirectory(prefix="liuxin-wheel-source-") as temporary:
            staged = Path(temporary)
            for name in (
                "src",
                "LICENSES",
                "docs",
                "pyproject.toml",
                "README.md",
                "LICENSE",
                "COPYRIGHT",
            ):
                item = source / name
                if item.is_dir():
                    shutil.copytree(
                        item,
                        staged / name,
                        ignore=shutil.ignore_patterns("__pycache__", "*.egg-info"),
                    )
                elif item.is_file():
                    shutil.copy2(item, staged / name)
            subprocess.run([*command, str(staged)], env=env, check=True)
    print(f"Wheels ready in {wheels}; install consumers with --find-links {wheels}")


if __name__ == "__main__":
    main()

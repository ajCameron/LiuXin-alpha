#!/usr/bin/env python3
"""Build the local Ubuntu 24.04 amd64 LiuXin bundle as a Debian package.

The build resolves third-party Python wheels while building. Installation from
its output is offline: a private CPython runtime and all selected wheels are
bundled below /opt/liuxin.
"""
from __future__ import annotations

import argparse
import base64
import csv
import copy
import hashlib
import io
import os
import platform
import shutil
import subprocess
import sys
import tempfile
import tomllib
import zipfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DEV = ROOT.parent
DEFAULT_PYTHON_PREFIX = Path("/tmp/liuxin-sdk-fixes-20261218/python/cpython-3.14.11-linux-x86_64-gnu")
LOCAL_PROJECTS = [
    ("sdk", DEV / "LiuXin-alpha-plugins"),
    ("compression", DEV / "LiuXin-alpha-plugins-compression"),
    ("gutenberg", DEV / "LiuXin-alpha-providers/gutenberg"),
    ("openlibrary", DEV / "LiuXin-alpha-providers/openlibrary"),
    ("google-books", DEV / "LiuXin-alpha-providers/google_books"),
    ("internet-archive", DEV / "LiuXin-alpha-providers/internet_archive"),
    ("wikidata", DEV / "LiuXin-alpha-providers/wikidata"),
    ("calibre-provider", DEV / "LiuXin-alpha-providers/calibre"),
    ("standard-providers", DEV / "LiuXin-alpha-providers/standard"),
    ("host", ROOT),
]
RUNTIME_REQUIREMENTS = [
    "liuxin-alpha[plugin-install,search,postgres,s3,encryption,pdf,archives,conversion]",
    "liuxin-alpha-plugins-compression[all]",
    "liuxin-providers-standard",
]

def run(*args: str, cwd: Path | None = None, env: dict[str, str] | None = None) -> None:
    subprocess.run(args, cwd=cwd, env=env, check=True)

def digest(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            h.update(block)
    return h.hexdigest()

def git_revision(path: Path) -> str:
    try:
        return subprocess.check_output(["git", "-C", str(path), "rev-parse", "HEAD"], text=True).strip()
    except (subprocess.CalledProcessError, FileNotFoundError):
        return "unavailable"

def repair_sdk_wheel_case(wheel: Path) -> None:
    """Restore the SDK's case-sensitive import path in setuptools' wheel output.

    The current SDK wheel build writes ``liuxin_alpha_plugins/`` although its
    source package and top_level.txt declare ``LiuXin_alpha_plugins``. Linux
    imports are case-sensitive, so rewrite those archive paths and its RECORD.
    """
    with zipfile.ZipFile(wheel, "r") as source:
        entries = [(info, source.read(info.filename)) for info in source.infolist()]
    record_name = next(name for info, _ in entries if (name := info.filename).endswith(".dist-info/RECORD"))
    renamed: dict[str, bytes] = {}
    for info, data in entries:
        name = info.filename
        if name.startswith("liuxin_alpha_plugins/"):
            name = "LiuXin_alpha_plugins/" + name.removeprefix("liuxin_alpha_plugins/")
        renamed[name] = data
    out = io.StringIO(newline="")
    writer = csv.writer(out, lineterminator="\n")
    for name in sorted(renamed):
        data = renamed[name]
        if name == record_name:
            writer.writerow((name, "", ""))
        else:
            token = base64.urlsafe_b64encode(hashlib.sha256(data).digest()).rstrip(b"=").decode("ascii")
            writer.writerow((name, f"sha256={token}", str(len(data))))
    renamed[record_name] = out.getvalue().encode("utf-8")
    temp = wheel.with_suffix(".repaired.whl")
    with zipfile.ZipFile(temp, "w") as target:
        for info, _ in entries:
            name = info.filename
            if name.startswith("liuxin_alpha_plugins/"):
                name = "LiuXin_alpha_plugins/" + name.removeprefix("liuxin_alpha_plugins/")
                info = copy.copy(info)
                info.filename = name
            target.writestr(info, renamed[name])
    temp.replace(wheel)

def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--python-prefix", type=Path, default=Path(os.environ.get("LIUXIN_PYTHON_PREFIX", DEFAULT_PYTHON_PREFIX)))
    parser.add_argument("--rust-wheel", type=Path, default=DEV / "LiuXin-alpha-rust/dist/liuxin_alpha_rust-0.1.0-cp314-cp314-manylinux_2_34_x86_64.whl")
    parser.add_argument("--output-dir", type=Path, default=ROOT / "dist/deb")
    parser.add_argument("--version", help="Debian package version (default: project version from pyproject.toml)")
    args = parser.parse_args()

    if platform.machine() != "x86_64":
        parser.error("the current package recipe targets amd64/x86_64 only")
    prefix = args.python_prefix.resolve()
    py = prefix / "bin/python3.14"
    if not py.is_file():
        parser.error(f"CPython 3.14 runtime not found under {prefix}; pass --python-prefix")
    if not args.rust_wheel.is_file():
        parser.error(f"prebuilt Rust wheel not found: {args.rust_wheel}")
    for label, project in LOCAL_PROJECTS:
        if not (project / "pyproject.toml").is_file():
            parser.error(f"missing {label} source checkout: {project}")

    project = tomllib.loads((ROOT / "pyproject.toml").read_text())
    version = args.version or project["project"]["version"]
    args.output_dir.mkdir(parents=True, exist_ok=True)

    with tempfile.TemporaryDirectory(prefix="liuxin-deb-build-") as tmp_s:
        tmp = Path(tmp_s)
        wheelhouse = tmp / "wheelhouse"
        stage = tmp / "root"
        wheelhouse.mkdir()
        (stage / "opt/liuxin/runtime").parent.mkdir(parents=True)
        (stage / "opt/liuxin/site-packages").mkdir(parents=True)

        # Build from the current checkouts, including uncommitted source edits.
        # The host source tree is on a Windows-mounted workspace in common WSL
        # setups; stage only wheel inputs onto native /tmp to avoid slow metadata
        # and resource-file reads across that mount.
        host_source = tmp / "host-source"
        host_source.mkdir()
        for name in ("pyproject.toml", "README.md", "LICENSE", "COPYRIGHT"):
            shutil.copy2(ROOT / name, host_source / name)
        for name in ("src", "LICENSES"):
            source = ROOT / name
            if source.exists():
                shutil.copytree(source, host_source / name)
        shutil.copytree(ROOT / "docs/man", host_source / "docs/man")
        for label, project in LOCAL_PROJECTS:
            source = host_source if label == "host" else project
            run(str(py), "-m", "pip", "wheel", "--wheel-dir", str(wheelhouse), "--no-deps", str(source))
            if label == "sdk":
                sdk_wheel = next(wheelhouse.glob("liuxin_alpha_plugins-0.2.0-*.whl"))
                repair_sdk_wheel_case(sdk_wheel)
        shutil.copy2(args.rust_wheel, wheelhouse / args.rust_wheel.name)

        # Resolve and fetch only third-party runtime dependencies. The local
        # LiuXin wheels already in the wheelhouse satisfy all project edges.
        run(str(py), "-m", "pip", "wheel", "--wheel-dir", str(wheelhouse), "--find-links", str(wheelhouse), *RUNTIME_REQUIREMENTS)

        runtime = stage / "opt/liuxin/runtime"
        shutil.copytree(prefix, runtime, symlinks=True, dirs_exist_ok=True)
        site = stage / "opt/liuxin/site-packages"
        requirements = [*RUNTIME_REQUIREMENTS, "liuxin-alpha-rust==0.1.0"]
        run(str(py), "-m", "pip", "install", "--disable-pip-version-check", "--no-index", "--find-links", str(wheelhouse), "--no-compile", "--target", str(site), *requirements)

        wrapper = stage / "usr/bin/liuxin"
        wrapper.parent.mkdir(parents=True, exist_ok=True)
        wrapper.write_text("""#!/bin/sh
set -eu
export PYTHONHOME=/opt/liuxin/runtime
export PYTHONNOUSERSITE=1
exec /opt/liuxin/runtime/bin/python3.14 -c 'import sys; sys.path.insert(0, "/opt/liuxin/site-packages"); from LiuXin_alpha.surfaces.cli.app import main; raise SystemExit(main())' "$@"
""")
        wrapper.chmod(0o755)

        # A read-only source and artifact manifest makes this local build auditable.
        docdir = stage / "usr/share/doc/liuxin-alpha"
        docdir.mkdir(parents=True)
        manifest = [
            "LiuXin-alpha local Debian package source manifest",
            f"Package version: {version}",
            f"Architecture: amd64",
            f"Python runtime: {py} (CPython 3.14)",
            f"Rust wheel: {args.rust_wheel.resolve()} sha256={digest(args.rust_wheel)}",
            "",
            "Source checkout revisions (working tree edits are included):",
        ]
        for label, project in LOCAL_PROJECTS:
            manifest.append(f"{label}: {project} revision={git_revision(project)} status={'dirty' if subprocess.run(['git','-C',str(project),'diff','--quiet'],check=False).returncode else 'clean'}")
        manifest += ["", "Bundled wheel SHA-256:"]
        for wheel in sorted(wheelhouse.glob("*.whl")):
            manifest.append(f"{digest(wheel)}  {wheel.name}")
        (docdir / "source-manifest.txt").write_text("\n".join(manifest) + "\n")
        shutil.copy2(ROOT / "LICENSE", docdir / "copyright")

        debian = stage / "DEBIAN"
        debian.mkdir()
        control_source = (ROOT / "packaging/debian/control.in").read_text()
        (debian / "control").write_text(control_source.replace("@VERSION@", version))
        (debian / "conffiles").write_text("/etc/liuxin/config.toml\n")
        etc = stage / "etc/liuxin"
        etc.mkdir(parents=True)
        (etc / "config.toml").write_text("# LiuXin is pre-alpha. See /usr/share/doc/liuxin-alpha/README.md.\n")
        shutil.copy2(ROOT / "docs/apt-install.md", docdir / "README.md")

        target = args.output_dir.resolve() / f"liuxin-alpha_{version}_amd64.deb"
        run("dpkg-deb", "--build", "--root-owner-group", str(stage), str(target))
        print(f"Built {target}")
        print(f"SHA-256 {digest(target)}")
    return 0

if __name__ == "__main__":
    raise SystemExit(main())

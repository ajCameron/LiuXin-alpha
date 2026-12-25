"""Passive, bounded inspection of wheels and verification of published trees."""

import base64
import csv
import hashlib
import io
import re
import stat
import zipfile
from email.parser import BytesParser
from pathlib import Path, PurePosixPath
from typing import IO, Any, NoReturn

from LiuXin_alpha.plugins.management.models import PluginManagementError

MAX_WHEEL_BYTES = 512 * 1024 * 1024
MAX_EXPANDED_BYTES = 2 * 1024 * 1024 * 1024


def invalid(message: str) -> NoReturn:
    raise PluginManagementError(message, "plugin_invalid_wheel")


def sha256(path: str | Path) -> str:
    with open(path, "rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def name(value: str) -> str:
    return re.sub(r"[-_.]+", "-", value).lower()


def stream_digest(stream: IO[bytes], algorithm: str) -> bytes:
    result = hashlib.new(algorithm)
    while block := stream.read(1024 * 1024):
        result.update(block)
    return result.digest()


def inspect(path: str | Path) -> dict[str, Any]:
    """Inspect wheel metadata and RECORD without importing or extracting code."""
    try:
        from packaging.specifiers import SpecifierSet
        from packaging.tags import sys_tags
        from packaging.utils import parse_wheel_filename
        from packaging.version import Version
    except ImportError:
        raise PluginManagementError(
            "Package installation requires liuxin-alpha[plugin-install].",
            "plugin_tooling_unavailable",
        ) from None
    import platform

    path = Path(path)
    try:
        distribution, version, _, tags = parse_wheel_filename(path.name)
        if not tags.intersection(sys_tags()) or path.stat().st_size > MAX_WHEEL_BYTES:
            invalid("Wheel is incompatible or exceeds the package size limit.")
        with zipfile.ZipFile(path) as archive:
            infos = archive.infolist()
            if (
                len(infos) > 100000
                or sum(item.file_size for item in infos) > MAX_EXPANDED_BYTES
            ):
                invalid("Wheel exceeds expanded package limits.")
            files = {}
            mapped = {}
            modules = set()
            for item in infos:
                parts = PurePosixPath(item.filename).parts
                if (
                    not parts
                    or item.filename.startswith("/")
                    or "\\" in item.filename
                    or ":" in item.filename
                    or any(
                        part in (".", "..")
                        for part in item.filename.rstrip("/").split("/")
                    )
                    or stat.S_ISLNK(item.external_attr >> 16)
                ):
                    invalid("Wheel contains an unsafe archive path.")
                if item.is_dir():
                    continue
                if item.filename in files:
                    invalid("Wheel contains duplicate archive paths.")
                files[item.filename] = item
                target = parts
                if parts[0].endswith(".data"):
                    if len(parts) < 3 or parts[1] not in ("purelib", "platlib"):
                        invalid(
                            "Managed wheels support site-packages content only; scripts and external data need an externally managed environment."
                        )
                    target = parts[2:]
                if not target:
                    invalid("Wheel has an empty installation path.")
                if any(
                    part.endswith(".pth")
                    or part.split(".")[0] in ("sitecustomize", "usercustomize")
                    for part in target
                ):
                    invalid("Managed wheels may not install Python startup hooks.")
                key = "/".join(target)
                if key.casefold() in mapped:
                    invalid("Wheel contains colliding installation paths.")
                mapped[key.casefold()] = key
                if not target[0].endswith(".dist-info"):
                    modules.add(target[0].split(".")[0])
            metadata_paths = [
                key
                for key in files
                if key.endswith(".dist-info/METADATA") and key.count("/") == 1
            ]
            if len(metadata_paths) != 1:
                invalid(
                    "Wheel must contain exactly one distribution metadata directory."
                )
            directory = metadata_paths[0].split("/")[0]
            if any(
                parts.split("/")[0].endswith(".dist-info")
                and not parts.startswith(directory + "/")
                for parts in files
            ):
                invalid("Wheel contains another distribution's metadata.")
            if files[metadata_paths[0]].file_size > 1024 * 1024:
                invalid("Wheel metadata exceeds the size limit.")
            metadata = BytesParser().parsebytes(archive.read(metadata_paths[0]))
            if (
                name(metadata["Name"] or "") != distribution
                or Version(metadata["Version"] or "") != version
            ):
                invalid("Wheel filename and package identity disagree.")
            python = metadata.get("Requires-Python", "")
            if python and not SpecifierSet(python).contains(platform.python_version()):
                invalid("Wheel requires a different Python version.")
            wheel = BytesParser().parsebytes(archive.read(directory + "/WHEEL"))
            if wheel["Wheel-Version"] != "1.0":
                invalid("Unsupported wheel metadata version.")
            record = directory + "/RECORD"
            if (
                files[record].file_size > 16 * 1024 * 1024
                or files[directory + "/WHEEL"].file_size > 65536
            ):
                invalid("Wheel control metadata exceeds the size limit.")
            rows = list(csv.reader(io.StringIO(archive.read(record).decode())))
            records = {}
            for row in rows:
                if len(row) != 3 or row[0] in records:
                    invalid("Wheel RECORD is malformed.")
                records[row[0]] = row[1:]
            if set(records) != set(files):
                invalid("Wheel RECORD must cover every installed file.")
            payload = {}
            for filename, (hash_value, size) in records.items():
                if filename == record:
                    if hash_value or size:
                        invalid("Wheel RECORD must not hash itself.")
                    continue
                algorithm, separator, expected = hash_value.partition("=")
                if not separator or algorithm not in ("sha256", "sha384", "sha512"):
                    invalid("Wheel RECORD requires a strong hash for every file.")
                with archive.open(filename) as stream:
                    actual = (
                        base64.urlsafe_b64encode(stream_digest(stream, algorithm))
                        .rstrip(b"=")
                        .decode()
                    )
                if actual != expected or int(size) != files[filename].file_size:
                    invalid("Wheel RECORD verification failed.")
                parts = PurePosixPath(filename).parts
                target = "/".join(parts[2:] if parts[0].endswith(".data") else parts)
                if target not in (
                    directory + "/INSTALLER",
                    directory + "/direct_url.json",
                    directory + "/REQUESTED",
                ):
                    with archive.open(filename) as stream:
                        payload[target] = stream_digest(stream, "sha256").hex()
            # Disallow executable startup declarations; ordinary entry points stay passive.
            if (
                directory + "/entry_points.txt" in files
                and files[directory + "/entry_points.txt"].file_size > 1024 * 1024
            ):
                invalid("Wheel entry-point metadata exceeds the size limit.")
            entry_points = (
                archive.read(directory + "/entry_points.txt").decode()
                if directory + "/entry_points.txt" in files
                else ""
            )
            return {
                "name": distribution,
                "version": str(version),
                "requires": metadata.get_all("Requires-Dist", []),
                "modules": sorted(modules),
                "entry_points": entry_points,
                "sha256": sha256(path),
                "filename": path.name,
                "files": payload,
            }
    except PluginManagementError:
        raise
    except ValueError, KeyError, OSError, zipfile.BadZipFile, UnicodeError:
        invalid("Invalid or unreadable wheel.")


def tree_files(path):
    return {
        str(item.relative_to(path)): sha256(item)
        for item in sorted(path.rglob("*"))
        if item.is_file()
        and "__pycache__" not in item.parts
        and item != path / "generation.json"
    }


def verify_tree(path, expected):
    if not path.is_dir() or tree_files(path) != expected:
        raise PluginManagementError(
            "Package generation files are missing or changed; restore or replan this generation.",
            "plugin_generation_damaged",
        )


def closure(artifacts, roots, base):
    """Check resolved requirements, including extras reached through dependencies."""
    from packaging.requirements import Requirement
    from packaging.version import Version

    available = {
        **base["versions"],
        **{item["name"]: item["version"] for item in artifacts},
    }
    selected = {item["name"]: item for item in artifacts}
    extras = {key: set(value.get("extras", ())) for key, value in roots.items()}
    changed = True
    while changed:
        changed = False
        for item in artifacts:
            for value in item["requires"]:
                req = Requirement(value)
                if req.marker and not any(
                    req.marker.evaluate({"extra": extra})
                    for extra in ("", *extras.get(item["name"], ()))
                ):
                    continue
                key = name(req.name)
                if req.url:
                    invalid(
                        "Direct URL dependencies are not supported by managed installation."
                    )
                if key not in available or Version(available[key]) not in req.specifier:
                    invalid(
                        "The resolved wheel set has an unsatisfied dependency: "
                        + req.name
                    )
                if key in selected and not req.extras.issubset(extras.get(key, set())):
                    extras.setdefault(key, set()).update(req.extras)
                    changed = True

#!/usr/bin/env python3
"""
Validate host release identity, distributions, SDK availability and index hashes.

The release workflow calls one subcommand per stage, so each check owns one
question: is this the right tag (``guard``), is the plugin SDK the host needs
already published on the target index (``dependencies``), are the built files
what the source says (``artifacts``), and does the index serve exactly those
files (``index``).

Example:
    Check locally built distributions and write the release record::

        python scripts/release_checks.py artifacts --dist dist --evidence release
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import subprocess
import tarfile
import time
import tomllib
import urllib.error
import urllib.parse
import urllib.request
import zipfile
from email import policy
from email.message import Message
from email.parser import Parser
from pathlib import Path, PurePosixPath

NAME = "liuxin-alpha"
STEM = "liuxin_alpha"
REPOSITORY = "ajCameron/LiuXin-alpha"
WARNING = "DO NOT USE IN PROD"
CLASSIFIER = "Development Status :: 2 - Pre-Alpha"
INDEXES = {"pypi": "https://pypi.org", "testpypi": "https://test.pypi.org"}
DOWNLOAD_HOSTS = {"files.pythonhosted.org", "test-files.pythonhosted.org"}
# Distributions from this project's own release train: the host may only be
# published to an index that already serves a release satisfying them.
SIBLING_DISTRIBUTIONS = ("liuxin-alpha-plugins",)
WHEEL_TOP_LEVEL = {"LiuXin_alpha", "past"}
FINAL_VERSION = r"\d+\.\d+\.\d+"
REHEARSAL_VERSION = FINAL_VERSION + r"(?:(?:a|b|rc)\d+)?"
RETRYABLE_HTTP = {404, 429, 500, 502, 503, 504}


class ReleaseCheckError(ValueError):
    """
    Report a release input that must not be published.

    Example:
        Exercise ReleaseCheckError through a consuming regression::

            python -m pytest -q tests/scripts/test_release_checks.py
    """


def require(condition: bool, message: str) -> None:
    """
    Raise a release error unless the condition holds.

    Example:
        >>> require(True, "unused")

    :param condition: Result of the check.
    :param message: Explanation reported when the check fails.
    :return: None.
    """
    if not condition:
        raise ReleaseCheckError(message)


def digest(data: bytes) -> str:
    """
    Return the SHA-256 hex digest of the given bytes.

    Example:
        >>> digest(b"")[:8]
        'e3b0c442'

    :param data: Bytes to hash.
    :return: Lower-case hex digest.
    """
    return hashlib.sha256(data).hexdigest()


def check_release_identity(
    ref: str, event: str, repository: str, version: str, target: str
) -> None:
    """
    Check the dispatch event, repository, version form and tag for a release.

    Production needs a final version; TestPyPI also accepts ``a``, ``b`` and
    ``rc`` pre-releases so rehearsals don't spend final version numbers.

    Example:
        >>> check_release_identity(
        ...     "refs/tags/v0.1.0", "workflow_dispatch", REPOSITORY, "0.1.0", "testpypi"
        ... )

    :param ref: ``GITHUB_REF`` of the run.
    :param event: ``GITHUB_EVENT_NAME`` of the run.
    :param repository: ``GITHUB_REPOSITORY`` of the run.
    :param version: Version declared in ``pyproject.toml``.
    :param target: Furthest index the run may publish to.
    :return: None.
    """
    require(event == "workflow_dispatch", "Releases require manual dispatch")
    require(repository == REPOSITORY, "Publishing is restricted to the host repository")
    require(target in INDEXES, f"Unknown release target: {target}")
    if target == "pypi":
        require(
            re.fullmatch(FINAL_VERSION, version) is not None,
            "Expected a final distribution version",
        )
    else:
        require(
            re.fullmatch(REHEARSAL_VERSION, version) is not None,
            "Expected a final or a, b or rc pre-release version",
        )
    require(
        ref == f"refs/tags/v{version}", "Dispatch the tag matching the package version"
    )


def guard_release(version: str, target: str) -> None:
    """
    Check the running workflow's identity and that the tag commit is on ``main``.

    Example:
        Run inside the release workflow::

            python scripts/release_checks.py guard --target testpypi

    :param version: Version declared in ``pyproject.toml``.
    :param target: Furthest index the run may publish to.
    :return: None.
    """
    check_release_identity(
        os.environ.get("GITHUB_REF", ""),
        os.environ.get("GITHUB_EVENT_NAME", ""),
        os.environ.get("GITHUB_REPOSITORY", ""),
        version,
        target,
    )
    head = subprocess.check_output(["git", "rev-parse", "HEAD"], text=True).strip()
    tag = subprocess.check_output(
        ["git", "rev-parse", f"refs/tags/v{version}^{{commit}}"], text=True
    ).strip()
    require(
        head == tag == os.environ.get("GITHUB_SHA"),
        "Checkout does not match dispatched tag",
    )
    subprocess.run(
        ["git", "merge-base", "--is-ancestor", head, "origin/main"], check=True
    )
    print(f"Release identity verified: v{version} at {head} for {target}")


def _parse_metadata(raw: bytes) -> Message:
    """
    Parse core metadata (``METADATA`` or ``PKG-INFO``) into a message.

    Example:
        >>> _parse_metadata(b"Name: x\\n\\n")["Name"]
        'x'

    :param raw: Metadata bytes.
    :return: Parsed message.
    """
    return Parser(policy=policy.default).parsestr(raw.decode("utf-8"))


def check_metadata(raw: bytes, version: str) -> None:
    """
    Check the published metadata a package index will show and install from.

    Example:
        Exercise check_metadata through a consuming regression::

            python -m pytest -q tests/scripts/test_release_checks.py

    :param raw: ``METADATA`` or ``PKG-INFO`` bytes.
    :param version: Version declared in ``pyproject.toml``.
    :return: None.
    """
    from packaging.requirements import Requirement

    message = _parse_metadata(raw)
    require(message["Name"] == NAME, "Unexpected distribution name")
    require(message["Version"] == version, "Distribution version does not match source")
    require(message["Requires-Python"] == ">=3.14", "Expected Python >=3.14")
    require(message["License-Expression"] == "GPL-3.0-only", "Unexpected license")
    require(
        CLASSIFIER in message.get_all("Classifier", []), "Missing Pre-Alpha classifier"
    )
    require(message["Description-Content-Type"] == "text/markdown", "Expected Markdown")
    runtime = {
        Requirement(value).name
        for value in message.get_all("Requires-Dist", [])
        if Requirement(value).marker is None
    }
    for name in SIBLING_DISTRIBUTIONS:
        require(name in runtime, f"Missing runtime dependency: {name}")
    urls = dict(value.split(", ", 1) for value in message.get_all("Project-URL", []))
    for key in ("Repository", "Documentation", "Issues"):
        require(
            urls.get(key, "").startswith(f"https://github.com/{REPOSITORY}"),
            f"Missing project URL: {key}",
        )
    description = str(message.get_payload())
    require(WARNING in description[:400], "Missing prominent alpha warning")


def distribution_files(directory: Path) -> list[Path]:
    """
    Return the one wheel and one sdist in a directory, refusing anything else.

    Example:
        Exercise distribution_files through a consuming regression::

            python -m pytest -q tests/scripts/test_release_checks.py

    :param directory: Directory holding the built distributions.
    :return: ``[wheel, sdist]``.
    """
    wheels = sorted(directory.glob("*.whl"))
    sdists = sorted(directory.glob("*.tar.gz"))
    require(len(wheels) == len(sdists) == 1, "Expected exactly one wheel and one sdist")
    require(
        {p.name for p in directory.iterdir()} == {p.name for p in wheels + sdists},
        "Distribution directory must contain only the wheel and sdist",
    )
    return wheels + sdists


def _sdist_members(sdist: Path, root: str) -> dict[str, bytes]:
    """
    Read every regular file of an sdist, refusing unsafe or unexpected members.

    Example:
        Exercise _sdist_members through a consuming regression::

            python -m pytest -q tests/scripts/test_release_checks.py

    :param sdist: Path to the ``.tar.gz``.
    :param root: Expected top-level directory name.
    :return: Mapping of root-relative POSIX paths to file bytes.
    """
    members: dict[str, bytes] = {}
    with tarfile.open(sdist, "r:gz") as archive:
        for member in archive.getmembers():
            parts = PurePosixPath(member.name).parts
            require(bool(parts) and parts[0] == root, "Unexpected sdist root")
            require(
                ".." not in parts and not member.name.startswith("/"), "Unsafe path"
            )
            require(
                member.isfile() or member.isdir(),
                "Links/devices are not release inputs",
            )
            if member.isfile():
                handle = archive.extractfile(member)
                require(handle is not None, "Unreadable sdist member")
                assert handle is not None
                relative = "/".join(parts[1:])
                require(relative not in members, "Duplicate sdist member")
                members[relative] = handle.read()
    return members


def verify_artifacts(directory: Path, version: str) -> dict[str, str]:
    """
    Check the built wheel and sdist against each other and the source version.

    Every module in the wheel must be byte-identical to the sdist's copy, so
    what was reviewed and tested is what an index serves.

    Example:
        Exercise verify_artifacts through a consuming regression::

            python -m pytest -q tests/scripts/test_release_checks.py

    :param directory: Directory holding exactly one wheel and one sdist.
    :param version: Version declared in ``pyproject.toml``.
    :return: Mapping of file name to SHA-256 digest.
    """
    wheel, sdist = distribution_files(directory)
    stem = f"{STEM}-{version}"
    require(wheel.name == stem + "-py3-none-any.whl", "Unexpected wheel filename")
    require(sdist.name == stem + ".tar.gz", "Unexpected sdist filename")
    source = _sdist_members(sdist, stem)
    for name in ("pyproject.toml", "README.md", "LICENSE", "COPYRIGHT", "PKG-INFO"):
        require(name in source, f"Missing sdist member: {name}")
    project = tomllib.loads(source["pyproject.toml"].decode())["project"]
    require(project["version"] == version, "Wrong source version")
    require(WARNING in source["README.md"].decode()[:400], "README lost its warning")
    check_metadata(source["PKG-INFO"], version)
    info = stem + ".dist-info/"
    data = stem + ".data/"
    with zipfile.ZipFile(wheel) as archive:
        names = archive.namelist()
        require(len(names) == len(set(names)), "Duplicate wheel members")
        check_metadata(archive.read(info + "METADATA"), version)
        top = {name.split("/", 1)[0] for name in names}
        require(
            top <= WHEEL_TOP_LEVEL | {info.rstrip("/"), data.rstrip("/")},
            f"Wheel contains unexpected top-level entries: {sorted(top)}",
        )
        modules = {name for name in names if name.endswith(".py")}
        require(bool(modules), "Wheel contains no modules")
        for name in modules:
            require(
                archive.read(name) == source.get("src/" + name),
                f"Wheel/source mismatch: {name}",
            )
        for name in ("LICENSE", "COPYRIGHT"):
            require(
                archive.read(info + "licenses/" + name) == source[name],
                f"License mismatch: {name}",
            )
    return {path.name: digest(path.read_bytes()) for path in (wheel, sdist)}


def read_url(url: str) -> bytes:
    """
    Fetch a URL with a release-check user agent.

    Example:
        Exercise read_url through a consuming regression::

            python -m pytest -q tests/scripts/test_release_checks.py

    :param url: HTTPS URL to fetch.
    :return: Response body.
    """
    request = urllib.request.Request(
        url, headers={"User-Agent": "liuxin-host-release-check/1"}
    )
    with urllib.request.urlopen(request, timeout=30) as response:
        return response.read()


def _download(entry: dict, output: Path) -> None:
    """
    Download one index file entry and check its origin and SHA-256 digest.

    Example:
        Exercise _download through a consuming regression::

            python -m pytest -q tests/scripts/test_release_checks.py

    :param entry: One ``urls`` entry from the index JSON API.
    :param output: Directory to write the file into.
    :return: None.
    """
    url = urllib.parse.urlsplit(entry["url"])
    require(
        url.scheme == "https" and url.hostname in DOWNLOAD_HOSTS,
        "Unexpected distribution download origin",
    )
    payload = read_url(entry["url"])
    expected = entry["digests"]["sha256"]
    require(
        digest(payload) == expected, f"Downloaded hash conflict: {entry['filename']}"
    )
    output.mkdir(parents=True, exist_ok=True)
    (output / entry["filename"]).write_bytes(payload)


def sibling_requirements(pyproject: dict) -> list[str]:
    """
    Return the runtime requirements on distributions from this release train.

    Example:
        >>> sibling_requirements(
        ...     {"project": {"dependencies": ["lxml>=5", "liuxin-alpha-plugins>=0.2,<0.3"]}}
        ... )
        ['liuxin-alpha-plugins>=0.2,<0.3']

    :param pyproject: Parsed ``pyproject.toml``.
    :return: Requirement strings, in declaration order.
    """
    from packaging.requirements import Requirement

    return [
        value
        for value in pyproject["project"]["dependencies"]
        if Requirement(value).name in SIBLING_DISTRIBUTIONS
    ]


def select_release(requirement: str, record: dict) -> tuple[str, dict]:
    """
    Pick the newest non-yanked release with a wheel that satisfies a requirement.

    Example:
        >>> wheel = {"filename": "x-0.2.0-py3-none-any.whl", "packagetype": "bdist_wheel", "yanked": False}
        >>> select_release("x>=0.2.0,<0.3", {"releases": {"0.2.0": [wheel], "0.3.0": [wheel]}})[0]
        '0.2.0'

    :param requirement: Requirement string from ``pyproject.toml``.
    :param record: Project JSON from the index (``/pypi/<name>/json``).
    :return: The chosen version and its wheel file entry.
    """
    from packaging.requirements import Requirement
    from packaging.version import Version

    specifier = Requirement(requirement).specifier
    candidates = []
    for text, files in record.get("releases", {}).items():
        wheels = [
            entry
            for entry in files
            if entry.get("packagetype") == "bdist_wheel" and not entry.get("yanked")
        ]
        if wheels and specifier.contains(Version(text)):
            candidates.append((Version(text), text, wheels[0]))
    require(bool(candidates), f"No published release satisfies {requirement}")
    _, version, wheel = max(candidates, key=lambda item: item[0])
    return version, wheel


def fetch_sibling_wheels(index: str, pyproject: dict, output: Path) -> list[str]:
    """
    Download, from the target index, the SDK wheels the host will install with.

    The host must never reach an index before the SDK release it depends on.

    Example:
        Run before uploading anything::

            python scripts/release_checks.py dependencies --index testpypi --output sdk

    :param index: ``pypi`` or ``testpypi``.
    :param pyproject: Parsed ``pyproject.toml``.
    :param output: Directory to write the wheels into, for ``--find-links``.
    :return: ``name==version`` pins that were downloaded.
    """
    from packaging.requirements import Requirement

    pins = []
    for requirement in sibling_requirements(pyproject):
        name = Requirement(requirement).name
        try:
            record = json.loads(read_url(f"{INDEXES[index]}/pypi/{name}/json"))
        except urllib.error.HTTPError as error:
            if error.code != 404:
                raise
            raise ReleaseCheckError(
                f"{name} is not published on {index}; release it there first"
            ) from error
        version, wheel = select_release(requirement, record)
        _download(wheel, output)
        pins.append(f"{name}=={version}")
    print(f"{index}: dependencies available: {', '.join(pins)}")
    return pins


def verify_index(
    index: str,
    version: str,
    expected: dict[str, str],
    output: Path,
    *,
    allow_missing: bool = False,
) -> None:
    """
    Check that an index serves exactly the recorded files, and download them.

    Example:
        Exercise verify_index through a consuming regression::

            python -m pytest -q tests/scripts/test_release_checks.py

    :param index: ``pypi`` or ``testpypi``.
    :param version: Version being released.
    :param expected: Recorded file name to SHA-256 digest mapping.
    :param output: Directory to write the downloads into.
    :param allow_missing: Accept a version or files not yet published (pre-upload).
    :return: None.
    """
    endpoint = f"{INDEXES[index]}/pypi/{NAME}/{version}/json"
    try:
        record = json.loads(read_url(endpoint))
    except urllib.error.HTTPError as error:
        if error.code == 404 and allow_missing:
            print(f"{index}: version is not yet published")
            return
        raise
    entries = {entry["filename"]: entry for entry in record["urls"]}
    require(set(entries) <= set(expected), "Index contains unexpected release files")
    if not allow_missing:
        require(set(entries) == set(expected), "Index is missing release files")
    for name, entry in entries.items():
        require(not entry.get("yanked"), f"Release file is yanked: {name}")
        require(
            entry["digests"]["sha256"] == expected[name], f"Index hash conflict: {name}"
        )
        _download(entry, output)
    print(f"{index}: verified {len(entries)} published artifact hashes")


def _retrying(action, attempts: int = 6, delay: float = 10.0) -> None:
    """
    Run an index action, retrying while the index is propagating or busy.

    Example:
        >>> _retrying(lambda: None)

    :param action: Zero-argument callable to run.
    :param attempts: Maximum attempts.
    :param delay: Seconds between attempts.
    :return: None.
    """
    for attempt in range(attempts):
        try:
            action()
            return
        except urllib.error.HTTPError as error:
            if error.code not in RETRYABLE_HTTP or attempt == attempts - 1:
                raise
            time.sleep(delay)


def main(argv: list[str] | None = None) -> None:
    """
    Run one release-check subcommand.

    Example:
        Exercise main through a consuming regression::

            python -m pytest -q tests/scripts/test_release_checks.py

    :param argv: Arguments; defaults to ``sys.argv[1:]``.
    :return: None.
    """
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    guard = commands.add_parser("guard")
    guard.add_argument("--target", choices=INDEXES, required=True)
    dependencies = commands.add_parser("dependencies")
    dependencies.add_argument("--index", choices=INDEXES, required=True)
    dependencies.add_argument("--output", type=Path, required=True)
    artifacts = commands.add_parser("artifacts")
    artifacts.add_argument("--dist", type=Path, required=True)
    artifacts.add_argument("--evidence", type=Path)
    index = commands.add_parser("index")
    index.add_argument("--index", choices=INDEXES, required=True)
    index.add_argument("--record", type=Path, required=True)
    index.add_argument("--output", type=Path, required=True)
    index.add_argument("--allow-missing", action="store_true")
    args = parser.parse_args(argv)
    if args.command == "index":
        record = json.loads(args.record.read_text())
        _retrying(
            lambda: verify_index(
                args.index,
                record["version"],
                record["sha256"],
                args.output,
                allow_missing=args.allow_missing,
            )
        )
        return
    pyproject = tomllib.loads(Path("pyproject.toml").read_text())
    version = pyproject["project"]["version"]
    if args.command == "guard":
        guard_release(version, args.target)
        return
    if args.command == "dependencies":
        _retrying(lambda: fetch_sibling_wheels(args.index, pyproject, args.output))
        return
    hashes = verify_artifacts(args.dist, version)
    if args.evidence:
        args.evidence.mkdir(parents=True, exist_ok=True)
        commit = subprocess.check_output(
            ["git", "rev-parse", "HEAD"], text=True
        ).strip()
        record = {"name": NAME, "version": version, "commit": commit, "sha256": hashes}
        (args.evidence / "release.json").write_text(json.dumps(record, indent=2) + "\n")
        (args.evidence / "SHA256SUMS").write_text(
            "".join(f"{value}  {name}\n" for name, value in sorted(hashes.items()))
        )
    print(json.dumps({"version": version, "sha256": hashes}, indent=2))


if __name__ == "__main__":
    main()

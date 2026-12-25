"""
Pin the host release checks: identity, SDK availability, artifacts and index hashes.

The checks guard an irreversible upload, so each refusal is exercised directly
with small synthetic distributions rather than a full build.

Example:
    Run the release check regressions::

        python -m pytest -q tests/scripts/test_release_checks.py
"""

from __future__ import annotations

import io
import json
import tarfile
import zipfile
from pathlib import Path

import pytest

from scripts import release_checks as checks

VERSION = "0.1.0"
README = (
    "# LiuXin-alpha\n\nPublic, development fork of LiuXin. Alpha. DO NOT USE IN PROD.\n"
)
MODULE = b'"""Example module."""\n'


def _metadata(version: str = VERSION, *, classifier: bool = True) -> str:
    """
    Build core metadata like setuptools writes for the host.

    Example:
        Exercise  metadata through a consuming regression::

            python -m pytest -q tests/scripts/test_release_checks.py


    :param version: Version to declare.
    :param classifier: Include the Pre-Alpha classifier.
    :return: ``METADATA``/``PKG-INFO`` text.
    """
    lines = [
        "Metadata-Version: 2.4",
        f"Name: {checks.NAME}",
        f"Version: {version}",
        "License-Expression: GPL-3.0-only",
        "Requires-Python: >=3.14",
        "Description-Content-Type: text/markdown",
        "Requires-Dist: liuxin-alpha-plugins<0.3,>=0.2.0",
        'Requires-Dist: pytest>=7.4; extra == "test"',
        f"Project-URL: Repository, https://github.com/{checks.REPOSITORY}",
        f"Project-URL: Documentation, https://github.com/{checks.REPOSITORY}/blob/main/docs/README.md",
        f"Project-URL: Issues, https://github.com/{checks.REPOSITORY}/issues",
    ]
    if classifier:
        lines.append(f"Classifier: {checks.CLASSIFIER}")
    return "\n".join(lines) + "\n\n" + README


def _build(
    directory: Path,
    *,
    version: str = VERSION,
    wheel_extra: dict[str, bytes] | None = None,
    wheel_module: bytes = MODULE,
    classifier: bool = True,
) -> Path:
    """
    Write a matching synthetic wheel and sdist into a directory.

    Example:
        Exercise  build through a consuming regression::

            python -m pytest -q tests/scripts/test_release_checks.py


    :param directory: Destination directory.
    :param version: Version for names and metadata.
    :param wheel_extra: Additional wheel members.
    :param wheel_module: Bytes of the wheel's copy of the example module.
    :param classifier: Include the Pre-Alpha classifier.
    :return: The directory.
    """
    directory.mkdir(parents=True, exist_ok=True)
    stem = f"{checks.STEM}-{version}"
    metadata = _metadata(version, classifier=classifier).encode()
    with zipfile.ZipFile(directory / f"{stem}-py3-none-any.whl", "w") as archive:
        archive.writestr("LiuXin_alpha/__init__.py", wheel_module)
        archive.writestr("past/__init__.py", MODULE)
        archive.writestr(f"{stem}.dist-info/METADATA", metadata)
        archive.writestr(f"{stem}.dist-info/licenses/LICENSE", b"GPL")
        archive.writestr(f"{stem}.dist-info/licenses/COPYRIGHT", b"Copyright")
        for name, data in (wheel_extra or {}).items():
            archive.writestr(name, data)
    members = {
        "pyproject.toml": f'[project]\nname = "{checks.NAME}"\nversion = "{version}"\n'.encode(),
        "README.md": README.encode(),
        "LICENSE": b"GPL",
        "COPYRIGHT": b"Copyright",
        "PKG-INFO": metadata,
        "src/LiuXin_alpha/__init__.py": MODULE,
        "src/past/__init__.py": MODULE,
    }
    with tarfile.open(directory / f"{stem}.tar.gz", "w:gz") as archive:
        for name, data in members.items():
            info = tarfile.TarInfo(f"{stem}/{name}")
            info.size = len(data)
            archive.addfile(info, io.BytesIO(data))
    return directory


def test_matching_distributions_pass_and_report_hashes(tmp_path: Path) -> None:
    """
    Accept a consistent wheel and sdist and return one digest per file.

    Example:
        Exercise test matching distributions pass and report hashes through a consuming regression::

            python -m pytest -q tests/scripts/test_release_checks.py


    :param tmp_path: Pytest temporary directory.
    :return: None.
    """
    hashes = checks.verify_artifacts(_build(tmp_path / "dist"), VERSION)
    assert set(hashes) == {
        "liuxin_alpha-0.1.0-py3-none-any.whl",
        "liuxin_alpha-0.1.0.tar.gz",
    }


@pytest.mark.parametrize(
    ("options", "message"),
    [
        ({"wheel_module": b"changed\n"}, "Wheel/source mismatch"),
        ({"wheel_extra": {"tests/test_x.py": MODULE}}, "unexpected top-level"),
        ({"classifier": False}, "Pre-Alpha classifier"),
    ],
)
def test_inconsistent_distributions_are_refused(
    tmp_path: Path, options: dict, message: str
) -> None:
    """
    Refuse a wheel that differs from its sdist, leaks files or loses metadata.

    Example:
        Exercise test inconsistent distributions are refused through a consuming regression::

            python -m pytest -q tests/scripts/test_release_checks.py


    :param tmp_path: Pytest temporary directory.
    :param options: Build options that introduce the defect.
    :param message: Expected refusal.
    :return: None.
    """
    with pytest.raises(checks.ReleaseCheckError, match=message):
        checks.verify_artifacts(_build(tmp_path / "dist", **options), VERSION)


def test_version_must_match_the_source(tmp_path: Path) -> None:
    """
    Refuse distributions built from a different version than the checkout.

    Example:
        Exercise test version must match the source through a consuming regression::

            python -m pytest -q tests/scripts/test_release_checks.py


    :param tmp_path: Pytest temporary directory.
    :return: None.
    """
    with pytest.raises(checks.ReleaseCheckError, match="Unexpected wheel filename"):
        checks.verify_artifacts(_build(tmp_path / "dist", version="0.1.1"), VERSION)


def test_stray_files_in_the_distribution_directory_are_refused(tmp_path: Path) -> None:
    """
    Upload only the wheel and sdist, never other files left in the directory.

    Example:
        Exercise test stray files in the distribution directory are refused through a consuming regression::

            python -m pytest -q tests/scripts/test_release_checks.py


    :param tmp_path: Pytest temporary directory.
    :return: None.
    """
    dist = _build(tmp_path / "dist")
    (dist / "notes.txt").write_text("stray")
    with pytest.raises(checks.ReleaseCheckError, match="only the wheel and sdist"):
        checks.distribution_files(dist)


@pytest.mark.parametrize("version", ["0.1.0", "0.1.0a1", "0.1.0rc2"])
def test_testpypi_accepts_final_and_pre_releases(version: str) -> None:
    """
    Let TestPyPI rehearsals use pre-releases as well as final versions.

    Example:
        Exercise test testpypi accepts final and pre releases through a consuming regression::

            python -m pytest -q tests/scripts/test_release_checks.py


    :param version: Version under test.
    :return: None.
    """
    checks.check_release_identity(
        f"refs/tags/v{version}",
        "workflow_dispatch",
        checks.REPOSITORY,
        version,
        "testpypi",
    )


@pytest.mark.parametrize(
    ("ref", "event", "repository", "version", "target", "message"),
    [
        ("refs/tags/v0.1.0a1", "workflow_dispatch", None, "0.1.0a1", "pypi", "final"),
        ("refs/tags/v0.1.0", "push", None, "0.1.0", "testpypi", "manual dispatch"),
        (
            "refs/tags/v0.1.0",
            "workflow_dispatch",
            "fork/x",
            "0.1.0",
            "testpypi",
            "host",
        ),
        ("refs/heads/main", "workflow_dispatch", None, "0.1.0", "testpypi", "tag"),
        (
            "refs/tags/v0.1.0.dev1",
            "workflow_dispatch",
            None,
            "0.1.0.dev1",
            "testpypi",
            "pre-release",
        ),
        (
            "refs/tags/v0.1.0",
            "workflow_dispatch",
            None,
            "0.1.0",
            "elsewhere",
            "Unknown",
        ),
    ],
)
def test_release_identity_refusals(
    ref: str,
    event: str,
    repository: str | None,
    version: str,
    target: str,
    message: str,
) -> None:
    """
    Refuse the wrong event, fork, ref, version form or target.

    Example:
        Exercise test release identity refusals through a consuming regression::

            python -m pytest -q tests/scripts/test_release_checks.py


    :param ref: ``GITHUB_REF`` under test.
    :param event: ``GITHUB_EVENT_NAME`` under test.
    :param repository: Repository, or ``None`` for the host repository.
    :param version: Version under test.
    :param target: Release target under test.
    :param message: Expected refusal.
    :return: None.
    """
    with pytest.raises(checks.ReleaseCheckError, match=message):
        checks.check_release_identity(
            ref, event, repository or checks.REPOSITORY, version, target
        )


def _sdk_record(*versions: str, yanked: tuple[str, ...] = ()) -> dict:
    """
    Build an index project record with one wheel per version.

    Example:
        Exercise  sdk record through a consuming regression::

            python -m pytest -q tests/scripts/test_release_checks.py


    :param versions: Published versions.
    :param yanked: Versions whose wheel is yanked.
    :return: JSON-API style record.
    """
    return {
        "releases": {
            version: [
                {
                    "filename": f"liuxin_alpha_plugins-{version}-py3-none-any.whl",
                    "packagetype": "bdist_wheel",
                    "yanked": version in yanked,
                }
            ]
            for version in versions
        }
    }


def test_newest_satisfying_sdk_release_is_selected() -> None:
    """
    Install against the newest SDK the host accepts, skipping yanked files.

    Example:
        Exercise test newest satisfying sdk release is selected through a consuming regression::

            python -m pytest -q tests/scripts/test_release_checks.py


    :return: None.
    """
    record = _sdk_record("0.1.0", "0.2.0", "0.2.1", "0.2.2", "0.3.0", yanked=("0.2.2",))
    version, wheel = checks.select_release("liuxin-alpha-plugins>=0.2.0,<0.3", record)
    assert version == "0.2.1"
    assert wheel["filename"].endswith("0.2.1-py3-none-any.whl")


def test_missing_sdk_release_blocks_the_host() -> None:
    """
    Refuse to publish the host before an SDK release it accepts is on the index.

    Example:
        Exercise test missing sdk release blocks the host through a consuming regression::

            python -m pytest -q tests/scripts/test_release_checks.py


    :return: None.
    """
    with pytest.raises(checks.ReleaseCheckError, match="No published release"):
        checks.select_release(
            "liuxin-alpha-plugins>=0.2.0,<0.3", _sdk_record("0.1.0", "0.2.0a1")
        )


def test_only_release_train_dependencies_are_index_checked() -> None:
    """
    Check the host's own SDK dependency, and nothing from the wider ecosystem.

    Example:
        Exercise test only release train dependencies are index checked through a consuming regression::

            python -m pytest -q tests/scripts/test_release_checks.py


    :return: None.
    """
    pyproject = checks.tomllib.loads(
        (Path(__file__).resolve().parents[2] / "pyproject.toml").read_text()
    )
    assert checks.sibling_requirements(pyproject) == [
        "liuxin-alpha-plugins>=0.2.0,<0.3"
    ]


def test_checkout_metadata_satisfies_the_release_contract() -> None:
    """
    Keep the checkout's package metadata publishable.

    Example:
        Exercise test checkout metadata satisfies the release contract through a consuming regression::

            python -m pytest -q tests/scripts/test_release_checks.py


    :return: None.
    """
    root = Path(__file__).resolve().parents[2]
    project = checks.tomllib.loads((root / "pyproject.toml").read_text())["project"]
    assert project["name"] == checks.NAME
    assert checks.CLASSIFIER in project["classifiers"]
    assert set(project["urls"]) >= {"Repository", "Documentation", "Issues"}
    for url in project["urls"].values():
        assert url.startswith(f"https://github.com/{checks.REPOSITORY}")
    assert checks.WARNING in (root / "README.md").read_text()[:400]


def test_index_refuses_files_it_did_not_build(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """
    Refuse an index whose files differ from the recorded build.

    Example:
        Exercise test index refuses files it did not build through a consuming regression::

            python -m pytest -q tests/scripts/test_release_checks.py


    :param tmp_path: Pytest temporary directory.
    :param monkeypatch: Pytest monkeypatch fixture.
    :return: None.
    """
    record = {
        "urls": [
            {
                "filename": "liuxin_alpha-0.1.0.tar.gz",
                "digests": {"sha256": "0" * 64},
                "url": "https://test-files.pythonhosted.org/x.tar.gz",
            }
        ]
    }
    monkeypatch.setattr(checks, "read_url", lambda url: json.dumps(record).encode())
    with pytest.raises(checks.ReleaseCheckError, match="Index hash conflict"):
        checks.verify_index(
            "testpypi",
            VERSION,
            {"liuxin_alpha-0.1.0.tar.gz": "1" * 64},
            tmp_path,
            allow_missing=True,
        )

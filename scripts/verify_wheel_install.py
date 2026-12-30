#!/usr/bin/env python3
"""
Provide verify wheel install utility behavior.

The module keeps compatibility policy, normalization and resource ownership explicit
for callers.

Example:
    Exercise verify wheel install through a consuming regression::

        python -m pytest -q tests/scripts/test_ci_workflow_contracts.py
"""

from __future__ import annotations

import argparse
import json
import os
import re
import sys
import tempfile
import zipfile
from pathlib import Path, PurePosixPath

from liuxin_testing import Run, run_process, supervised_main

try:
    from scripts.verify_wheel import REQUIRED_MEMBERS, RETIRED_CACHE_PATHS
except ModuleNotFoundError:
    from verify_wheel import REQUIRED_MEMBERS, RETIRED_CACHE_PATHS

REPO_ROOT = Path(__file__).resolve().parents[1]
PACKAGE_ROOT = PurePosixPath("LiuXin_alpha")
SCHEMA_PACKAGE = PACKAGE_ROOT.joinpath(
    "databases",
    "database_driver_plugins",
    "SQL",
    "database_generator_frbr",
)
SCHEMA_SOURCE = REPO_ROOT.joinpath(
    "src",
    "LiuXin_alpha",
    "databases",
    "database_driver_plugins",
    "SQL",
    "database_generator_frbr",
)
CALIBRE_RESOURCE_PACKAGE = PACKAGE_ROOT / "resources" / "calibre"
CALIBRE_RESOURCE_SOURCE = REPO_ROOT / "src" / "LiuXin_alpha" / "resources" / "calibre"
INSTALLED_CONVERSION_SMOKE = REPO_ROOT / "scripts" / "run_installed_conversion_smoke.py"
REQUIRED_MODULE_ASSETS = (
    PACKAGE_ROOT / "catalog" / "py.typed",
    PACKAGE_ROOT / "providers" / "py.typed",
    PACKAGE_ROOT / "databases" / "py.typed",
    PACKAGE_ROOT / "utils" / "calibre_compat" / "database_generator" / "py.typed",
    PACKAGE_ROOT / "startup_scripts" / "LX_folders",
    PACKAGE_ROOT / "startup_scripts" / "lx_folders.json",
    PACKAGE_ROOT / "utils" / "libraries" / "iso639" / "ISO-639-2_utf-8.txt",
    PACKAGE_ROOT / "utils" / "libraries" / "iso639" / "iso_codes.json.gz",
    PACKAGE_ROOT / "metadata" / "upstream_calibre" / "mime.types",
    PACKAGE_ROOT / "utils" / "libraries" / "python_dateutil" / "LICENSE",
    PACKAGE_ROOT
    / "utils"
    / "libraries"
    / "liuxin_dateutil"
    / "zoneinfo"
    / "zoneinfo-2010g.tar.gz",
)
REQUIRED_SCHEMA_SPECS = (
    "aggregate_tables.toml",
    "interlink_table_requests.toml",
    "intralink_table_requests.toml",
)
REQUIRED_MAN_PAGES = ("liuxin.1", "liuxin-ingest.1", "liuxin-ingest-web.1")
EXCLUDED_PACKAGE_PREFIXES = (
    *RETIRED_CACHE_PATHS,
    "LiuXin_alpha/customize/",
    "LiuXin_alpha/plugin_system/",
    "LiuXin_tests/",
    "LiuXin_alpha/library/api/",
    "LiuXin_alpha/library/backup.py",
    "LiuXin_alpha/library/restore.py",
    "LiuXin_alpha/library/legacy.py",
    "LiuXin_alpha/library/backend.py",
    "LiuXin_alpha/working-memory/",
    "LiuXin_alpha/file_formats/lrf/html/demo/",
    "LiuXin_alpha/file_formats/oeb/display/test-cfi/",
    "LiuXin_alpha/file_formats/oeb/polish/tests/",
    "LiuXin_alpha/utils/decompression/rarfile/test/",
)


class WheelVerificationError(RuntimeError):
    """
    Report a wheel-content or installed-runtime packaging regression.

    Example:
        Exercise WheelVerificationError through a consuming regression::

            python -m pytest -q tests/scripts/test_ci_workflow_contracts.py
    """


def _origin_check_program(install_root: Path) -> str:
    """
    Build the isolated subprocess check for package/dependency origins.

    Example:
        Exercise  origin check program through a consuming regression::

            python -m pytest -q tests/scripts/test_ci_workflow_contracts.py


    :param install_root: Value supplied for install root under the utility contract.
    :return: The normalized value, metadata record, path, stream result or collection
        described above.
    """

    return "\n".join(
        (
            "import importlib",
            "import importlib.util",
            "import json",
            "from pathlib import Path",
            f"root = Path({str(install_root)!r}).resolve()",
            (
                "names = ('LiuXin_alpha', 'LiuXin_alpha.plugins.application', "
                "'LiuXin_alpha.plugins.contracts', 'chardet', 'cssselect', 'cssutils', "
                "'lxml', 'numpy', 'PIL', 'regex', 'past', 'past.builtins', "
                "'LiuXin_alpha.utils.image_tools.img', "
                "'LiuXin_alpha.caches.field_metadata', "
                "'LiuXin_alpha.utils.calibre_compat.caches.calibre.cache', "
                "'LiuXin_alpha.utils.calibre_compat.caches.search', "
                "'LiuXin_alpha.utils.calibre_compat.metadata.field_metadata', "
                "'LiuXin_alpha.utils.calibre_compat.database_generator', "
                "'LiuXin_alpha.utils.calibre_compat.database_generator.database_generator', "
                "'LiuXin_alpha.utils.calibre_compat.database_generator.library_builder')"
            ),
            "origins = {}",
            "for name in names:",
            "    module = importlib.import_module(name)",
            "    origins[name] = str(Path(module.__file__).resolve())",
            "assert all(Path(path).is_relative_to(root) for path in origins.values())",
            "from contextlib import closing",
            "import sqlite3",
            "from LiuXin_alpha.utils.calibre_compat import database_generator as cal_gen",
            "for path in cal_gen.calibre_sql_paths().values():",
            "    assert Path(path).resolve().is_relative_to(root)",
            "    assert Path(path).is_file()",
            "with closing(sqlite3.connect(':memory:')) as connection:",
            "    cal_gen.create_new_database(connection)",
            "    cal_gen.validate_metadata_database(connection)",
            "assert importlib.util.find_spec('LiuXin_alpha.customize') is None",
            "assert importlib.util.find_spec('LiuXin_alpha.plugin_system') is None",
            f"retired = {tuple(path.removesuffix('/').removesuffix('.py').replace('/', '.') for path in RETIRED_CACHE_PATHS)!r}",
            "for name in retired:",
            "    try: spec = importlib.util.find_spec(name)",
            "    except ModuleNotFoundError: spec = None",
            "    assert spec is None, name",
            "host = importlib.import_module('LiuXin_alpha.plugins.application')",
            "assert host._initialized_plugins is None",
            "from LiuXin_alpha.utils.image_tools import img",
            "from PIL import Image",
            "from io import BytesIO",
            "image = BytesIO()",
            "Image.new('RGBA', (20, 10), (255, 0, 0, 128)).save(image, format='PNG')",
            "width, height, data = img.scale_image(image.getvalue(), width=10, height=10, as_png=True)",
            "assert (width, height) == (10, 5)",
            "assert Image.open(BytesIO(data)).size == (10, 5)",
            "print(json.dumps(origins, sort_keys=True))",
        )
    )


def expected_runtime_assets(repo_root: Path = REPO_ROOT) -> frozenset[str]:
    """
    Return package-relative files which the maintained runtime opens directly.

    Example:
        Exercise expected runtime assets through a consuming regression::

            python -m pytest -q tests/scripts/test_ci_workflow_contracts.py


    :param repo_root: Value supplied for repo root under the utility contract.
    :return: The normalized value, metadata record, path, stream result or collection
        described above.
    """

    schema_source = repo_root / SCHEMA_SOURCE.relative_to(REPO_ROOT)
    schema_package = SCHEMA_PACKAGE
    expected = {path.as_posix() for path in REQUIRED_MODULE_ASSETS} | REQUIRED_MEMBERS
    expected.update(
        (schema_package / filename).as_posix() for filename in REQUIRED_SCHEMA_SPECS
    )
    for folder in ("aggregate_sql", "table_sql", "trigger_sql"):
        for source_path in sorted((schema_source / folder).rglob("*.sql")):
            expected.add(
                (schema_package / source_path.relative_to(schema_source)).as_posix()
            )
    for package in (
        PurePosixPath("LiuXin_alpha/file_formats/oeb/display"),
        PurePosixPath("LiuXin_alpha/file_formats/oeb/polish"),
    ):
        source = repo_root / "src" / Path(package.as_posix())
        expected.update(
            (package / source_path.name).as_posix()
            for source_path in sorted(source.glob("*.coffee"))
        )
    resource_source = repo_root / CALIBRE_RESOURCE_SOURCE.relative_to(REPO_ROOT)
    expected.update(
        (CALIBRE_RESOURCE_PACKAGE / source_path.relative_to(resource_source)).as_posix()
        for source_path in sorted(resource_source.rglob("*"))
        if source_path.is_file()
    )
    return frozenset(expected)


def inspect_wheel(wheel: Path, repo_root: Path = REPO_ROOT) -> dict[str, object]:
    """
    Check discovery boundaries and all source-controlled runtime assets.

    Example:
        Exercise inspect wheel through a consuming regression::

            python -m pytest -q tests/scripts/test_ci_workflow_contracts.py


    :param wheel: Value supplied for wheel under the utility contract.
    :param repo_root: Value supplied for repo root under the utility contract.
    :return: The normalized value, metadata record, path, stream result or collection
        described above.
    """

    try:
        with zipfile.ZipFile(wheel) as archive:
            names = frozenset(archive.namelist())
    except (OSError, zipfile.BadZipFile) as exc:
        raise WheelVerificationError(f"Cannot read wheel {wheel}: {exc}") from exc

    unwanted = sorted(
        name for name in names if name.startswith(EXCLUDED_PACKAGE_PREFIXES)
    )
    if unwanted:
        raise WheelVerificationError(
            "Excluded test, demo or retired modules leaked into the wheel: "
            + ", ".join(unwanted[:5])
        )

    obsolete_sources = sorted(
        name
        for name in names
        if name == "LiuXin_alpha/utils/plugins/linux/images_rc.py"
        or re.search(r" \(\d+\)\.py$", name)
    )
    if obsolete_sources:
        raise WheelVerificationError(
            "Unused source artifacts leaked into the wheel: "
            + ", ".join(obsolete_sources)
        )

    missing = sorted(expected_runtime_assets(repo_root) - names)
    if missing:
        raise WheelVerificationError(
            "Wheel is missing runtime package assets:\n  - " + "\n  - ".join(missing)
        )

    compatibility_files = {"past/__init__.py", "past/builtins.py"}
    missing_compatibility = sorted(compatibility_files - names)
    if missing_compatibility:
        raise WheelVerificationError(
            "Wheel is missing the local past compatibility shim: "
            + ", ".join(missing_compatibility)
        )

    missing_manuals = [
        page
        for page in REQUIRED_MAN_PAGES
        if not any(name.endswith(f".data/data/share/man/man1/{page}") for name in names)
    ]
    if missing_manuals:
        raise WheelVerificationError(
            "Wheel is missing installed manual pages: " + ", ".join(missing_manuals)
        )

    python_files = sum(name.endswith(".py") for name in names)
    return {
        "wheel": str(wheel),
        "entries": len(names),
        "python_files": python_files,
        "man_pages": len(REQUIRED_MAN_PAGES),
        "runtime_assets": len(expected_runtime_assets(repo_root)),
        "calibre_resource_assets": sum(
            name.startswith(CALIBRE_RESOURCE_PACKAGE.as_posix() + "/") for name in names
        ),
    }


def _run_installed_runtime(wheel: Path) -> dict[str, object]:
    """
    Install one wheel with conversion extras, initialize, and convert.

    Example:
        Exercise  run installed runtime through a consuming regression::

            python -m pytest -q tests/scripts/test_ci_workflow_contracts.py


    :param wheel: Value supplied for wheel under the utility contract.
    :return: The normalized value, metadata record, path, stream result or collection
        described above.
    """

    with Run(), tempfile.TemporaryDirectory(prefix="liuxin-wheel-check-") as temporary:
        temporary_root = Path(temporary)
        install_root = temporary_root / "installed"
        system_root = temporary_root / "system"
        state_root = temporary_root / "state"
        requirement = f"liuxin-alpha[conversion] @ {wheel.resolve().as_uri()}"
        install = run_process(
            [
                sys.executable,
                "-m",
                "pip",
                "install",
                "--disable-pip-version-check",
                "--ignore-installed",
                "--target",
                str(install_root),
                "--find-links",
                str(wheel.resolve().parent),
                requirement,
            ],
            cwd=temporary_root,
            capture_output=True,
            text=True,
        )
        if install.returncode:
            raise WheelVerificationError(
                "pip could not install the wheel:\n" + install.stderr.strip()
            )

        environment = os.environ.copy()
        environment.update(
            {
                "LIUXIN_BASE_DIR": str(state_root),
                "LIUXIN_CONFIG_DIR": str(state_root / "config"),
                "LIUXIN_PREFS_DIR": str(state_root / "preferences"),
                "CALIBRE_CONFIG_DIRECTORY": str(state_root / "config"),
                "PYTHONDONTWRITEBYTECODE": "1",
                "PYTHONNOUSERSITE": "1",
                "PYTHONPATH": str(install_root),
            }
        )
        origin_check = run_process(
            [
                sys.executable,
                "-c",
                _origin_check_program(install_root),
            ],
            cwd=temporary_root,
            env=environment,
            capture_output=True,
            text=True,
        )
        if origin_check.returncode:
            raise WheelVerificationError(
                "The smoke process did not import the target-installed wheel:\n"
                + origin_check.stderr.strip()
            )

        results: list[dict[str, object]] = []
        for _ in range(2):
            completed = run_process(
                [
                    sys.executable,
                    "-m",
                    "LiuXin_alpha.surfaces.cli",
                    "init",
                    str(system_root),
                    "--compact",
                ],
                cwd=temporary_root,
                env=environment,
                capture_output=True,
                text=True,
            )
            if completed.returncode:
                detail = completed.stderr.strip() or completed.stdout.strip()
                raise WheelVerificationError(
                    f"Installed `liuxin init` failed with {completed.returncode}:\n{detail}"
                )
            try:
                results.append(json.loads(completed.stdout))
            except json.JSONDecodeError as exc:
                raise WheelVerificationError(
                    "Installed `liuxin init` did not emit its JSON receipt:\n"
                    + completed.stdout.strip()
                ) from exc

        if results[0].get("database_created") is not True:
            raise WheelVerificationError(
                "First installed init did not create a catalogue"
            )
        if results[1].get("database_created") is not False:
            raise WheelVerificationError(
                "Second installed init did not reopen the catalogue"
            )
        database = system_root / "catalogue.sqlite"
        if not database.is_file():
            raise WheelVerificationError(f"Installed init did not create {database}")
        conversion = run_process(
            [
                sys.executable,
                str(INSTALLED_CONVERSION_SMOKE),
                str(temporary_root / "conversion"),
                str(install_root),
            ],
            cwd=temporary_root,
            env=environment,
            capture_output=True,
            text=True,
        )
        if conversion.returncode:
            detail = conversion.stderr.strip() or conversion.stdout.strip()
            raise WheelVerificationError(
                "Installed HTML-to-EPUB conversion failed:\n" + detail
            )
        try:
            conversion_result = json.loads(conversion.stdout)
            dependency_origins = json.loads(origin_check.stdout)
        except json.JSONDecodeError as exc:
            raise WheelVerificationError(
                "Installed runtime smoke did not emit valid JSON"
            ) from exc

        return {
            "dependency_origins": dependency_origins,
            "database_created": True,
            "database_reopened": True,
            "store_count": results[1].get("store_count"),
            "conversion": conversion_result,
        }


def verify_wheel(wheel: Path, repo_root: Path = REPO_ROOT) -> dict[str, object]:
    """
    Verify wheel contents, installed initialization, and conversion.

    Example:
        Exercise verify wheel through a consuming regression::

            python -m pytest -q tests/scripts/test_ci_workflow_contracts.py


    :param wheel: Value supplied for wheel under the utility contract.
    :param repo_root: Value supplied for repo root under the utility contract.
    :return: The normalized value, metadata record, path, stream result or collection
        described above.
    """

    content = inspect_wheel(wheel, repo_root)
    return {**content, "installed_smoke": _run_installed_runtime(wheel)}


def _build_parser() -> argparse.ArgumentParser:
    """
    Perform the build parser operation under explicit file-format and conversion rules.

    Example:
        Exercise  build parser through a consuming regression::

            python -m pytest -q tests/scripts/test_ci_workflow_contracts.py


    :return: The normalized value, metadata record, path, stream result or collection
        described above.
    """
    parser = argparse.ArgumentParser(
        description=(
            "Verify a LiuXin wheel, installed initialization, and HTML-to-EPUB "
            "conversion workflow."
        )
    )
    parser.add_argument("wheel", type=Path, help="Path to one built .whl file.")
    return parser


def main(argv: list[str] | None = None) -> int:
    """
    Run the wheel verification command.

    Example:
        Exercise main through a consuming regression::

            python -m pytest -q tests/scripts/test_ci_workflow_contracts.py


    :param argv: Value supplied for argv under the utility contract.
    :return: The normalized value, metadata record, path, stream result or collection
        described above.
    """

    args = _build_parser().parse_args(argv)
    try:
        result = verify_wheel(args.wheel)
    except WheelVerificationError as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1
    print(json.dumps(result, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(supervised_main(main, __file__))

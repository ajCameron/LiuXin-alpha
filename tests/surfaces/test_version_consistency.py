"""Keep project metadata, runtime constants and CLI version output aligned."""

import tomllib
from pathlib import Path

import pytest

from LiuXin_alpha import _version, constants


def test_versions_match_project_and_cli(capsys):
    from LiuXin_alpha.surfaces.cli.app import main

    root = Path(__file__).resolve().parents[2]
    project = tomllib.loads((root / "pyproject.toml").read_text())
    expected = project["project"]["version"]
    assert _version.__version__ == constants.__version__ == expected
    assert constants.LIUXIN_NUMERIC_VERSION == _version.LIUXIN_NUMERIC_VERSION
    assert ".".join(map(str, _version.LIUXIN_NUMERIC_VERSION)) == expected
    with pytest.raises(SystemExit) as result:
        main(["--version"])
    assert result.value.code == 0
    assert capsys.readouterr().out.strip() == f"LiuXin {expected}"

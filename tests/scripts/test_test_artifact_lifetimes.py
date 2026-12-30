"""Exercise the repaired host runner with actual small pytest children."""

import os

import pytest
from liuxin_testing import inventory

from scripts import run_core_torture_tests as torture


def test_torture_pass_removes_session_cache(tmp_path, monkeypatch):
    source = tmp_path / "test_session.py"
    source.write_text("""import pytest
@pytest.fixture(scope="session")
def cache(tmp_path_factory):
 p = tmp_path_factory.mktemp("session-cache") / "payload"
 p.write_bytes(b"x" * 4096)
 return p
def test_cache(cache): assert cache.exists()
""")
    artifacts = tmp_path / "artifacts"
    artifacts.mkdir()
    monkeypatch.setattr(torture, "ROOT", tmp_path)
    result = torture.run_cell(
        "session",
        ["-c", os.devnull, "-p", "liuxin_testing.pytest_plugin", str(source)],
        dict(os.environ),
        artifacts,
        20,
    )
    assert result["passed"], result
    assert (artifacts / "session.xml").exists()
    assert not list(artifacts.glob("*-work"))
    assert all(
        row["scratch_bytes"] == 0 for row in inventory() if row["state"] == "complete"
    )


def test_cleaner_refuses_global_aggressive_deletion(tmp_path):
    from scripts.clean_cached_test_assets import main

    with pytest.raises(SystemExit) as error:
        main(["--aggressive"])
    assert error.value.code == 2

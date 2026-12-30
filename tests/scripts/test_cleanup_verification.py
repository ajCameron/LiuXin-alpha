"""Check CI cleanup evidence against real run and process lifetimes."""

import json
import os
import subprocess
import sys
from pathlib import Path

import pytest
from liuxin_testing import Run, run_process

SCRIPT = Path(__file__).resolve().parents[2] / "scripts/check_test_cleanup.py"


@pytest.fixture
def registry(tmp_path, monkeypatch):
    root = tmp_path / "registry"
    monkeypatch.setenv("LIUXIN_TEST_ROOT", str(root))
    monkeypatch.delenv("LIUXIN_TEST_RUN_ID", raising=False)
    return root


def probe():
    return subprocess.run(
        [sys.executable, str(SCRIPT)], capture_output=True, text=True, timeout=10
    )


def test_verification_requires_a_finished_run(registry):
    assert probe().returncode == 1
    with Run() as run:
        (run.scratch / "payload").write_bytes(b"x" * 1024)
        assert probe().returncode == 1
    result = probe()
    assert result.returncode == 0, result.stdout + result.stderr
    assert json.loads(result.stdout)["scratch_bytes"] == 0


def test_verification_checks_stopped_workers_and_missing_evidence(registry):
    result = run_process(
        [sys.executable, "-c", "print('finished')"], capture_output=True
    )
    assert result.returncode == 0
    result = probe()
    assert result.returncode == 0, result.stdout + result.stderr
    report = json.loads(result.stdout)
    assert report["workers"] > 0 and report["live_recorded_processes"] == 0
    next((registry / "evidence").glob("*/worker-*.json")).unlink()
    assert probe().returncode != 0


def test_verification_preserves_case_cleanup_failures_after_final_cleanup(registry):
    with Run() as run:
        (run.scratch / "payload").write_bytes(b"x")
        run.record["gate_errors"] = ["Case cleanup failed: file was still open"]
    result = probe()
    report = json.loads(result.stdout)
    assert report["scratch_bytes"] == 0
    assert result.returncode == 1, result.stdout + result.stderr
    assert any("file was still open" in error for error in report["problems"])


def test_verification_rejects_disposed_record_for_a_live_process(registry):
    from liuxin_testing.ownership import atomic_json, identity

    with Run() as run:
        pass
    # A stale 'disposed' flag alone must not certify that its writer is gone.
    record = run.evidence / "worker-live.json"
    atomic_json(
        record, {"disposed": True, "guard": identity(os.getpid()), "members": []}
    )
    result = probe()
    assert result.returncode == 1, result.stdout + result.stderr
    assert json.loads(result.stdout)["live_recorded_processes"] == 1

"""Check CI cleanup evidence against real run and process lifetimes."""

import json
import os
import subprocess
import sys
import time
from pathlib import Path

import pytest
from liuxin_testing import Run, owned_process, run_process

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
        recovery = subprocess.run(
            [sys.executable, "-m", "liuxin_testing", "recover"],
            capture_output=True,
            text=True,
            timeout=15,
        )
        assert recovery.returncode == 0, recovery.stderr
        assert json.loads(recovery.stdout) == []
        assert (run.scratch / "payload").is_file()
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


@pytest.mark.parametrize("case_error", [False, True])
def test_recovery_after_abrupt_exit_cleans_payload_and_preserves_errors(
    registry, case_error
):
    """A dead CI supervisor can be recovered without erasing teardown failures."""
    program = """
import os, sys
from liuxin_testing import Run
from liuxin_testing.ownership import atomic_json
with Run() as run:
    (run.scratch / "payload").write_bytes(b"x" * 4096)
    if sys.argv[1] == "True":
        run.record["gate_errors"] = ["Case cleanup failed: held catalogue lock"]
        atomic_json(run.path, run.record)
    os._exit(23)
"""
    result = subprocess.run(
        [sys.executable, "-c", program, str(case_error)], timeout=15
    )
    assert result.returncode == 23
    before = probe()
    assert before.returncode == 1
    assert json.loads(before.stdout)["scratch_bytes"] >= 4096
    recovered = subprocess.run(
        [sys.executable, "-m", "liuxin_testing", "recover"],
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert recovered.returncode == 0, recovered.stdout + recovered.stderr
    assert {row["status"] for row in json.loads(recovered.stdout)} == {"recovered"}
    after = probe()
    report = json.loads(after.stdout)
    assert report["scratch_bytes"] == report["live_recorded_processes"] == 0
    assert after.returncode == int(case_error)
    if case_error:
        assert any("held catalogue lock" in error for error in report["problems"])


def test_inner_deadline_cleans_before_the_ci_job_limit(registry):
    """The supervisor returns a failing deadline status after disposing its payload."""
    program = """
import os, time
from pathlib import Path
(Path(os.environ["LIUXIN_TEST_SCRATCH"]) / "payload").write_bytes(b"x" * 4096)
print("payload created", flush=True)
time.sleep(30)
"""
    result = subprocess.run(
        [
            sys.executable,
            "-m",
            "liuxin_testing",
            "run",
            "--timeout",
            "3",
            "--",
            sys.executable,
            "-c",
            program,
        ],
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert "payload created" in result.stdout, result.stdout + result.stderr
    assert result.returncode == 124, result.stdout + result.stderr
    after = probe()
    assert after.returncode == 0, after.stdout + after.stderr
    report = json.loads(after.stdout)
    assert report["workers"] > 0
    assert report["scratch_bytes"] == report["live_recorded_processes"] == 0


@pytest.mark.skipif(os.name != "nt", reason="Windows job-tree cancellation")
def test_recovery_after_windows_kills_the_supervisor_and_workers(registry):
    """GitHub cancellation can kill the guard as well as pytest: recover both records."""
    ready = registry / "ready"
    program = """
import sys, time
from pathlib import Path
from liuxin_testing import Run
with Run() as run:
    (run.scratch / "payload").write_bytes(b"x" * 4096)
    Path(sys.argv[1]).write_text("ready")
    time.sleep(120)
"""
    with owned_process(
        [
            sys.executable,
            "-m",
            "liuxin_testing",
            "run",
            "--",
            sys.executable,
            "-c",
            program,
            str(ready),
        ],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    ) as process:
        deadline = time.monotonic() + 30
        while not ready.exists() and time.monotonic() < deadline:
            assert process.poll() is None
            time.sleep(0.05)
        assert ready.exists(), "Supervised writer did not start"
        # Context exit closes a kill-on-close Windows Job containing the CLI,
        # guard and payload together, without giving their finalizers a turn.
    before = probe()
    report = json.loads(before.stdout)
    assert before.returncode == 1
    assert report["scratch_bytes"] >= 4096
    assert report["workers"] > 0
    assert report["live_recorded_processes"] == 0
    recovered = subprocess.run(
        [sys.executable, "-m", "liuxin_testing", "recover"],
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert recovered.returncode == 0, recovered.stdout + recovered.stderr
    after = probe()
    assert after.returncode == 0, after.stdout + after.stderr

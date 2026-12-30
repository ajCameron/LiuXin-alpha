"""
Provide test ci workflow contracts utility behavior.

The module keeps compatibility policy, normalization and resource ownership explicit
for callers.

Example:
    Exercise test ci workflow contracts through a consuming regression::

        python -m pytest -q tests/scripts/test_ci_workflow_contracts.py
"""

from __future__ import annotations

import os
import shlex
import subprocess
from pathlib import Path

import pytest
import yaml

REPO_ROOT = Path(__file__).resolve().parents[2]
WORKFLOW_ROOT = REPO_ROOT / ".github/workflows"
PRIMARY = "tests-on-push.yml"
RELEASE = "release.yml"
MERGE_JOBS = {
    "packaging",
    "quality-modern",
    "file-formats-fast",
    "file-formats-heavy",
    "full",
    "database-regressions",
    "core-concurrency",
}
ALL_EVENTS = "github.event_name == 'push' || github.event_name == 'pull_request' || github.event_name == 'workflow_dispatch'"
MERGE_EVENTS = (
    "github.event_name == 'pull_request' || github.event_name == 'workflow_dispatch'"
)


def _workflow(name: str = PRIMARY) -> dict:
    # BaseLoader keeps GitHub's `on` key a string, not YAML 1.1's boolean True.
    """
    Perform the workflow operation under explicit file-format and conversion rules.

    Example:
        Exercise  workflow through a consuming regression::

            python -m pytest -q tests/scripts/test_ci_workflow_contracts.py


    :param name: Field, file, function or resource name addressed by the operation.
    :return: The normalized value, metadata record, path, stream result or collection
        described above.
    """
    return yaml.load((WORKFLOW_ROOT / name).read_text(), Loader=yaml.BaseLoader)


@pytest.mark.parametrize(
    "scope_result,upgrade,ecosystem_result,success",
    [
        ("success", "true", "success", True),
        ("success", "false", "skipped", True),
        ("success", "true", "failure", False),
        ("success", "true", "skipped", False),
        ("success", "true", "cancelled", False),
        ("failure", "", "skipped", False),
        ("success", "", "skipped", False),
    ],
)
def test_ecosystem_summary_enforces_scope_and_required_run(
    scope_result: str, upgrade: str, ecosystem_result: str, success: bool
) -> None:
    """Keep a stable required status when the reusable workflow is skipped."""
    job = _workflow("ecosystem.yml")["jobs"]["ecosystem-passed"]
    assert job["if"] == "always()"
    assert set(job["needs"]) == {"scope", "ecosystem"}
    result = subprocess.run(
        ["bash", "-e", "-o", "pipefail", "-c", job["steps"][0]["run"]],
        env={
            **os.environ,
            "SCOPE_RESULT": scope_result,
            "UPGRADE": upgrade,
            "ECOSYSTEM_RESULT": ecosystem_result,
        },
        capture_output=True,
        text=True,
        timeout=10,
    )
    assert (result.returncode == 0) == success, result.stderr


def test_full_suite_has_one_workflow_owner() -> None:
    """
    Perform the test full suite has one workflow owner operation under explicit file-format and conversion rules.

    Example:
        Exercise test full suite has one workflow owner through a consuming regression::

            python -m pytest -q tests/scripts/test_ci_workflow_contracts.py


    :return: None; the operation mutates state, writes output or performs cleanup in
        place.
    """
    owners = []
    for path in sorted(WORKFLOW_ROOT.glob("*.y*ml")):
        for job_id, job in _workflow(path.name)["jobs"].items():
            for step in job.get("steps", []):
                for line in step.get("run", "").replace("\\\n", " ").splitlines():
                    command = shlex.split(line)
                    if "pytest" in command and "tests" in command:
                        owners.append((path.name, job_id, command))
    assert [(path, job) for path, job, _ in owners] == [(PRIMARY, "full")]
    assert owners[0][2][:8] == [
        "python",
        "-m",
        "liuxin_testing",
        "run",
        "--",
        "python",
        "-m",
        "pytest",
    ]
    assert owners[0][2][8:10] == ["-q", "tests"]
    assert not (WORKFLOW_ROOT / "review.yml").exists()


def test_workflow_preserves_event_selection_and_dependency_extras() -> None:
    """
    Perform the test workflow preserves event selection and dependency extras operation under explicit file-format and conversion rules.

    Example:
        Exercise test workflow preserves event selection and dependency extras through a consuming regression::

            python -m pytest -q tests/scripts/test_ci_workflow_contracts.py


    :return: None; the operation mutates state, writes output or performs cleanup in
        place.
    """
    workflow = _workflow()
    assert set(workflow["on"]) == {
        "push",
        "pull_request",
        "workflow_dispatch",
        "workflow_call",
    }
    jobs = workflow["jobs"]
    assert set(jobs) == MERGE_JOBS | {"smoke", "tests-passed"}
    for name in (
        "packaging",
        "quality-modern",
        "file-formats-fast",
        "database-regressions",
        "core-concurrency",
    ):
        assert jobs[name]["if"] == ALL_EVENTS
    for name in ("full", "file-formats-heavy"):
        assert jobs[name]["if"] == MERGE_EVENTS
    assert jobs["smoke"]["if"] == "github.event_name == 'push'"
    for name in ("full", "smoke", "file-formats-fast", "file-formats-heavy"):
        commands = [step.get("run", "") for step in jobs[name]["steps"]]
        extras = (
            "test,conversion,encryption,pdf" if name == "full" else "test,conversion"
        )
        assert any(f'python -m pip install ".[{extras}]"' in cmd for cmd in commands)
    quality_commands = [step.get("run", "") for step in jobs["quality-modern"]["steps"]]
    assert any(
        'python -m pip install ".[test,typing]"' in cmd for cmd in quality_commands
    )


def test_summary_requires_all_merge_jobs_even_after_failure() -> None:
    """
    Perform the test summary requires all merge jobs even after failure operation under explicit file-format and conversion rules.

    Example:
        Exercise test summary requires all merge jobs even after failure through a consuming regression::

            python -m pytest -q tests/scripts/test_ci_workflow_contracts.py


    :return: None; the operation mutates state, writes output or performs cleanup in
        place.
    """
    jobs = _workflow()["jobs"]
    summary = jobs["tests-passed"]
    assert summary["name"] == "Tests Passed"
    assert summary["if"] == "${{ always() && (" + MERGE_EVENTS + ") }}"
    assert set(summary["needs"]) == MERGE_JOBS
    assert len(summary["needs"]) == len(MERGE_JOBS)
    assert "continue-on-error" not in summary
    assert len(summary["steps"]) == 1
    step = summary["steps"][0]
    assert step["env"] == {"CHECK_RESULTS": "${{ join(needs.*.result, ' ') }}"}
    assert step["shell"] == "bash"
    for job in jobs.values():
        assert "continue-on-error" not in job
        assert all("continue-on-error" not in item for item in job["steps"])


@pytest.mark.parametrize(
    "job", ["file-formats-heavy", "full", "database-regressions", "core-concurrency"]
)
def test_extended_lanes_verify_cleanup_even_after_failure(job) -> None:
    steps = _workflow()["jobs"][job]["steps"]
    verifier = next(
        step
        for step in steps
        if step.get("run") == "python scripts/check_test_cleanup.py"
    )
    assert verifier["if"] == "always()"
    assert not verifier.get("continue-on-error", False)


def test_full_suite_preserves_telemetry_and_releases_scratch() -> None:
    """Failing CI runs retain diagnostics while each completed test frees scratch."""
    steps = _workflow()["jobs"]["full"]["steps"]
    run = next(step for step in steps if step.get("name") == "Run full test suite")
    options = shlex.split(run["run"])
    assert options[:8] == [
        "python",
        "-m",
        "liuxin_testing",
        "run",
        "--",
        "python",
        "-m",
        "pytest",
    ]
    assert options[8:12] == ["-q", "tests", "-n", "0"]
    # Child pytest probes disable plugins. Flags for this run must not leak into
    # their environment, even though xdist and telemetry are available here.
    for owner in (_workflow(), _workflow()["jobs"]["full"], run):
        assert "PYTEST_ADDOPTS" not in owner.get("env", {})
    assert "tmp_path_retention_policy=none" in options
    assert "tmp_path_retention_count=0" in options
    assert "--telemetry-dir=${{ runner.temp }}/liuxin-test-telemetry" in run["run"]
    upload = next(
        step for step in steps if step.get("uses") == "actions/upload-artifact@v4"
    )
    assert upload["if"] == "always()"
    assert upload["with"]["path"] == "${{ runner.temp }}/liuxin-test-telemetry"


def test_web_ingest_requires_real_wget_coverage_with_bounded_scratch() -> None:
    """A green quality lane must exercise the optional crawler, not silently skip it."""
    steps = _workflow()["jobs"]["quality-modern"]["steps"]
    commands = [step.get("run", "") for step in steps]
    assert any(
        "apt-get install" in command and "wget" in command for command in commands
    )
    step = next(
        item
        for item in steps
        if item.get("name") == "Verify remote registration and managed acquisition"
    )
    assert step["env"]["LIUXIN_REQUIRE_WGET_TESTS"] == "1"
    command = shlex.split(step["run"])
    assert "tests/ingest/test_web_acquisition.py" in command
    assert "tmp_path_retention_policy=none" in command
    assert "--telemetry-dir=/tmp/liuxin-web-ingest-telemetry" in command


def _run_summary(results: list[str]) -> subprocess.CompletedProcess[str]:
    """
    Perform the run summary operation under explicit file-format and conversion rules.

    Example:
        Exercise  run summary through a consuming regression::

            python -m pytest -q tests/scripts/test_ci_workflow_contracts.py


    :param results: Value supplied for results under the utility contract.
    :return: The normalized value, metadata record, path, stream result or collection
        described above.
    """
    step = _workflow()["jobs"]["tests-passed"]["steps"][0]
    return subprocess.run(
        ["bash", "--noprofile", "--norc", "-e", "-o", "pipefail", "-c", step["run"]],
        env={**os.environ, "CHECK_RESULTS": " ".join(results)},
        capture_output=True,
        text=True,
        check=False,
    )


def test_summary_accepts_all_successful_dependencies() -> None:
    """
    Perform the test summary accepts all successful dependencies operation under explicit file-format and conversion rules.

    Example:
        Exercise test summary accepts all successful dependencies through a consuming regression::

            python -m pytest -q tests/scripts/test_ci_workflow_contracts.py


    :return: None; the operation mutates state, writes output or performs cleanup in
        place.
    """
    result = _run_summary(["success"] * len(MERGE_JOBS))
    assert result.returncode == 0, result.stdout + result.stderr


@pytest.mark.parametrize("position", range(len(MERGE_JOBS)))
@pytest.mark.parametrize("outcome", ["failure", "skipped", "cancelled", "unexpected"])
def test_summary_rejects_every_non_successful_dependency(
    position: int, outcome: str
) -> None:
    """
    Perform the test summary rejects every non successful dependency operation under explicit file-format and conversion rules.

    Example:
        Exercise test summary rejects every non successful dependency through a consuming regression::

            python -m pytest -q tests/scripts/test_ci_workflow_contracts.py


    :param position: Value supplied for position under the utility contract.
    :param outcome: Value supplied for outcome under the utility contract.
    :return: None; the operation mutates state, writes output or performs cleanup in
        place.
    """
    results = ["success"] * len(MERGE_JOBS)
    results[position] = outcome
    result = _run_summary(results)
    assert result.returncode != 0
    assert outcome in result.stdout


def test_summary_rejects_missing_results() -> None:
    """
    Perform the test summary rejects missing results operation under explicit file-format and conversion rules.

    Example:
        Exercise test summary rejects missing results through a consuming regression::

            python -m pytest -q tests/scripts/test_ci_workflow_contracts.py


    :return: None; the operation mutates state, writes output or performs cleanup in
        place.
    """
    assert _run_summary([]).returncode != 0


def test_quality_job_owns_syntax_lint_and_closeout_contracts() -> None:
    """
    Perform the test quality job owns syntax lint and closeout contracts operation under explicit file-format and conversion rules.

    Example:
        Exercise test quality job owns syntax lint and closeout contracts through a consuming regression::

            python -m pytest -q tests/scripts/test_ci_workflow_contracts.py


    :return: None; the operation mutates state, writes output or performs cleanup in
        place.
    """
    steps = _workflow()["jobs"]["quality-modern"]["steps"]
    assert any(step.get("run") == "bash scripts/run_type_checks.sh" for step in steps)
    syntax = [step for step in steps if "compileall" in step.get("run", "")]
    assert len(syntax) == 1
    assert syntax[0]["run"] == ".venv/bin/python -m compileall -q src tests scripts"
    assert "syntax" in syntax[0]["name"].lower()
    assert "lint" not in syntax[0]["name"].lower()
    contracts = next(
        step["run"]
        for step in steps
        if step.get("name") == "Enforce application-surface ownership"
    )
    for path in (
        "test_ci_workflow_contracts.py",
        "test_developer_documentation_links.py",
    ):
        assert f"tests/scripts/{path}" in contracts


def test_pdf_reader_tests_run_with_poppler() -> None:
    """
    Install poppler where the ported PDF reader's tests run, so they are not skipped.

    Example:
        >>> test_pdf_reader_tests_run_with_poppler()


    :return: None; the assertions are the check.
    """
    jobs = _workflow()["jobs"]
    for name in ("file-formats-fast", "full"):
        commands = [step.get("run", "") for step in jobs[name]["steps"]]
        assert any(
            "apt-get install" in command and "poppler-utils" in command
            for command in commands
        ), name


def test_quality_requires_live_readonly_mount_coverage() -> None:
    """Require privileged disposable-fixture coverage instead of accepting mount skips."""
    steps = _workflow()["jobs"]["quality-modern"]["steps"]
    mount_step = next(
        step
        for step in steps
        if step.get("name") == "Verify Linux read-only source mounts"
    )
    assert "continue-on-error" not in mount_step
    assert "LIUXIN_REQUIRE_MOUNT_TESTS=1" in mount_step["run"]
    assert "LIUXIN_REQUIRE_IMAGE_MOUNT_TESTS=1" in mount_step["run"]
    assert "tests/ingest/test_source_mount_live.py" in mount_step["run"]
    assert "tests/ingest/test_source_filesystem_mount_live.py" in mount_step["run"]
    assert "-n 0" in mount_step["run"]


def test_workflow_shell_bodies_are_valid_bash() -> None:
    """
    Perform the test workflow shell bodies are valid bash operation under explicit file-format and conversion rules.

    Example:
        Exercise test workflow shell bodies are valid bash through a consuming regression::

            python -m pytest -q tests/scripts/test_ci_workflow_contracts.py


    :return: None; the operation mutates state, writes output or performs cleanup in
        place.
    """
    for job_id, job in _workflow()["jobs"].items():
        for step in job["steps"]:
            if "run" in step:
                result = subprocess.run(
                    ["bash", "-n"],
                    input=step["run"],
                    capture_output=True,
                    text=True,
                    check=False,
                )
                assert result.returncode == 0, (job_id, step["name"], result.stderr)


def test_database_ratchet_requires_all_backends_and_preserves_evidence():
    job = _workflow()["jobs"]["database-regressions"]
    assert job["services"]["postgres"]["image"] == "postgres:16"
    install = next(
        step
        for step in job["steps"]
        if step.get("name") == "Install database regression dependencies"
    )
    assert '".[test,postgres,search]" apsw' in install["run"]
    run = next(
        step
        for step in job["steps"]
        if step.get("name") == "Enforce database regression ratchet"
    )
    assert run["env"]["LIUXIN_TEST_POSTGRES_URL"]
    assert (
        run["env"]["BASELINE_REF"]
        == "${{ github.event.pull_request.base.sha || github.event.before }}"
    )
    assert "--baseline-ref" in run["run"]
    assert (
        '--fallback-branch "origin/${{ github.event.repository.default_branch }}"'
        in run["run"]
    )
    assert "run_database_regression_ratchet.py" in run["run"]
    upload = next(
        step
        for step in job["steps"]
        if step.get("uses") == "actions/upload-artifact@v4"
    )
    assert upload["if"] == "always()"
    assert job["steps"][0]["with"]["fetch-depth"] == "0"


def test_core_concurrency_gate_covers_every_scope_and_driver_and_keeps_evidence():
    """The torture tests skip themselves elsewhere, so this job must run them."""
    job = _workflow()["jobs"]["core-concurrency"]
    install = next(
        step
        for step in job["steps"]
        if step.get("name") == "Install Core concurrency dependencies"
    )
    assert shlex.split(install["run"])[-1] == "apsw"
    run = next(
        step
        for step in job["steps"]
        if step.get("name") == "Run concurrent clients against one owning Core"
    )
    command = shlex.split(run["run"])
    assert "scripts/run_core_torture_tests.py" in command
    assert command[command.index("--backend") + 1] == "all"
    assert command[command.index("--topology") + 1] == "all"
    # Neither one scope nor one transport may satisfy the gate.
    assert "--transport" not in command
    assert "--scope ${{ matrix.scope }}" in run["run"]
    assert set(job["strategy"]["matrix"]["scope"]) == {
        "contention",
        "metadata",
        "lifecycle",
        "crash",
        "sync",
    }
    assert "postgres" in job["services"]
    assert run["env"]["LIUXIN_TEST_POSTGRES_URL"].startswith("postgresql://")
    assert int(command[command.index("--clients") + 1]) >= 8
    upload = job["steps"][-1]
    assert upload["if"] == "always()"
    assert upload["uses"] == "actions/upload-artifact@v4"


def test_release_defaults_to_testpypi_and_gates_production() -> None:
    """
    Keep TestPyPI the default target and production behind an explicit choice.

    Example:
        Exercise the release workflow contract::

            python -m pytest -q tests/scripts/test_ci_workflow_contracts.py


    :return: None; the operation mutates state, writes output or performs cleanup in
        place.
    """
    workflow = _workflow(RELEASE)
    assert set(workflow["on"]) == {"workflow_dispatch"}
    target = workflow["on"]["workflow_dispatch"]["inputs"]["target"]
    assert target["default"] == "testpypi"
    assert target["options"] == ["testpypi", "pypi"]
    jobs = workflow["jobs"]
    for name in ("pypi", "verify-pypi", "github-release"):
        assert jobs[name]["if"] == "inputs.target == 'pypi'"
    for name in ("identity", "validate", "build", "testpypi", "verify-testpypi"):
        assert "if" not in jobs[name]
    assert jobs["validate"]["uses"] == f"./.github/workflows/{PRIMARY}"
    assert jobs["validate"]["needs"] == "identity"
    assert jobs["pypi"]["needs"] == "verify-testpypi"


def test_release_publishes_only_from_publish_jobs_after_sdk_check() -> None:
    """
    Grant upload identity only to the two publish jobs, after every check.

    Example:
        Exercise the release workflow contract::

            python -m pytest -q tests/scripts/test_ci_workflow_contracts.py


    :return: None; the operation mutates state, writes output or performs cleanup in
        place.
    """
    workflow = _workflow(RELEASE)
    assert workflow["permissions"] == {"contents": "read"}
    jobs = workflow["jobs"]
    publishers = {
        name
        for name, job in jobs.items()
        if job.get("permissions", {}).get("id-token") == "write"
    }
    assert publishers == {"testpypi", "pypi"}
    assert jobs["testpypi"]["environment"]["name"] == "testpypi"
    assert jobs["pypi"]["environment"]["name"] == "pypi"
    identity = [step.get("run", "") for step in jobs["identity"]["steps"]]
    assert any("release_checks.py guard" in command for command in identity)
    assert any("release_checks.py dependencies" in command for command in identity)
    for name in ("build", "verify-testpypi", "verify-pypi"):
        commands = [step.get("run", "") for step in jobs[name]["steps"]]
        assert any("verify_wheel_install.py" in command for command in commands)
        assert any("release_checks.py dependencies" in command for command in commands)
    for job_id, job in jobs.items():
        for step in job.get("steps", []):
            if "run" in step:
                result = subprocess.run(
                    ["bash", "-n"],
                    input=step["run"],
                    capture_output=True,
                    text=True,
                    check=False,
                )
                assert result.returncode == 0, (job_id, result.stderr)


def test_artifact_and_lane_entrypoints_remain_supervised():
    covered = set()
    entrypoints = {
        "verify_plugin_sdk.py",
        "verify_wheel_install.py",
        "run_test_stream.py",
        "run_file_formats_lane.py",
        "run_database_regression_ratchet.py",
    }
    for job in _workflow()["jobs"].values():
        for step in job.get("steps", []):
            for line in step.get("run", "").splitlines():
                for name in entrypoints:
                    if f"python scripts/{name}" in line:
                        assert (
                            f"python -m liuxin_testing run -- python scripts/{name}"
                            in line
                        )
                        covered.add(name)
    assert covered == entrypoints


@pytest.mark.parametrize("job_name", ["windows", "end-to-end"])
def test_end_to_end_workflow_requires_cleanup_even_after_failure(job_name) -> None:
    """Keep cleanup mandatory for end-to-end and report-only Windows tests."""
    job = _workflow("end-to-end.yml")["jobs"][job_name]
    verifier = next(
        step
        for step in job["steps"]
        if step.get("run") == "python scripts/check_test_cleanup.py"
    )
    assert verifier["if"] == "always()"
    assert verifier.get("continue-on-error", "false") == "false"
    assert job.get("continue-on-error", "false") == "false"


def test_end_to_end_ci_owns_libraries_and_only_exports_reports() -> None:
    job = _workflow("end-to-end.yml")["jobs"]["end-to-end"]
    commands = {step.get("name"): step["run"] for step in job["steps"] if "run" in step}
    for name in ("Run every kind of job", "Add books to a larger library (Linux)"):
        command = commands[name]
        assert "python -m liuxin_testing run --" in command
        assert "--reports" in command and "--work" not in command
        assert subprocess.run(["bash", "-n"], input=command, text=True).returncode == 0
    assert (
        "$LIUXIN_TEST_SCRATCH/large.sqlite"
        in commands["Add books to a larger library (Linux)"]
    )


def test_windows_database_partitions_cover_every_file_once() -> None:
    """Splitting the slow lane must neither drop tests nor run a file twice."""
    job = _workflow("end-to-end.yml")["jobs"]["windows"]
    groups = []
    for lane in job["strategy"]["matrix"]["include"]:
        args = shlex.split(lane["paths"])
        roots = [REPO_ROOT / arg for arg in args if not arg.startswith("--")]
        ignored = [
            REPO_ROOT / arg.removeprefix("--ignore=")
            for arg in args
            if arg.startswith("--ignore=")
        ]
        files = {
            path
            for root in roots
            for path in root.rglob("*.py")
            if path.is_relative_to(REPO_ROOT / "tests/databases")
            and not any(path.is_relative_to(excluded) for excluded in ignored)
        }
        if files:
            groups.append(files)
    expected = set((REPO_ROOT / "tests/databases").rglob("*.py"))
    assert len(groups) >= 4  # caches plus the three former database subgroups
    assert set.union(*groups) == expected
    assert sum(map(len, groups)) == len(expected)


def test_windows_deadline_leaves_recovery_time_and_reports_interruption() -> None:
    job = _workflow("end-to-end.yml")["jobs"]["windows"]
    command = next(
        step["run"] for step in job["steps"] if step.get("name") == "Run the tests"
    )
    line = next(
        line for line in command.splitlines() if "python -m liuxin_testing run" in line
    )
    args = shlex.split(line)
    deadline = int(args[args.index("--timeout") + 1])
    assert 0 < deadline <= (int(job["timeout-minutes"]) - 30) * 60
    assert "|| true" not in command
    assert "PIPESTATUS" in command
    # Execute the workflow's status handling with a stand-in command: ordinary
    # test failures are report-only, but aborts and deadline failures must fail.
    for code in (0, 1, 2, 74, 124, 130):
        stub = f"(exit {code}) | cat"
        shell = command.replace(line, stub)
        shell = "\n".join(line for line in shell.splitlines() if "::notice" not in line)
        result = subprocess.run(
            ["bash", "-e", "-o", "pipefail", "-c", shell], timeout=10
        )
        assert result.returncode == (0 if code in (0, 1) else code)
    # A full report volume must not turn a failed tee into a successful lane.
    shell = command.replace(line, "(exit 0) | (exit 7)")
    shell = "\n".join(line for line in shell.splitlines() if "::notice" not in line)
    result = subprocess.run(["bash", "-e", "-o", "pipefail", "-c", shell], timeout=10)
    assert result.returncode == 7


@pytest.mark.parametrize("job_name", ["windows", "end-to-end"])
def test_interrupted_lane_recovery_precedes_strict_verification(job_name) -> None:
    steps = _workflow("end-to-end.yml")["jobs"][job_name]["steps"]
    recovery = next(
        step for step in steps if step.get("run") == "python -m liuxin_testing recover"
    )
    verifier = next(
        step
        for step in steps
        if step.get("run") == "python scripts/check_test_cleanup.py"
    )
    assert recovery["if"] == "always()"
    assert recovery.get("continue-on-error", "false") == "false"
    assert int(recovery["timeout-minutes"]) <= 10
    assert steps.index(recovery) < steps.index(verifier)

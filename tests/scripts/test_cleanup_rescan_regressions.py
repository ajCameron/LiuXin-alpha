"""Exercise missed configurations and real runner/provisioning lifetime boundaries."""

import ast
import contextlib
import json
import os
import shutil
import subprocess
import sys
import time
from pathlib import Path
from types import SimpleNamespace

import pytest
from liuxin_testing import Run, inventory, recover, run_process
from liuxin_testing.ownership import alive

ROOT = Path(__file__).resolve().parents[2]


@pytest.fixture
def registry(tmp_path, monkeypatch):
    path = tmp_path / "registry"
    monkeypatch.setenv("LIUXIN_TEST_ROOT", str(path))
    monkeypatch.delenv("LIUXIN_TEST_RUN_ID", raising=False)
    return path


@pytest.mark.parametrize(
    "relative", ["external_plugins/gutenberg", "../LiuXin-alpha-providers/gutenberg"]
)
@pytest.mark.parametrize("fails", [False, True])
@pytest.mark.parametrize("explicit_config", [False, True])
def test_nested_gutenberg_config_cleans_payloads(
    registry, tmp_path, relative, fails, explicit_config
):
    package = (ROOT / relative).resolve()
    if not package.exists():
        pytest.skip("Sibling provider checkout is not available")
    marker = tmp_path / "paths.json"
    source = tmp_path / "test_payload.py"
    source.write_text(
        "import json,os,tempfile\nfrom pathlib import Path\n"
        "def test_payload(tmp_path):\n"
        ' p=Path(tempfile.mkdtemp());(p/"blob").write_bytes(b"x")\n'
        f" Path({str(marker)!r}).write_text(json.dumps([str(p),str(tmp_path)]))\n"
        f" assert {not fails!r}\n"
    )
    # Test ordinary package-root discovery without writing into either package.
    if explicit_config:
        args = ["-c", str(package / "pyproject.toml"), str(source)]
        cwd = tmp_path
    else:
        cwd = tmp_path / "package"
        (cwd / "tests").mkdir(parents=True)
        shutil.copy2(package / "pyproject.toml", cwd / "pyproject.toml")
        shutil.copy2(source, cwd / "tests/test_payload.py")
        args = []
    result = run_process(
        [sys.executable, "-m", "pytest", "-q", *args],
        cwd=cwd,
        capture_output=True,
        text=True,
    )
    assert result.returncode == int(fails), result.stdout + result.stderr
    assert all(not Path(path).exists() for path in json.loads(marker.read_text()))
    assert all(row["scratch_bytes"] == 0 for row in inventory())


def _provisioner():
    # Execute the actual allocation context with a tiny database manager so no
    # cache regeneration or large fixture is needed to test its ownership.
    node = next(
        n
        for n in ast.parse((ROOT / "scripts/_benchmark_common.py").read_text()).body
        if isinstance(n, ast.FunctionDef) and n.name == "resolved_benchmark_database"
    )

    class Manager:
        def __init__(self, **kwargs):
            pass

        def provision_named_test_database(self, *, name, dst_dir):
            target = dst_dir / "tiny.sqlite"
            target.write_bytes(b"x")
            return SimpleNamespace(root=dst_dir, db_path=target)

    namespace = dict(
        contextmanager=contextlib.contextmanager,
        Path=Path,
        Run=Run,
        TestResourcesManager=Manager,
        BenchmarkDatabaseHandle=SimpleNamespace,
    )
    exec("from __future__ import annotations\n" + ast.unparse(node), namespace)
    return namespace["resolved_benchmark_database"]


@pytest.mark.parametrize("retain", [False, True])
def test_benchmark_provisioning_uses_owned_scratch(registry, tmp_path, retain):
    cache = tmp_path / "cache"
    cache.mkdir()
    (cache / "keep").write_text("reusable input")
    with _provisioner()(
        db_name="tiny",
        db_path=None,
        cache_dir=cache,
        regenerate=False,
        keep_provisioned=retain,
    ) as database:
        payload = database.provision_root
        assert payload.is_relative_to(Path(os.environ["LIUXIN_TEST_SCRATCH"]))
    assert payload.exists() is retain
    assert (cache / "keep").read_text() == "reusable input"
    assert inventory()[0]["state"] == ("retained" if retain else "complete")


def test_abrupt_benchmark_provisioning_is_recoverable(registry, tmp_path):
    marker = tmp_path / "provisioned.json"
    cache = tmp_path / "cache"
    code = """import json,os,sys
from pathlib import Path
sys.path.insert(0,sys.argv[1])
from tests.scripts.test_cleanup_rescan_regressions import _provisioner
with _provisioner()(db_name='tiny',db_path=None,cache_dir=Path(sys.argv[2]),regenerate=False,keep_provisioned=False) as handle:
 Path(sys.argv[3]).write_text(json.dumps(str(handle.provision_root)))
 os._exit(9)
"""
    result = run_process(
        [sys.executable, "-c", code, str(ROOT), str(cache), str(marker)],
        capture_output=True,
        text=True,
        timeout=15,
    )
    assert result.returncode == 9, result.stderr
    recover()
    assert not Path(json.loads(marker.read_text())).exists()
    assert not (cache.parent / "provisioned").exists()
    assert all(r["scratch_bytes"] == 0 for r in inventory())


@pytest.mark.skipif(
    os.name == "nt", reason="POSIX launcher SIGTERM; Windows Job tested by helper"
)
@pytest.mark.parametrize("runner", ["run_test_stream.py", "run_file_formats_lane.py"])
def test_runner_death_stops_pytest_writer(registry, tmp_path, runner):
    copied = tmp_path / "repo"
    (copied / "scripts").mkdir(parents=True)
    (copied / "tests/file_formats").mkdir(parents=True)
    script = copied / "scripts" / runner
    shutil.copy2(ROOT / "scripts" / runner, script)
    marker = tmp_path / "writer.json"
    source = copied / "tests/file_formats/test_small.py"
    source.write_text(
        "import json,time\nfrom pathlib import Path\n"
        "from liuxin_testing.ownership import identity\n"
        "def test_wait():\n"
        f" Path({str(marker)!r}).write_text(json.dumps(identity()))\n"
        " time.sleep(30)\n"
    )
    if runner == "run_test_stream.py":
        launcher = """import runpy,sys
module=runpy.run_path(sys.argv[1]);main=module['main']
main.__globals__['resolve_stream_files']=lambda *a: ['tests/file_formats/test_small.py']
main.__globals__['build_pytest_command']=lambda *a: [sys.executable,'-m','pytest','-q','-c',sys.argv[2],'-p','liuxin_testing.pytest_plugin','tests/file_formats/test_small.py']
raise SystemExit(main(['--stream','confidence']))
"""
        command = [sys.executable, "-c", launcher, str(script), os.devnull]
    else:
        command = [
            sys.executable,
            str(script),
            "--lane",
            "fast",
            "--pytest-args",
            "-c",
            os.devnull,
            "-p",
            "liuxin_testing.pytest_plugin",
        ]
    with (tmp_path / "runner.log").open("w") as output:
        parent = subprocess.Popen(command, stdout=output, stderr=subprocess.STDOUT)
        try:
            deadline = time.monotonic() + 12
            while not marker.exists() and time.monotonic() < deadline:
                time.sleep(0.02)
            assert marker.exists(), (tmp_path / "runner.log").read_text()
            parent.terminate()
            parent.wait(timeout=15)
            owner = json.loads(marker.read_text())
            deadline = time.monotonic() + 10
            while alive(owner) and time.monotonic() < deadline:
                time.sleep(0.05)
            assert not alive(owner)
            while time.monotonic() < deadline:
                recover()
                if all(r["state"] == "complete" for r in inventory()):
                    break
                time.sleep(0.05)
            assert all(r["scratch_bytes"] == 0 for r in inventory())
        finally:
            if parent.poll() is None:
                parent.kill()
                parent.wait(timeout=5)
            if marker.exists() and alive(json.loads(marker.read_text())):
                import psutil

                psutil.Process(json.loads(marker.read_text())["pid"]).kill()


@pytest.mark.skipif(
    sys.platform == "win32",
    reason="Maintenance benchmark uses POSIX resource accounting",
)
@pytest.mark.parametrize("fails", [False, True])
def test_maintenance_main_owns_scratch_and_preserves_report(
    registry, tmp_path, monkeypatch, fails
):
    from scripts import benchmark_maintenance

    report = tmp_path / "report.json"
    payloads = []

    def small_run(args, scratch, emit):
        payload = scratch / "synthetic.sqlite"
        payload.write_bytes(b"x")
        payloads.append(payload)
        args.output.write_text(json.dumps({"complete": not fails}))
        if fails:
            raise RuntimeError("synthetic workload failure")

    monkeypatch.setattr(benchmark_maintenance, "run", small_run)
    monkeypatch.setattr(
        sys, "argv", ["benchmark_maintenance.py", "--output", str(report)]
    )
    if fails:
        with pytest.raises(RuntimeError, match="synthetic workload"):
            benchmark_maintenance.main()
    else:
        assert benchmark_maintenance.main() == 0
    assert payloads and all(not path.exists() for path in payloads)
    assert json.loads(report.read_text()) == {"complete": not fails}
    assert all(r["scratch_bytes"] == 0 for r in inventory())

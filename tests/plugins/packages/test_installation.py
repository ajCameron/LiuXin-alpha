"""Real wheel resolution, staging and recovery without network or plugin imports."""

from tests.support.runtime_imports import application_import_root

import json
import os
import subprocess
import sys
from pathlib import Path

import pytest

from LiuXin_alpha.plugins.management.models import PluginManagementError
from LiuXin_alpha.plugins.packages import tooling, wheels
from LiuXin_alpha.plugins.packages.service import PackageService


def prepare(service, wheel, command="plan", **kwargs):
    return service.change(
        "plan", {"wheel": str(wheel), "offline": True, **kwargs}, command
    )


def apply(service, plan, command="apply"):
    return service.change(
        "apply",
        {"plan_id": plan["plan_id"], "expected_revision": plan["revision"]},
        command,
    )


def select(service, staged, command="select", operation="activate"):
    return service.change(
        operation,
        {
            "generation_id": staged["generation_id"],
            "expected_revision": service.status()["revision"],
        },
        command,
    )


def process(components, script, *arguments):
    executable = os.environ.get("LIUXIN_PACKAGE_INSTALLED_PYTHON", sys.executable)
    env = dict(os.environ, PYTHONDONTWRITEBYTECODE="1")
    if "LIUXIN_PACKAGE_INSTALLED_PYTHON" in os.environ:
        env.pop("PYTHONPATH", None)
    else:
        env["PYTHONPATH"] = str(
            application_import_root(Path(__file__).resolve().parents[3])
        )
    return subprocess.run(
        [executable, "-B", "-c", script, str(components), *arguments],
        cwd="/tmp",
        env=env,
        capture_output=True,
        text=True,
        timeout=90,
    )


def test_read_only_status(tmp_path):
    service = PackageService(tmp_path / "absent")
    assert service.status()["revision"] == 0
    assert not service.components.exists()


def test_install_upgrade_rollback_remove(wheel, tmp_path):
    marker = tmp_path / "imported"
    service = PackageService(tmp_path / "components")
    first = prepare(service, wheel(marker=marker))
    assert not marker.exists()
    assert first["artifacts"][0]["name"] == "managed-demo"
    staged = apply(service, first)
    assert not marker.exists()
    assert service.status()["selected"] is None
    selected = select(service, staged)
    assert selected["revision"] == 2
    assert not marker.exists()
    check = """
import sys
from LiuXin_alpha.plugins.management.service import PluginManager
from LiuXin_alpha.plugins.provider_host import load_provider_plugin
manager = PluginManager(sys.argv[1])
assert 'managed_demo' not in sys.modules
assert manager.describe('provider:managed-demo').version == sys.argv[2]
assert 'managed_demo' not in sys.modules
plugin = load_provider_plugin('managed-demo', snapshot=manager.registry.snapshot())
assert plugin.name == 'managed-demo'
import managed_demo
assert managed_demo.VERSION == sys.argv[2]
"""
    result = process(service.components, check, "1.0")
    assert result.returncode == 0, result.stderr
    assert marker.read_text() == "1.0"
    # An independent process sees the selected generation only after activation.
    second = prepare(service, wheel("2.0", marker=marker), "upgrade-plan")
    upgraded = apply(service, second, "upgrade-apply")
    result = process(service.components, check, "1.0")
    assert result.returncode == 0, result.stderr
    select(service, upgraded, "upgrade-select")
    result = process(service.components, check, "2.0")
    assert result.returncode == 0, result.stderr
    select(service, staged, "rollback", operation="rollback")
    result = process(service.components, check, "1.0")
    assert result.returncode == 0, result.stderr
    assert service.store.generation_path(
        service.store.generation(upgraded["generation_id"])
    ).exists()
    removed = service.change(
        "plan", {"remove": "managed-demo", "offline": True}, "remove-plan"
    )
    empty = apply(service, removed, "remove-apply")
    select(service, empty, "remove-select")
    result = process(
        service.components,
        "from LiuXin_alpha.plugins.management.service import PluginManager; import sys; m=PluginManager(sys.argv[1]); assert not any(r.name == 'managed-demo' for r in m.list())",
    )
    assert result.returncode == 0, result.stderr


def test_dependencies_and_exact_package_route(wheel, tmp_path):
    wheel(name="managed-dependency")
    wheel(requires=("managed-dependency==1.0",))
    service = PackageService(tmp_path / "components")
    plan = service.change(
        "plan",
        {"package": "managed-demo==1.0", "offline": True, "wheelhouse": str(tmp_path)},
        "plan",
    )
    assert {item["name"] for item in plan["artifacts"]} == {
        "managed-demo",
        "managed-dependency",
    }
    assert all(len(item["sha256"]) == 64 for item in plan["artifacts"])
    staged = apply(service, plan)
    select(service, staged)
    upgrade = prepare(
        service, wheel("2.0", requires=("managed-dependency==1.0",)), "upgrade"
    )
    assert len(upgrade["artifacts"]) == 2  # retained dependency works offline


def test_replay_conflict_staleness_and_hash_check(wheel, tmp_path):
    service = PackageService(tmp_path / "components")
    path = wheel()
    plan = prepare(service, path)
    assert prepare(service, path)["replayed"]
    with pytest.raises(PluginManagementError, match="different input"):
        prepare(service, path, offline=False)
    cached = service.store.root / "wheels" / plan["artifacts"][0]["sha256"] / path.name
    original = cached.read_bytes()
    cached.write_bytes(b"tampered")
    with pytest.raises(PluginManagementError) as error:
        apply(service, plan)
    assert error.value.code == "plugin_hash_mismatch"
    assert service.status()["revision"] == 0
    cached.write_bytes(original)
    staged = apply(service, plan)
    assert apply(service, plan)["replayed"]
    assert (
        service.store.policy.outcome("apply")["generation_id"]
        == staged["generation_id"]
    )
    with pytest.raises(PluginManagementError) as error:
        apply(service, plan, "stale")
    assert error.value.code == "plugin_revision_conflict"


@pytest.mark.parametrize(
    "files",
    [
        {"../escape.py": b"bad"},
        {"autoload.pth": b"import os"},
        {"sitecustomize.py": b"bad"},
        {"managed_demo-1.0.data/scripts/run": b"bad"},
    ],
)
def test_unsafe_wheel_rejected(wheel, files):
    with pytest.raises(PluginManagementError) as error:
        wheels.inspect(wheel(files=files))
    assert error.value.code == "plugin_invalid_wheel"


def test_base_conflicts_and_dependency_conflicts(wheel, tmp_path):
    service = PackageService(tmp_path / "components")
    with pytest.raises(PluginManagementError) as error:
        prepare(service, wheel(files={"json/__init__.py": b""}))
    assert error.value.code == "plugin_base_conflict"
    with pytest.raises(PluginManagementError):
        prepare(service, wheel("2.0", requires=("packaging<1",)))
    assert service.status()["selected"] is None


def test_changed_environment_and_damaged_generation(wheel, tmp_path, monkeypatch):
    service = PackageService(tmp_path / "components")
    plan = prepare(service, wheel())
    environment = tooling.environment()
    with monkeypatch.context() as patch:
        patch.setattr(tooling, "environment", lambda: {**environment, "python": []})
        with pytest.raises(PluginManagementError) as error:
            apply(service, plan)
        assert error.value.code == "plugin_environment_changed"
    staged = apply(service, plan)
    path = service.store.generation_path(
        service.store.generation(staged["generation_id"])
    )
    (path / "site-packages/managed_demo/__init__.py").write_text("changed")
    with pytest.raises(PluginManagementError) as error:
        select(service, staged)
    assert error.value.code == "plugin_generation_damaged"


@pytest.mark.parametrize("boundary", ["published", "committed"])
def test_process_death_recovery(wheel, tmp_path, boundary):
    service = PackageService(tmp_path / "components")
    plan = prepare(service, wheel())
    script = """
import json, os, sys
from contextlib import contextmanager
from LiuXin_alpha.plugins.packages import service as module
service = module.PackageService(sys.argv[1])
if sys.argv[3] == 'published':
    original = module.sync_directory
    def crash(path):
        original(path)
        if path.name == 'generations': os._exit(71)
    module.sync_directory = crash
else:
    original = service.store.transaction
    @contextmanager
    def crash():
        with original() as db: yield db
        os._exit(71)
    service.store.transaction = crash
service.change('apply', {'plan_id':sys.argv[2], 'expected_revision':0}, 'crash-apply')
"""
    result = process(service.components, script, plan["plan_id"], boundary)
    assert result.returncode == 71, result.stderr
    assert service.status()["selected"] is None
    recovered = apply(service, plan, "crash-apply")
    assert recovered["replayed"] is (boundary == "committed")
    select(service, recovered)


def test_live_process_keeps_generation_and_concurrent_replay(wheel, tmp_path):
    from concurrent.futures import ThreadPoolExecutor

    service = PackageService(tmp_path / "components")
    first = apply(service, prepare(service, wheel()))
    select(service, first)
    plan = prepare(service, wheel("2.0"), "plan-upgrade")
    script = """
import json, sys
from LiuXin_alpha.plugins.packages.service import PackageService
service = PackageService(sys.argv[1])
print(json.dumps(service.change('apply', {'plan_id':sys.argv[2], 'expected_revision':2}, 'concurrent')))
"""
    with ThreadPoolExecutor(max_workers=2) as pool:
        results = list(
            pool.map(
                lambda _: process(service.components, script, plan["plan_id"]), range(2)
            )
        )
    assert all(result.returncode == 0 for result in results), [
        result.stderr for result in results
    ]
    receipts = [json.loads(result.stdout) for result in results]
    assert sorted(receipt["replayed"] for receipt in receipts) == [False, True]
    second = receipts[0]
    script = """
import sys
from LiuXin_alpha.plugins.management.service import PluginManager
first = PluginManager(sys.argv[1])
first.packages.change('activate', {'generation_id':sys.argv[2], 'expected_revision':3}, 'live-select')
second = PluginManager(sys.argv[1])
assert first.packages.status()['restart_required']
assert second.describe('provider:managed-demo').version == '1.0'
assert 'managed_demo' not in sys.modules
from LiuXin_alpha.plugins.provider_host import load_provider_plugin
load_provider_plugin('managed-demo', snapshot=second.registry.snapshot())
import managed_demo
assert managed_demo.VERSION == '1.0'
"""
    result = process(service.components, script, second["generation_id"])
    assert result.returncode == 0, result.stderr
    result = process(
        service.components,
        "import sys; from LiuXin_alpha.plugins.management.service import PluginManager; m=PluginManager(sys.argv[1]); assert m.describe('provider:managed-demo').version == '2.0'",
    )
    assert result.returncode == 0, result.stderr


def test_source_build_is_never_executed(tmp_path):
    import io
    import tarfile

    marker = tmp_path / "executed"
    path = tmp_path / "source-1.0.tar.gz"
    files = {
        "source-1.0/setup.py": f"from pathlib import Path\nPath({str(marker)!r}).write_text('executed')\nfrom setuptools import setup\nsetup(name='source', version='1.0')\n".encode(),
        "source-1.0/pyproject.toml": b'[build-system]\nrequires = ["setuptools"]\nbuild-backend = "setuptools.build_meta"\n',
    }
    with tarfile.open(path, "w:gz") as archive:
        for filename, content in files.items():
            info = tarfile.TarInfo(filename)
            info.size = len(content)
            archive.addfile(info, io.BytesIO(content))
    with pytest.raises(PluginManagementError):
        tooling.pip(
            "install",
            "--dry-run",
            "--no-index",
            "--no-build-isolation",
            "--only-binary=:all:",
            path.as_uri(),
        )
    assert not marker.exists()


def test_dependency_extras_and_markers(wheel, tmp_path):
    service = PackageService(tmp_path / "components")
    wheel(name="managed-dependency")
    wheel(
        requires=(
            'managed-dependency==1.0; extra == "records"',
            'never-installed; python_version < "3"',
        )
    )
    plan = service.change(
        "plan",
        {
            "package": "managed-demo[records]==1.0",
            "offline": True,
            "wheelhouse": str(tmp_path),
        },
        "extras",
    )
    assert {item["name"] for item in plan["artifacts"]} == {
        "managed-demo",
        "managed-dependency",
    }


def test_failed_upgrade_preserves_selection_and_can_retry(wheel, tmp_path, monkeypatch):
    service = PackageService(tmp_path / "components")
    original = apply(service, prepare(service, wheel()))
    select(service, original)
    generation = service.store.generation(original["generation_id"])
    plan = prepare(service, wheel("2.0"), "upgrade-plan")
    original_pip = tooling.pip

    def fail_install(*arguments):
        if "--target" in arguments:
            target = Path(arguments[arguments.index("--target") + 1])
            (target / "partial.py").write_text("partial")
            raise PluginManagementError(
                "Interrupted installation.", "plugin_install_failed"
            )
        return original_pip(*arguments)

    with monkeypatch.context() as patch:
        patch.setattr(tooling, "pip", fail_install)
        with pytest.raises(PluginManagementError, match="Interrupted"):
            apply(service, plan, "upgrade-apply")
    assert service.status()["selected"] == original["generation_id"]
    assert service.status()["revision"] == 2
    assert service.store.policy.outcome("upgrade-apply") is None
    wheels.verify_tree(service.store.generation_path(generation), generation["files"])
    assert apply(service, plan, "upgrade-apply")["state"] == "succeeded"


def test_removing_root_retains_it_when_required_by_another_plugin(wheel, tmp_path):
    service = PackageService(tmp_path / "components")
    dependency = apply(service, prepare(service, wheel(name="managed-dependency")))
    select(service, dependency)
    plan = prepare(service, wheel(requires=("managed-dependency==1.0",)), "add-plugin")
    staged = apply(service, plan, "install-plugin")
    select(service, staged, "select-plugin")
    removal = service.change(
        "plan", {"remove": "managed-dependency", "offline": True}, "remove-root"
    )
    assert set(removal["roots"]) == {"managed-demo"}
    assert {item["name"] for item in removal["artifacts"]} == {
        "managed-demo",
        "managed-dependency",
    }

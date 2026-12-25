"""The reference plugin runs as an installed wheel through upgrade and rollback."""

import json
from pathlib import Path

from LiuXin_alpha.plugins.packages.service import PackageService
from tests.plugins.packages.test_installation import apply, prepare, process, select


def test_context_example_upgrade_retains_settings(wheel, tmp_path):
    example = Path(__file__).resolve().parents[3] / "examples/plugins/cli-context/src"
    files = {
        path.relative_to(example)
        .as_posix()
        .replace(
            "liuxin_context_example", "liuxin_context_lifecycle_test"
        ): path.read_bytes()
        .replace(b"liuxin_context_example", b"liuxin_context_lifecycle_test")
        .replace(b"example.context.commands", b"lifecycle.context.commands")
        .replace(b'"name": "demo"', b'"name": "lifecycle-demo"')
        .replace(b"plugins.context-example", b"plugins.context-lifecycle-test")
        for path in example.rglob("*")
        if path.is_file() and "__pycache__" not in path.parts
    }

    def build(version):
        return wheel(
            version,
            name="liuxin-cli-context-lifecycle-test",
            # The source fixture isolates lifecycle behavior. The built example
            # separately verifies its SDK dependency in a clean environment.
            files={
                **files,
                f"liuxin_cli_context_lifecycle_test-{version}.dist-info/entry_points.txt": b"[liuxin.extensions]\ncommands = liuxin_context_lifecycle_test:extensions.json\n",
            },
        )

    service = PackageService(tmp_path / "components")
    staged = apply(service, prepare(service, build("1.0.0")))
    select(service, staged)
    script = """
import contextlib, io, json, os, sys
from pathlib import Path
os.environ['LIUXIN_CONFIG_DIR'] = sys.argv[1]
os.environ['LIUXIN_PREFS_DIR'] = str(Path(sys.argv[1]).parent / 'preferences')
os.environ.pop('LIUXIN_PROFILE', None)
os.environ.pop('LIUXIN_SYSTEM_ROOT', None)
os.environ['XDG_CONFIG_HOME'] = str(Path(sys.argv[1]).parent / 'xdg')
from LiuXin_alpha.surfaces.cli.app import main
with contextlib.redirect_stdout(io.StringIO()) as output:
    assert main(['manual', 'show', 'plugins.context-lifecycle-test', '--json']) == 0
assert json.loads(output.getvalue())['topic']['version'] == sys.argv[2]
with contextlib.redirect_stdout(io.StringIO()):
    try:
        main(['lifecycle-demo', 'inspect', '--help'])
    except SystemExit as exit:
        assert exit.code == 0
    assert main(['completion', 'bash']) == 0
assert 'liuxin_context_lifecycle_test' not in sys.modules
with contextlib.redirect_stdout(io.StringIO()) as output:
    assert main(['lifecycle-demo', 'inspect', *json.loads(sys.argv[3])]) == 0
result = json.loads(output.getvalue())
assert result['version'] == sys.argv[2]
assert result['count'] == int(sys.argv[4])
assert not Path(result['data_dir']).exists()
assert not Path(result['cache_dir']).exists()
print(result['data_dir'])
"""

    def verify(version, count, arguments=()):
        result = process(
            service.components, script, version, json.dumps(arguments), str(count)
        )
        assert result.returncode == 0, result.stdout + result.stderr
        return result.stdout

    first_path = verify("1.0.0", 5, ["--set-count", "5"])
    assert verify("1.0.0", 5) == first_path
    upgraded = apply(
        service, prepare(service, build("2.0.0"), "upgrade"), "apply-upgrade"
    )
    select(service, upgraded, "activate-upgrade")
    assert verify("2.0.0", 5) == first_path
    select(service, staged, "rollback", operation="rollback")
    assert verify("1.0.0", 5) == first_path

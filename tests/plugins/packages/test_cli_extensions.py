"""Two installed wheels compose a CLI tree across upgrade and rollback."""

import json

from LiuXin_alpha.plugins.packages.service import PackageService
from tests.plugins.packages.test_installation import apply, prepare, process, select


def test_cross_package_cli_survives_upgrade_and_rollback(wheel, tmp_path):
    contract = "liuxin.cli.command.v1"
    group = {
        "id": "reading",
        "point": "liuxin.cli.commands",
        "contract": contract,
        "data": {"kind": "group", "name": "reading", "help": "Reading tools"},
        "provides": [{"id": "reading.commands", "contract": contract}],
    }
    chapter = {
        "id": "reading-manual",
        "point": "liuxin.manual.topics",
        "contract": "liuxin.manual.topic.v1",
        "data": {"kind": "section", "topic": "reading", "title": "Reading tools"},
        "provides": [{"id": "reading.manual", "contract": "liuxin.manual.topic.v1"}],
    }
    wheel(
        name="reading-group",
        files={
            "reading_group/__init__.py": b"raise AssertionError('Group implementation was imported')\n",
            "reading_group/extensions.json": json.dumps(
                {"version": 1, "contributions": [group, chapter]}
            ).encode(),
            "reading_group-1.0.dist-info/entry_points.txt": b"[liuxin.extensions]\ncommands = reading_group:extensions.json\n",
        },
    )
    marker = tmp_path / "imported"

    def child(version):
        command = {
            "id": "recommend",
            "point": "reading.commands",
            "contract": contract,
            "data": {
                "kind": "command",
                "name": "recommend",
                "context": "liuxin.cli.context.v1",
                "arguments": [{"names": ["topic"]}],
            },
            "implementation": "reading_recommendations:run_context",
        }
        direct = {
            **command,
            "id": "suggest",
            "point": "liuxin.cli.commands",
            "data": {
                key: "suggest" if key == "name" else value
                for key, value in command["data"].items()
                if key != "context"
            },
            "implementation": "reading_recommendations:run",
        }
        documentation = {
            "id": "recommend-manual",
            "point": "reading.manual",
            "contract": "liuxin.manual.topic.v1",
            "data": {
                "kind": "page",
                "topic": "reading.recommend",
                "title": "Recommendations",
                "file": "reading_recommendations:guide.md",
            },
        }
        return wheel(
            version,
            name="reading-recommendations",
            requires=("reading-group==1.0",),
            files={
                "reading_recommendations/__init__.py": (
                    f"from pathlib import Path\nPath({str(marker)!r}).write_text({version!r})\n"
                    f"def run(args):\n    print({version!r} + ':' + args.topic)\n    return 0\n"
                    "def run_context(args, context):\n"
                    "    assert context.distribution == 'reading-recommendations'\n"
                    "    assert context.preferences.snapshot().values == {}\n"
                    "    return run(args)\n"
                ).encode(),
                "reading_recommendations/extensions.json": json.dumps(
                    {"version": 1, "contributions": [command, direct, documentation]}
                ).encode(),
                "reading_recommendations/guide.md": f"# Recommendations\n\nGuide version {version}.\n".encode(),
                f"reading_recommendations-{version}.dist-info/entry_points.txt": b"[liuxin.extensions]\ncommands = reading_recommendations:extensions.json\n",
            },
        )

    service = PackageService(tmp_path / "components")
    staged = apply(service, prepare(service, child("1.0"), wheelhouse=str(tmp_path)))
    assert not marker.exists()
    select(service, staged)
    check = """
import contextlib, io, json, os, sys
from pathlib import Path
os.environ['LIUXIN_CONFIG_DIR'] = sys.argv[1]
os.environ.pop('LIUXIN_PROFILE', None)
os.environ.pop('LIUXIN_SYSTEM_ROOT', None)
os.environ['XDG_CONFIG_HOME'] = str(Path(sys.argv[1]).parent / 'xdg')
from LiuXin_alpha.surfaces.cli.app import main
marker = Path(sys.argv[3])
marker.unlink(missing_ok=True)
with contextlib.redirect_stdout(io.StringIO()) as output:
    assert main(['manual', 'show', 'reading.recommend', '--json']) == 0
page = json.loads(output.getvalue())
assert page['topic']['package'] == 'reading-recommendations'
assert page['topic']['version'] == sys.argv[2]
assert page['topic']['parent'] == 'reading'
assert 'Guide version ' + sys.argv[2] in page['content']
assert not page['warnings']
assert not marker.exists()
assert 'reading_group' not in sys.modules
with contextlib.redirect_stdout(io.StringIO()) as output:
    try:
        main(['reading', 'recommend', '--help'])
    except SystemExit as exit:
        assert exit.code == 0
    else:
        raise AssertionError('Help did not exit')
assert 'topic' in output.getvalue()
assert not marker.exists()
assert 'reading_group' not in sys.modules
with contextlib.redirect_stdout(io.StringIO()) as output:
    assert main(['completion', 'bash']) == 0
assert 'reading recommend' in output.getvalue()
assert not marker.exists()
with contextlib.redirect_stdout(io.StringIO()) as output:
    assert main(['reading', 'recommend', 'fiction']) == 0
    assert main(['suggest', 'history']) == 0
assert output.getvalue() == sys.argv[2] + ':fiction\\n' + sys.argv[2] + ':history\\n'
assert marker.read_text() == sys.argv[2]
assert 'reading_group' not in sys.modules
"""

    def verify(version):
        result = process(service.components, check, version, str(marker))
        assert result.returncode == 0, result.stdout + result.stderr

    verify("1.0")
    upgraded = apply(
        service,
        prepare(service, child("2.0"), "plan-upgrade", wheelhouse=str(tmp_path)),
        "apply-upgrade",
    )
    verify("1.0")
    select(service, upgraded, "activate-upgrade")
    verify("2.0")
    select(service, staged, "rollback", operation="rollback")
    verify("1.0")

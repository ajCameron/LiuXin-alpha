"""Refuse source which cannot work on Windows, wherever the tests happen to run."""

import ast
from pathlib import Path

SOURCE = Path(__file__).resolve().parents[2] / "src" / "LiuXin_alpha"
# It chooses its mode by platform, for everything else to use.
OWNERS = {"utils/durable_files.py", "databases/creation.py"}


def _mode(call: ast.expr) -> str | None:
    """Return the mode of ``open(path, mode)``, ``path.open(mode)`` or ``os.fdopen``."""
    if not isinstance(call, ast.Call):
        return None
    if isinstance(call.func, ast.Name):
        name, place = call.func.id, 1
    elif isinstance(call.func, ast.Attribute):
        name, owner = call.func.attr, call.func.value
        module = isinstance(owner, ast.Name) and owner.id in ("os", "io")
        place = 1 if module else 0
    else:
        return None
    if name not in ("open", "fdopen"):
        return None
    given = [*call.args[place : place + 1]]
    given += [word.value for word in call.keywords if word.arg == "mode"]
    if not given:
        return "r"
    return given[0].value if isinstance(given[0], ast.Constant) else "unknown"


def _flushes(body: ast.With, name: str) -> bool:
    return any(
        isinstance(call, ast.Call)
        and isinstance(call.func, ast.Attribute)
        and call.func.attr == "fsync"
        and any(
            isinstance(part, ast.Name) and part.id == name for part in ast.walk(call)
        )
        for call in ast.walk(body)
    )


def test_no_file_opened_for_reading_is_flushed():
    """Windows refuses, with "Bad file descriptor"; ``sync_file`` knows what to do."""
    found = []
    for path in sorted(SOURCE.rglob("*.py")):
        place = path.relative_to(SOURCE).as_posix()
        text = path.read_bytes().decode("utf-8", "replace")
        if place in OWNERS or "fsync" not in text:
            continue
        for block in ast.walk(ast.parse(text)):
            if not isinstance(block, ast.With):
                continue
            for item in block.items:
                mode, name = _mode(item.context_expr), item.optional_vars
                if mode is None or not isinstance(name, ast.Name):
                    continue
                if not set(mode) & set("wax+") and _flushes(block, name.id):
                    found.append(f"{place}:{block.lineno}")
    assert found == []

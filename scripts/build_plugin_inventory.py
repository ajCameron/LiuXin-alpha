"""Regenerate passive bundled plugin metadata without importing implementations.

Run from the repository root. The declaration graph starts at the existing
composition owners; optional imports remain visible even when dependencies are
unavailable on the build host. No plugin initialization or source access occurs.
"""

import ast
import json
import tokenize
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SOURCE = ROOT / "src"
OWNERS = (
    "LiuXin_alpha.plugins.builtins.registry",
    "LiuXin_alpha.file_formats.plugin_defaults",
)


def build() -> list[dict[str, object]]:
    """Follow static imports and collect named Plugin subclasses."""
    pending = list(OWNERS)
    visited: set[str] = set()
    classes: dict[str, ast.ClassDef] = {}
    while pending:
        module = pending.pop()
        if module in visited or not module.startswith("LiuXin_alpha."):
            continue
        visited.add(module)
        path = SOURCE.joinpath(*module.split(".")).with_suffix(".py")
        if not path.exists():
            path = SOURCE.joinpath(*module.split("."), "__init__.py")
        if not path.exists():
            continue
        with tokenize.open(path) as stream:
            tree = ast.parse(stream.read())
        for node in ast.walk(tree):
            if isinstance(node, ast.ImportFrom) and node.module and not node.level:
                pending.append(node.module)
            elif isinstance(node, ast.ClassDef):
                classes[module + "." + node.name] = node
    plugin_classes = {"Plugin"}
    for _ in range(len(classes)):
        before = len(plugin_classes)
        for node in classes.values():
            if any(
                isinstance(base, ast.Name) and base.id in plugin_classes
                for base in node.bases
            ):
                plugin_classes.add(node.name)
        if len(plugin_classes) == before:
            break
    result: dict[str, dict[str, object]] = {}
    by_name = {node.name: node for node in classes.values()}

    def can_disable(node: ast.ClassDef, seen: frozenset[str] = frozenset()) -> bool:
        if node.name in seen:
            return True
        for statement in node.body:
            if isinstance(statement, ast.Assign) and any(
                isinstance(t, ast.Name) and t.id == "can_be_disabled"
                for t in statement.targets
            ):
                return ast.literal_eval(statement.value) is True
        for base in node.bases:
            if isinstance(base, ast.Name) and base.id in by_name:
                if not can_disable(by_name[base.id], seen | {node.name}):
                    return False
        return True

    for location, node in sorted(classes.items()):
        if node.name not in plugin_classes:
            continue
        attributes: dict[str, object] = {}
        for statement in node.body:
            if isinstance(statement, ast.Assign):
                try:
                    value = ast.literal_eval(statement.value)
                except ValueError, TypeError:
                    continue
                for target in statement.targets:
                    if isinstance(target, ast.Name):
                        attributes[target.id] = value
        name = attributes.get("name")
        if not isinstance(name, str) or name in ("Unknown", "Unknown Plugin"):
            continue
        result[name] = {
            "name": name,
            "declaration": location,
            "can_disable": can_disable(node),
            "version": attributes.get("version"),
        }
    return sorted(result.values(), key=lambda entry: str(entry["name"]))


if __name__ == "__main__":
    destination = SOURCE / "LiuXin_alpha/plugins/management/bundled.json"
    destination.write_text(json.dumps(build(), indent=2, sort_keys=True) + "\n")

"""
Check the reviewed plugin-class inventory against application and SDK source.

Example:

    Run from the application checkout::

        python scripts/check_plugin_class_inventory.py --sdk ../LiuXin-alpha-plugins

Parsing source does not import plugins. Discovery is deliberately broader than
plugin bases: reviewers classify false positives explicitly in the inventory.
"""

from __future__ import annotations

import argparse
import ast
import importlib.util
import json
import re
import tokenize
from collections import Counter
from collections.abc import Iterator
from pathlib import Path
from typing import Any

HOST = Path(__file__).resolve().parents[1]
INVENTORY = HOST / "dev-docs/plugins/class-inventory.json"
LEDGER = HOST / "dev-docs/plugins/class-inventory-classes.md"
NAME_HINT = re.compile(
    r"(?:Plugin|API|Base|Driver|Backend|Reader|Writer|Source|Profile|Transform|Archive|Provider)$"
)
# These families use ordinary classes whose names do not expose an extension role.
EXPLICIT = {
    "LiuXin_alpha.plugins.builtins.standardization.CreatorStandardize",
    "LiuXin_alpha.plugins.builtins.standardization.TitlePhashHandler",
    "LiuXin_alpha.plugins.builtins.standardization.BaseNameGenerator",
    "LiuXin_alpha.plugins.database_trigger.Trigger",
    "LiuXin_alpha.utils.plugins.Plugins",
}
SUPPORT_MODULES = {
    "LiuXin_alpha.plugins.base",
    "LiuXin_alpha.plugins.contracts",
    "LiuXin_alpha.plugins.file_types",
    "LiuXin_alpha.plugins.api",
    "LiuXin_alpha.file_formats.conversion.plugin",
    "LiuXin_alpha.file_formats.conversion.profiles",
    "LiuXin_alpha.metadata.web_sources.base",
    "LiuXin_alpha.utils.jobs.api",
}
STATUSES = {
    "extracted",
    "sdk-native",
    "draft-only",
    "missing",
    "planned",
    "host-owned",
    "implementation",
    "retired",
}
ROLES = {
    "extension-base",
    "support-contract",
    "support-value",
    "implementation",
    "internal",
}
FACTS = (
    "repository",
    "source",
    "name",
    "variants",
    "bases",
    "methods",
    "attributes",
    "host_aliases",
)


def module_nodes(tree: ast.AST) -> Iterator[ast.AST]:
    """
    Yield module-scope declarations, including conditional definitions.

    Example:
        >>> [n.name for n in module_nodes(ast.parse('class Plugin: pass'))]
        ['Plugin']


    :param tree: Parsed module or module-scope control-flow node.
    :return: Iterator excluding function-local and class-local declarations.
    """
    for node in ast.iter_child_nodes(tree):
        if isinstance(node, (ast.ClassDef, ast.FunctionDef, ast.AsyncFunctionDef)):
            yield node
        else:
            yield node
            if not isinstance(node, ast.Lambda):
                yield from module_nodes(node)


def dotted(node: ast.AST) -> str:
    """
    Read a base or alias name without evaluating its expression.

    Example:
        >>> dotted(ast.parse('ports.Reader[str]', mode='eval').body)
        'ports.Reader'


    :param node: Name, attribute or parameterized base expression.
    :return: Dotted name, or an empty string for an unsupported expression.
    """
    if isinstance(node, ast.Subscript):
        return dotted(node.value)
    if isinstance(node, ast.Name):
        return node.id
    if isinstance(node, ast.Attribute) and (parent := dotted(node.value)):
        return parent + "." + node.attr
    return ""


def collect(host: Path, sdk: Path) -> dict[str, dict[str, Any]]:
    """
    Discover contract-like classes and their descendants in both repositories.

    SDK classes are all included, so payloads and helpers remain distinguishable
    from bases. Host candidates use names, ABC/protocol markers and draft bindings.
    Source encodings are read from Python coding cookies. No source is executed.

    Conditional definitions share one identity with an explicit variant count;
    their directly declared members are recorded as a union, not a runtime MRO.

    Example:
        Inspect a sibling SDK checkout::

            facts = collect(HOST, HOST.parent / 'LiuXin-alpha-plugins')


    :param host: Application checkout containing ``src/LiuXin_alpha``.
    :param sdk: SDK checkout containing ``src/LiuXin_alpha_plugins``.
    :return: Candidate facts keyed by canonical defining module and class name.
    :raises ValueError: If a required source package or explicit class is absent.
    """
    classes: dict[str, dict[str, Any]] = {}
    aliases: dict[str, str] = {}
    seeds = set(EXPLICIT)
    for repository, root, package in (
        ("host", host, "LiuXin_alpha"),
        ("sdk", sdk, "LiuXin_alpha_plugins"),
    ):
        source_root = root / "src" / package
        if not source_root.is_dir():
            raise ValueError(f"Missing source package: {source_root}")
        for path in sorted(source_root.rglob("*.py")):
            relative = path.relative_to(root)
            if "resources" in relative.parts or "__pycache__" in relative.parts:
                continue
            with tokenize.open(path) as stream:
                tree = ast.parse(stream.read(), filename=str(path))
            parts = list(relative.with_suffix("").parts[1:])
            is_package = parts[-1] == "__init__"
            if is_package:
                parts.pop()
            module = ".".join(parts)
            import_package = module if is_package else module.rpartition(".")[0]
            for node in module_nodes(tree):
                if isinstance(node, ast.ImportFrom):
                    target = node.module or ""
                    if node.level:
                        target = importlib.util.resolve_name(
                            "." * node.level + target, import_package
                        )
                    for item in node.names:
                        if item.name != "*":
                            aliases[module + "." + (item.asname or item.name)] = (
                                target + "." + item.name
                            )
                elif isinstance(node, ast.Import):
                    for item in node.names:
                        if item.asname:
                            aliases[module + "." + item.asname] = item.name
                elif isinstance(node, ast.Assign) and (target := dotted(node.value)):
                    for item in node.targets:
                        if isinstance(item, ast.Name):
                            aliases[module + "." + item.id] = module + "." + target
                elif isinstance(node, ast.ClassDef):
                    identity = module + "." + node.name
                    previous = classes.get(identity)
                    methods = []
                    attributes = []
                    abstract = False
                    for child in node.body:
                        if isinstance(child, (ast.FunctionDef, ast.AsyncFunctionDef)):
                            decorators = [ast.unparse(d) for d in child.decorator_list]
                            abstract |= any("abstract" in d for d in decorators)
                            methods.append(
                                child.name
                                + (
                                    ".setter"
                                    if any(d.endswith(".setter") for d in decorators)
                                    else ""
                                )
                            )
                        elif isinstance(child, (ast.Assign, ast.AnnAssign)):
                            targets = (
                                child.targets
                                if isinstance(child, ast.Assign)
                                else [child.target]
                            )
                            attributes.extend(
                                t.id for t in targets if isinstance(t, ast.Name)
                            )
                    bases = [ast.unparse(b) for b in node.bases]
                    classes[identity] = {
                        "repository": repository,
                        "source": relative.as_posix(),
                        "name": node.name,
                        "variants": 1,
                        "bases": bases,
                        "methods": sorted(set(methods)),
                        "attributes": sorted(set(attributes)),
                        "host_aliases": [],
                        "_base_names": [
                            module + "." + dotted(b) for b in node.bases if dotted(b)
                        ],
                        "_summary": (ast.get_docstring(node) or "").split("\n")[0],
                        "_line": node.lineno,
                        "_abstract": abstract,
                    }
                    if previous:
                        current = classes[identity]
                        current["variants"] += previous["variants"]
                        current["_abstract"] |= previous["_abstract"]
                        for field in ("bases", "methods", "attributes", "_base_names"):
                            current[field] = sorted(
                                set(current[field]) | set(previous[field])
                            )
                    if (
                        repository == "sdk"
                        or module in SUPPORT_MODULES
                        or ".caches.api.storage_cache_api" in module
                        or NAME_HINT.search(node.name)
                        or abstract
                        or any(
                            re.search(r"(?:^|\.)(?:ABC|Protocol)(?:\[|$)", b)
                            for b in bases
                        )
                    ):
                        seeds.add(identity)

    def resolve(name: str) -> str:
        """
        Follow explicit import/assignment aliases with cycle detection.


        :param name: Candidate fully qualified name.
        :return: Resolved defining name, or the unresolved name on a cycle.
        """
        seen = set()
        followed = set()
        while name not in classes and name not in seen:
            seen.add(name)
            pieces = name.split(".")
            for size in range(len(pieces), 0, -1):
                prefix = ".".join(pieces[:size])
                if prefix in aliases:
                    if prefix in followed:
                        return name
                    followed.add(prefix)
                    name = aliases[prefix] + (
                        "." + ".".join(pieces[size:]) if size < len(pieces) else ""
                    )
                    break
            else:
                break
        return name

    for alias in aliases:
        target = resolve(alias)
        if (
            alias.startswith("LiuXin_alpha.")
            and target in classes
            and classes[target]["repository"] == "sdk"
        ):
            classes[target]["host_aliases"].append(alias)
    coverage = sdk / "src/LiuXin_alpha_plugins/api/coverage.json"
    if not coverage.is_file():
        # Historical SDK pins still use the former staging namespace.
        coverage = sdk / "src/LiuXin_alpha_plugins/api/drafts/coverage.json"
    for binding in json.loads(coverage.read_text())["bindings"]:
        path = Path(binding["source"])
        parts = list(path.with_suffix("").parts[1:])
        if parts[-1] == "__init__":
            parts.pop()
        seeds.add(".".join([*parts, binding["class"]]))
    # A migrated host contract can be an explicit SDK re-export. Resolve those
    # anchors with the same cycle-checked alias walk used for descendants.
    seeds = {resolve(seed) for seed in seeds}
    missing_seeds = seeds - classes.keys()
    if missing_seeds:
        raise ValueError(f"Missing explicit/draft classes: {sorted(missing_seeds)}")
    for row in classes.values():
        row["_parents"] = [resolve(name) for name in row.pop("_base_names")]
        row["host_aliases"].sort()
    while True:
        children = {
            key
            for key, row in classes.items()
            if any(p in seeds for p in row["_parents"])
        }
        if children <= seeds:
            break
        seeds.update(children)
    return {key: classes[key] for key in sorted(seeds)}


def audit(
    data: dict[str, Any], actual: dict[str, dict[str, Any]], host: Path, sdk: Path
) -> list[str]:
    """
    Reject unreviewed classes, stale facts and invalid recorded decisions.

    Example:
        Validate the reviewed document against collected facts::

            errors = audit(data, facts, host, sdk)


    :param data: Reviewed inventory document.
    :param actual: Current candidate facts collected without imports.
    :param host: Application checkout for evidence paths.
    :param sdk: SDK checkout for evidence paths.
    :return: Human-readable discrepancies; an empty list means the inventory matches.
    """
    errors = []
    if data.get("schema_version") != 1:
        errors.append("Unsupported inventory schema version")
    rows = data["classes"]
    reviewed = {row["id"]: row for row in rows}
    if len(reviewed) != len(rows):
        errors.append("Duplicate inventory identities")
    errors.extend(
        f"Unreviewed class: {key}" for key in sorted(actual.keys() - reviewed.keys())
    )
    errors.extend(
        f"Removed/renamed class: {key}"
        for key in sorted(reviewed.keys() - actual.keys())
    )
    for key in sorted(actual.keys() & reviewed.keys()):
        row = reviewed[key]
        for fact in FACTS:
            if row.get(fact) != actual[key][fact]:
                errors.append(f"{key}: changed {fact}")
        if row.get("status") not in STATUSES or row.get("role") not in ROLES:
            errors.append(f"{key}: invalid status or role")
        if not row.get("reason", "").strip() or not row.get("next_action", "").strip():
            errors.append(f"{key}: missing rationale or next action")
        if not row.get("family", "").strip() or not row.get("evidence"):
            errors.append(f"{key}: missing family or source evidence")
        for target in row.get("sdk_targets", []):
            if target not in actual or actual[target]["repository"] != "sdk":
                errors.append(f"{key}: missing SDK target {target}")
        if row["status"] == "extracted" and (
            row["repository"] != "sdk" or not row["host_aliases"]
        ):
            errors.append(f"{key}: extraction needs an SDK definition and a host alias")
        for evidence in row.get("evidence", []):
            repository, _, relative = evidence.partition(":")
            root = {"host": host, "sdk": sdk}.get(repository)
            path = Path(relative)
            if (
                root is None
                or path.is_absolute()
                or ".." in path.parts
                or not (root / path).is_file()
            ):
                errors.append(f"{key}: missing/invalid evidence {evidence}")
    return errors


def render(data: dict[str, Any]) -> str:
    """
    Render every reviewed class, retaining exclusions and concrete implementations.

    Example:
        >>> 'PRE-ALPHA' in render({'classes': []})
        True


    :param data: Reviewed inventory with stable identities and decisions.
    :return: Deterministic Markdown ledger linked to the two source repositories.
    """
    lines = [
        "# Plugin class inventory: complete ledger",
        "",
        "> **PRE-ALPHA — EXPERIMENTAL SOFTWARE**",
        ">",
        "> The SDK is not suitable for production use or irreplaceable data.",
        "",
        "Read the [scope, decisions and priorities](class-inventory.md) first.",
        "This is generated from [the reviewed inventory](class-inventory.json).",
        "An extracted supporting value is not counted as an extracted plugin base.",
        "",
    ]
    families = sorted({row["family"] for row in data["classes"]})
    for family in families:
        lines.extend(
            [
                f"## {family}",
                "",
                "| Class | Role | Status | Decision / next action |",
                "| --- | --- | --- | --- |",
            ]
        )
        for row in sorted(
            (r for r in data["classes"] if r["family"] == family), key=lambda r: r["id"]
        ):
            if row["repository"] == "host":
                url = "../../" + row["source"]
            else:
                url = (
                    "https://github.com/ajCameron/LiuXin-alpha-plugins/blob/"
                    + data["sdk_revision"]
                    + "/"
                    + row["source"]
                )
            label = (
                row["id"]
                .replace("LiuXin_alpha_plugins.", "SDK.")
                .replace("LiuXin_alpha.", "Host.")
            )
            decision = (
                (row["reason"] + " " + row["next_action"])
                .replace("|", "\\|")
                .replace("\n", " ")
            )
            lines.append(
                f"| [{label}]({url}) | {row['role']} | **{row['status']}** | {decision} |"
            )
        lines.append("")
    return "\n".join(lines)


def main() -> int:
    """
    Check inventory drift and optionally refresh only its rendered ledger.

    Example:
        Regenerate Markdown after reviewing changes in JSON::

            python scripts/check_plugin_class_inventory.py --write-ledger


    :return: Zero on a matching inventory; one when manual review is required.
    """
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--host", type=Path, default=HOST)
    parser.add_argument(
        "--sdk", type=Path, default=HOST.parent / "LiuXin-alpha-plugins"
    )
    parser.add_argument("--inventory", type=Path, default=INVENTORY)
    parser.add_argument("--ledger", type=Path, default=LEDGER)
    parser.add_argument("--write-ledger", action="store_true")
    args = parser.parse_args()
    data = json.loads(args.inventory.read_text(encoding="utf-8"))
    actual = collect(args.host, args.sdk)
    errors = audit(data, actual, args.host, args.sdk)
    expected = render(data)
    if not errors and args.write_ledger:
        args.ledger.write_text(expected, encoding="utf-8")
    elif (
        not args.ledger.is_file() or args.ledger.read_text(encoding="utf-8") != expected
    ):
        errors.append("Rendered ledger is stale; review JSON, then use --write-ledger")
    if errors:
        print("\n".join(errors))
        return 1
    counts = Counter(row["status"] for row in data["classes"])
    print(
        f"Reviewed {len(actual)} classes: "
        + ", ".join(f"{key}={value}" for key, value in sorted(counts.items()))
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

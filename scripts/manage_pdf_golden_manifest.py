#!/usr/bin/env python3
"""
Provide manage pdf golden manifest utility behavior.

The module keeps compatibility policy, normalization and resource ownership explicit
for callers.

Example:
    Exercise manage pdf golden manifest through a consuming regression::

        python -m pytest -q tests/scripts/test_ci_workflow_contracts.py
"""

from __future__ import annotations

import argparse
import hashlib
import importlib
import json
import os
import sys
from pathlib import Path
from typing import Any

DEFAULT_FIXTURE_DIR_REL = Path("tests/fixtures/pdf_golden")
DEFAULT_MANIFEST_REL = DEFAULT_FIXTURE_DIR_REL / "manifest.json"


def find_repo_root(start: Path) -> Path:
    """
    Find repo root under the format's safety and compatibility rules.

    Example:
        Exercise find repo root through a consuming regression::

            python -m pytest -q tests/scripts/test_ci_workflow_contracts.py


    :param start: Value supplied for start under the utility contract.
    :return: The normalized value, metadata record, path, stream result or collection
        described above.
    """
    start = start.resolve()
    for candidate in [start, *start.parents]:
        if (candidate / "src" / "LiuXin_alpha").is_dir() and (candidate / "tests").is_dir():
            return candidate
    return start


def _is_within(base: Path, target: Path) -> bool:
    """
    Perform the is within operation under explicit file-format and conversion rules.

    Example:
        Exercise  is within through a consuming regression::

            python -m pytest -q tests/scripts/test_ci_workflow_contracts.py


    :param base: Value supplied for base under the utility contract.
    :param target: Value supplied for target under the utility contract.
    :return: The normalized value, metadata record, path, stream result or collection
        described above.
    """
    base = base.resolve()
    target = target.resolve()
    return target == base or base in target.parents


def sha256_file(path: Path) -> str:
    """
    Perform the sha256 file operation under explicit file-format and conversion rules.

    Example:
        Exercise sha256 file through a consuming regression::

            python -m pytest -q tests/scripts/test_ci_workflow_contracts.py


    :param path: Filesystem path read, written, normalized or validated by the
        operation.
    :return: The normalized value, metadata record, path, stream result or collection
        described above.
    """
    h = hashlib.sha256()
    with path.open("rb") as stream:
        while True:
            chunk = stream.read(1024 * 1024)
            if not chunk:
                break
            h.update(chunk)
    return h.hexdigest()


def load_manifest(path: Path) -> list[dict[str, Any]]:
    """
    Perform the load manifest operation under explicit file-format and conversion rules.

    Example:
        Exercise load manifest through a consuming regression::

            python -m pytest -q tests/scripts/test_ci_workflow_contracts.py


    :param path: Filesystem path read, written, normalized or validated by the
        operation.
    :return: The normalized value, metadata record, path, stream result or collection
        described above.
    """
    if not path.exists():
        return []
    data = json.loads(path.read_text(encoding="utf-8"))
    cases = data.get("cases", [])
    if not isinstance(cases, list):
        raise TypeError(f"Manifest {path} has invalid 'cases' (expected list).")
    out: list[dict[str, Any]] = []
    for case in cases:
        if not isinstance(case, dict):
            raise TypeError("Every manifest case must be a JSON object.")
        out.append(case)
    return out


def _sorted_cases(cases: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """
    Perform the sorted cases operation under explicit file-format and conversion rules.

    Example:
        Exercise  sorted cases through a consuming regression::

            python -m pytest -q tests/scripts/test_ci_workflow_contracts.py


    :param cases: Value supplied for cases under the utility contract.
    :return: The normalized value, metadata record, path, stream result or collection
        described above.
    """
    return sorted(cases, key=lambda c: str(c.get("name", "")).lower())


def write_manifest(path: Path, cases: list[dict[str, Any]]) -> None:
    """
    Write manifest under the format's safety and compatibility rules.

    Example:
        Exercise write manifest through a consuming regression::

            python -m pytest -q tests/scripts/test_ci_workflow_contracts.py


    :param path: Filesystem path read, written, normalized or validated by the
        operation.
    :param cases: Value supplied for cases under the utility contract.
    :return: None; the operation mutates state, writes output or performs cleanup in
        place.
    """
    path.parent.mkdir(parents=True, exist_ok=True)
    payload = {"cases": _sorted_cases(cases)}
    path.write_text(json.dumps(payload, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")


def _ensure_src_on_path(repo_root: Path) -> None:
    """
    Perform the ensure src on path operation under explicit file-format and conversion rules.

    Example:
        Exercise  ensure src on path through a consuming regression::

            python -m pytest -q tests/scripts/test_ci_workflow_contracts.py


    :param repo_root: Value supplied for repo root under the utility contract.
    :return: None; the operation mutates state, writes output or performs cleanup in
        place.
    """
    src = (repo_root / "src").resolve()
    src_text = str(src)
    if (repo_root / ".git").exists() and src_text not in sys.path:
        sys.path.insert(0, src_text)


def load_pdf_module(repo_root: Path):
    """
    Perform the load pdf module operation under explicit file-format and conversion rules.

    Example:
        Exercise load pdf module through a consuming regression::

            python -m pytest -q tests/scripts/test_ci_workflow_contracts.py


    :param repo_root: Value supplied for repo root under the utility contract.
    :return: The normalized value, metadata record, path, stream result or collection
        described above.
    """
    _ensure_src_on_path(repo_root)
    return importlib.import_module("LiuXin_alpha.metadata.file_sources.pdf")


def _normalize_text(raw: Any) -> str:
    """
    Normalize text under the format's safety and compatibility rules.

    Example:
        Exercise  normalize text through a consuming regression::

            python -m pytest -q tests/scripts/test_ci_workflow_contracts.py


    :param raw: Value supplied for raw under the utility contract.
    :return: The normalized value, metadata record, path, stream result or collection
        described above.
    """
    text = str(raw or "")
    return " ".join(text.split()).strip()


def _values(raw: Any) -> list[str]:
    """
    Perform the values operation under explicit file-format and conversion rules.

    Example:
        Exercise  values through a consuming regression::

            python -m pytest -q tests/scripts/test_ci_workflow_contracts.py


    :param raw: Value supplied for raw under the utility contract.
    :return: The normalized value, metadata record, path, stream result or collection
        described above.
    """
    if raw is None:
        return []
    if isinstance(raw, dict):
        return [str(x) for x in raw.keys()]
    if isinstance(raw, str):
        return [raw]
    try:
        return [str(x) for x in list(raw)]
    except Exception:
        return [str(raw)]


def _normalized_list(raw: Any) -> list[str]:
    """
    Perform the normalized list operation under explicit file-format and conversion rules.

    Example:
        Exercise  normalized list through a consuming regression::

            python -m pytest -q tests/scripts/test_ci_workflow_contracts.py


    :param raw: Value supplied for raw under the utility contract.
    :return: The normalized value, metadata record, path, stream result or collection
        described above.
    """
    vals: list[str] = []
    for value in _values(raw):
        item = _normalize_text(value)
        if item:
            vals.append(item)
    return sorted(set(vals), key=str.casefold)


def _first_normalized(raw: Any) -> str | None:
    """
    Perform the first normalized operation under explicit file-format and conversion rules.

    Example:
        Exercise  first normalized through a consuming regression::

            python -m pytest -q tests/scripts/test_ci_workflow_contracts.py


    :param raw: Value supplied for raw under the utility contract.
    :return: The normalized value, metadata record, path, stream result or collection
        described above.
    """
    vals = _normalized_list(raw)
    return vals[0] if vals else None


def _identifier_value(md: Any, scheme: str) -> str | None:
    """
    Perform the identifier value operation under explicit file-format and conversion rules.

    Example:
        Exercise  identifier value through a consuming regression::

            python -m pytest -q tests/scripts/test_ci_workflow_contracts.py


    :param md: Value supplied for md under the utility contract.
    :param scheme: Value supplied for scheme under the utility contract.
    :return: The normalized value, metadata record, path, stream result or collection
        described above.
    """
    try:
        ids = md.get_identifiers()
    except Exception:
        ids = {}

    if isinstance(ids, dict):
        vals = _normalized_list(ids.get(scheme))
        if vals:
            return vals[0]

    vals = _normalized_list(getattr(md, scheme, None))
    if vals:
        return vals[0]

    return None


def extract_expected(pdf_mod, pdf_path: Path) -> dict[str, Any]:
    """
    Extract expected under the format's safety and compatibility rules.

    Example:
        Exercise extract expected through a consuming regression::

            python -m pytest -q tests/scripts/test_ci_workflow_contracts.py


    :param pdf_mod: Value supplied for pdf mod under the utility contract.
    :param pdf_path: Value supplied for pdf path under the utility contract.
    :return: The normalized value, metadata record, path, stream result or collection
        described above.
    """
    md = pdf_mod.get_metadata_inplace(pdf_path)
    return {
        "title": _normalize_text(getattr(md, "title", "") or ""),
        "authors": _normalized_list(getattr(md, "authors", None)),
        "tags": _normalized_list(getattr(md, "tags", None)),
        "comments": _first_normalized(getattr(md, "comments", None)),
        "publisher": _first_normalized(getattr(md, "publisher", None)),
        "producers": _normalized_list(getattr(md, "producers", None)),
        "identifiers": {
            "isbn": _identifier_value(md, "isbn"),
            "doi": _identifier_value(md, "doi"),
            "uuid": _first_normalized(getattr(md, "uuid", None)),
        },
    }


def normalize_case(case: dict[str, Any]) -> dict[str, Any]:
    """
    Normalize case under the format's safety and compatibility rules.

    Example:
        Exercise normalize case through a consuming regression::

            python -m pytest -q tests/scripts/test_ci_workflow_contracts.py


    :param case: Value supplied for case under the utility contract.
    :return: The normalized value, metadata record, path, stream result or collection
        described above.
    """
    expected = case.get("expected") or {}
    identifiers = expected.get("identifiers") or {}
    return {
        "name": str(case.get("name", "")),
        "path": str(case.get("path", "")),
        "sha256": str(case.get("sha256", "")),
        "expected": {
            "title": str(expected.get("title", "")),
            "authors": [str(x) for x in expected.get("authors", [])],
            "tags": [str(x) for x in expected.get("tags", [])],
            "comments": expected.get("comments", None),
            "publisher": expected.get("publisher", None),
            "producers": [str(x) for x in expected.get("producers", [])],
            "identifiers": {
                "isbn": identifiers.get("isbn", None),
                "doi": identifiers.get("doi", None),
                "uuid": identifiers.get("uuid", None),
            },
        },
    }


def _expected_equal(left: dict[str, Any], right: dict[str, Any]) -> bool:
    """
    Perform the expected equal operation under explicit file-format and conversion rules.

    Example:
        Exercise  expected equal through a consuming regression::

            python -m pytest -q tests/scripts/test_ci_workflow_contracts.py


    :param left: Value supplied for left under the utility contract.
    :param right: Value supplied for right under the utility contract.
    :return: The normalized value, metadata record, path, stream result or collection
        described above.
    """
    def _norm(exp: dict[str, Any]) -> dict[str, Any]:
        """
        Perform the norm operation under explicit file-format and conversion rules.

        Example:
            Exercise  expected equal. norm through a consuming regression::

                python -m pytest -q tests/scripts/test_ci_workflow_contracts.py


        :param exp: Value supplied for exp under the utility contract.
        :return: The normalized value, metadata record, path, stream result or collection
            described above.
        """
        ids = exp.get("identifiers") or {}
        return {
            "title": _normalize_text(exp.get("title", "")),
            "authors": _normalized_list(exp.get("authors", [])),
            "tags": _normalized_list(exp.get("tags", [])),
            "comments": _first_normalized(exp.get("comments", None)),
            "publisher": _first_normalized(exp.get("publisher", None)),
            "producers": _normalized_list(exp.get("producers", [])),
            "identifiers": {
                "isbn": _first_normalized(ids.get("isbn", None)),
                "doi": _first_normalized(ids.get("doi", None)),
                "uuid": _first_normalized(ids.get("uuid", None)),
            },
        }

    return _norm(left) == _norm(right)


def _resolve_target_path(raw: str, *, fixture_dir: Path, repo_root: Path) -> Path:
    """
    Perform the resolve target path operation under explicit file-format and conversion rules.

    Example:
        Exercise  resolve target path through a consuming regression::

            python -m pytest -q tests/scripts/test_ci_workflow_contracts.py


    :param raw: Value supplied for raw under the utility contract.
    :param fixture_dir: Value supplied for fixture dir under the utility contract.
    :param repo_root: Value supplied for repo root under the utility contract.
    :return: The normalized value, metadata record, path, stream result or collection
        described above.
    """
    p = Path(raw).expanduser()
    candidates: list[Path] = []
    if p.is_absolute():
        candidates.append(p)
    else:
        candidates.append(fixture_dir / p)
        candidates.append(repo_root / p)
        if p.name != raw:
            candidates.append(fixture_dir / p.name)
    for candidate in candidates:
        if candidate.is_file():
            resolved = candidate.resolve()
            if not _is_within(fixture_dir, resolved):
                raise ValueError(f"Fixture must be under {fixture_dir} (got {resolved})")
            return resolved
    attempted = ", ".join(str(c) for c in candidates)
    raise FileNotFoundError(f"Could not resolve fixture path: {raw}. Tried: {attempted}")


def _next_name(base_name: str, used_names: set[str]) -> str:
    """
    Perform the next name operation under explicit file-format and conversion rules.

    Example:
        Exercise  next name through a consuming regression::

            python -m pytest -q tests/scripts/test_ci_workflow_contracts.py


    :param base_name: Value supplied for base name under the utility contract.
    :param used_names: Value supplied for used names under the utility contract.
    :return: The normalized value, metadata record, path, stream result or collection
        described above.
    """
    if base_name not in used_names:
        return base_name
    i = 2
    while True:
        candidate = f"{base_name}_{i}"
        if candidate not in used_names:
            return candidate
        i += 1


def add_or_update_cases(
    cases: list[dict[str, Any]],
    add_targets: list[str],
    *,
    fixture_dir: Path,
    repo_root: Path,
    pdf_mod,
) -> bool:
    """
    Perform the add or update cases operation under explicit file-format and conversion rules.

    Example:
        Exercise add or update cases through a consuming regression::

            python -m pytest -q tests/scripts/test_ci_workflow_contracts.py


    :param cases: Value supplied for cases under the utility contract.
    :param add_targets: Value supplied for add targets under the utility contract.
    :param fixture_dir: Value supplied for fixture dir under the utility contract.
    :param repo_root: Value supplied for repo root under the utility contract.
    :param pdf_mod: Value supplied for pdf mod under the utility contract.
    :return: The normalized value, metadata record, path, stream result or collection
        described above.
    """
    changed = False
    by_path = {str(case.get("path", "")): case for case in cases}
    used_names = {str(case.get("name", "")) for case in cases}

    for raw in add_targets:
        path = _resolve_target_path(raw, fixture_dir=fixture_dir, repo_root=repo_root)
        rel_path = path.resolve().relative_to(fixture_dir.resolve()).as_posix()
        expected = extract_expected(pdf_mod, path)
        digest = sha256_file(path)

        case = by_path.get(rel_path)
        if case is None:
            base_name = path.stem
            name = _next_name(base_name, used_names)
            used_names.add(name)
            case = {"name": name, "path": rel_path}
            cases.append(case)
            by_path[rel_path] = case
            action = "ADDED"
            changed = True
        else:
            action = "UPDATED"

        old_norm = normalize_case(case)
        case["sha256"] = digest
        case["expected"] = expected
        new_norm = normalize_case(case)
        if old_norm != new_norm:
            changed = True
            print(f"{action}: {case['name']} ({case['path']})")
        else:
            print(f"UNCHANGED: {case['name']} ({case['path']})")

    return changed


def rebuild_cases(cases: list[dict[str, Any]], *, fixture_dir: Path, pdf_mod) -> bool:
    """
    Perform the rebuild cases operation under explicit file-format and conversion rules.

    Example:
        Exercise rebuild cases through a consuming regression::

            python -m pytest -q tests/scripts/test_ci_workflow_contracts.py


    :param cases: Value supplied for cases under the utility contract.
    :param fixture_dir: Value supplied for fixture dir under the utility contract.
    :param pdf_mod: Value supplied for pdf mod under the utility contract.
    :return: The normalized value, metadata record, path, stream result or collection
        described above.
    """
    changed = False
    for case in cases:
        rel_path = str(case.get("path", ""))
        path = (fixture_dir / rel_path).resolve()
        if not path.is_file():
            print(f"WARN: missing fixture referenced by manifest: {rel_path}")
            continue
        old = normalize_case(case)
        case["sha256"] = sha256_file(path)
        case["expected"] = extract_expected(pdf_mod, path)
        new = normalize_case(case)
        if old != new:
            changed = True
            print(f"REBUILT: {case.get('name', rel_path)}")
    return changed


def verify_cases(
    cases: list[dict[str, Any]],
    *,
    fixture_dir: Path,
    pdf_mod,
    strict_set: bool = False,
) -> bool:
    """
    Perform the verify cases operation under explicit file-format and conversion rules.

    Example:
        Exercise verify cases through a consuming regression::

            python -m pytest -q tests/scripts/test_ci_workflow_contracts.py


    :param cases: Value supplied for cases under the utility contract.
    :param fixture_dir: Value supplied for fixture dir under the utility contract.
    :param pdf_mod: Value supplied for pdf mod under the utility contract.
    :param strict_set: Value supplied for strict set under the utility contract.
    :return: The normalized value, metadata record, path, stream result or collection
        described above.
    """
    ok = True

    seen_paths: set[str] = set()
    seen_names: set[str] = set()
    for case in cases:
        name = str(case.get("name", ""))
        rel_path = str(case.get("path", ""))
        if not name:
            print(f"ERROR: case missing name: {case}")
            ok = False
        if not rel_path:
            print(f"ERROR: case missing path: {case}")
            ok = False
            continue
        if name in seen_names:
            print(f"ERROR: duplicate case name: {name}")
            ok = False
        seen_names.add(name)
        if rel_path in seen_paths:
            print(f"ERROR: duplicate case path: {rel_path}")
            ok = False
        seen_paths.add(rel_path)

        path = (fixture_dir / rel_path).resolve()
        if not _is_within(fixture_dir, path):
            print(f"ERROR: fixture escapes fixture dir: {rel_path}")
            ok = False
            continue
        if not path.is_file():
            print(f"ERROR: missing fixture file: {rel_path}")
            ok = False
            continue

        actual_sha = sha256_file(path)
        expected_sha = str(case.get("sha256", "") or "")
        if expected_sha and expected_sha != actual_sha:
            print(f"ERROR: sha256 mismatch for {name}")
            print(f"  manifest: {expected_sha}")
            print(f"  actual:   {actual_sha}")
            ok = False

        expected = case.get("expected") or {}
        if not isinstance(expected, dict):
            print(f"ERROR: expected block for {name} is not a dict")
            ok = False
            continue
        actual = extract_expected(pdf_mod, path)
        if not _expected_equal(expected, actual):
            print(f"ERROR: expected metadata mismatch for {name}")
            print("  manifest:", json.dumps(expected, ensure_ascii=False, sort_keys=True))
            print("  actual:  ", json.dumps(actual, ensure_ascii=False, sort_keys=True))
            ok = False

    if strict_set:
        tracked = {str(case.get("path", "")) for case in cases}
        actual_files = {
            p.resolve().relative_to(fixture_dir.resolve()).as_posix()
            for p in fixture_dir.rglob("*")
            if p.is_file() and p.suffix.lower() == ".pdf"
        }
        extras = sorted(actual_files - tracked)
        if extras:
            print(f"ERROR: untracked PDF fixtures ({len(extras)}): {extras}")
            ok = False

    if ok:
        print(f"OK: validated {len(cases)} PDF golden cases in {fixture_dir}")
    return ok


def parse_args(argv: list[str]) -> argparse.Namespace:
    """
    Parse args under the format's safety and compatibility rules.

    Example:
        Exercise parse args through a consuming regression::

            python -m pytest -q tests/scripts/test_ci_workflow_contracts.py


    :param argv: Value supplied for argv under the utility contract.
    :return: The normalized value, metadata record, path, stream result or collection
        described above.
    """
    parser = argparse.ArgumentParser(description="Manage PDF golden fixture manifest")
    parser.add_argument("--verify", action="store_true", help="Validate manifest against fixture files.")
    parser.add_argument("--rebuild", action="store_true", help="Recompute expected metadata + sha256 for tracked cases.")
    parser.add_argument(
        "--add",
        action="append",
        metavar="FILE",
        help="Add or update one fixture entry (path or filename). Repeat for multiple.",
    )
    parser.add_argument(
        "--strict-set",
        action="store_true",
        help="With --verify, fail if fixture dir contains untracked *.pdf files.",
    )
    parser.add_argument("--repo-root", help="Repo root path (default: auto-detect).")
    parser.add_argument("--fixture-dir", help=f"Fixture dir (default: {DEFAULT_FIXTURE_DIR_REL.as_posix()}).")
    parser.add_argument("--manifest", help=f"Manifest path (default: {DEFAULT_MANIFEST_REL.as_posix()}).")
    args = parser.parse_args(argv)

    if not args.verify and not args.rebuild and not args.add:
        parser.error("No action requested. Use --verify, --rebuild and/or --add.")
    return args


def main(argv: list[str] | None = None) -> int:
    """
    Perform the main operation under explicit file-format and conversion rules.

    Example:
        Exercise main through a consuming regression::

            python -m pytest -q tests/scripts/test_ci_workflow_contracts.py


    :param argv: Value supplied for argv under the utility contract.
    :return: The normalized value, metadata record, path, stream result or collection
        described above.
    """
    args = parse_args(argv or sys.argv[1:])

    repo_root = Path(args.repo_root).expanduser().resolve() if args.repo_root else find_repo_root(Path.cwd())
    fixture_dir = (
        Path(args.fixture_dir).expanduser().resolve()
        if args.fixture_dir
        else (repo_root / DEFAULT_FIXTURE_DIR_REL).resolve()
    )
    manifest_path = (
        Path(args.manifest).expanduser().resolve()
        if args.manifest
        else (repo_root / DEFAULT_MANIFEST_REL).resolve()
    )

    if not fixture_dir.is_dir():
        raise FileNotFoundError(f"Fixture dir does not exist: {fixture_dir}")

    pdf_mod = load_pdf_module(repo_root)
    cases = load_manifest(manifest_path)

    changed = False
    if args.add:
        if add_or_update_cases(
            cases,
            args.add,
            fixture_dir=fixture_dir,
            repo_root=repo_root,
            pdf_mod=pdf_mod,
        ):
            changed = True

    if args.rebuild:
        if rebuild_cases(cases, fixture_dir=fixture_dir, pdf_mod=pdf_mod):
            changed = True

    if changed:
        write_manifest(manifest_path, cases)
        print(f"WROTE: {manifest_path}")

    if args.verify:
        if not verify_cases(cases, fixture_dir=fixture_dir, pdf_mod=pdf_mod, strict_set=args.strict_set):
            return 1

    return 0


if __name__ == "__main__":
    raise SystemExit(main())

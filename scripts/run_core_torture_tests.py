"""Run isolated Core contention and crash cells; retain failures and enforce hard deadlines."""

from __future__ import annotations

import argparse
import hashlib
import itertools
import json
import os
import platform
import signal
import subprocess
import sys
import time
import xml.etree.ElementTree as ET
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
BACKENDS = ("SQLite", "SQLite_apsw", "PostgreSQL")


def positive(value):
    number = int(value)
    if number < 1:
        raise argparse.ArgumentTypeError("must be positive")
    return number


def run_cell(name, arguments, environment, artifacts, timeout):
    log = artifacts / f"{name}.log"
    junit = artifacts / f"{name}.xml"
    command = [
        sys.executable,
        "-m",
        "pytest",
        "-q",
        "-p",
        "no:cacheprovider",
        "-p",
        "tests.support.core_lock_order",
        "-o",
        f"faulthandler_timeout={min(60, max(1, timeout // 2))}",
        f"--junitxml={junit}",
        f"--basetemp={artifacts / (name + '-work')}",
        *arguments,
    ]
    started = time.monotonic()
    timed_out = False
    with log.open("w") as output:
        process = subprocess.Popen(
            command,
            cwd=ROOT,
            env=environment,
            stdout=output,
            stderr=subprocess.STDOUT,
            start_new_session=os.name == "posix",
        )
        try:
            process.wait(timeout=timeout)
        except subprocess.TimeoutExpired:
            timed_out = True
            if os.name == "posix":
                os.killpg(process.pid, signal.SIGKILL)
            else:
                process.kill()
            process.wait()
    counts = {"tests": 0, "failures": 0, "errors": 0, "skipped": 0}
    if junit.exists():
        try:
            for suite in ET.parse(junit).getroot().iter("testsuite"):
                for key in counts:
                    counts[key] += int(suite.get(key, "0"))
        except ET.ParseError, ValueError:
            counts["errors"] += 1
    passed = (
        process.returncode == 0
        and not timed_out
        and counts["tests"] > 0
        and not any(counts[key] for key in ("failures", "errors", "skipped"))
    )
    result = {
        "name": name,
        "passed": passed,
        "timed_out": timed_out,
        "returncode": process.returncode,
        "seconds": time.monotonic() - started,
        "counts": counts,
        "log": log.name,
        "junit": junit.name,
        "settings": {
            key: value
            for key, value in environment.items()
            if key.startswith("LIUXIN_TORTURE_")
        },
    }
    print(
        f"{name}: {'PASS' if passed else 'FAIL'} ({result['seconds']:.1f}s); {log}",
        flush=True,
    )
    if not passed:
        # Whoever reads this in CI may not be able to fetch the log.
        lines = log.read_text(encoding="utf-8", errors="replace").splitlines()
        told = [line for line in lines if line.startswith(("E  ", "FAILED", "  | "))]
        print("\n".join(line[:400] for line in told[-60:]), flush=True)
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--scope",
        choices=("all", "contention", "metadata", "lifecycle", "crash", "sync", "gaps"),
        default="all",
    )
    parser.add_argument("--profile", choices=("smoke", "stress"), default="smoke")
    parser.add_argument(
        "--backend",
        choices=(*BACKENDS, "all"),
        default="SQLite",
        help="PostgreSQL, and so all, needs LIUXIN_TEST_POSTGRES_URL",
    )
    parser.add_argument(
        "--cache",
        choices=("none", "schema_backed", "database_backed", "numpy_vectorized", "all"),
        default="schema_backed",
    )
    parser.add_argument("--transport", choices=("local", "http", "all"), default="all")
    parser.add_argument(
        "--topology", choices=("shared", "independent", "all"), default="all"
    )
    parser.add_argument("--seeds", type=int, nargs="+", default=[0])
    parser.add_argument("--clients", type=positive)
    parser.add_argument("--rounds", type=positive)
    parser.add_argument(
        "--timeout",
        type=positive,
        default=300,
        help="hard seconds per child, including fixture setup",
    )
    parser.add_argument(
        "--readers",
        action="store_true",
        help="let reader processes answer what they can, in contention and metadata",
    )
    parser.add_argument("--artifacts", type=Path, required=True)
    args = parser.parse_args()
    clients = args.clients or (4 if args.profile == "smoke" else 12)
    rounds = args.rounds or (3 if args.profile == "smoke" else 25)
    if clients < 2:
        parser.error("contention requires at least two clients")
    if (
        args.backend in ("PostgreSQL", "all")
        and args.scope != "lifecycle"
        and not os.environ.get("LIUXIN_TEST_POSTGRES_URL")
    ):
        parser.error("this backend needs LIUXIN_TEST_POSTGRES_URL")
    artifacts = args.artifacts.resolve()
    # Refuse accidental overwriting of previous failure evidence.
    artifacts.mkdir(parents=True, exist_ok=False)
    sources = {}
    for directory in (
        "src/LiuXin_alpha/core",
        "src/LiuXin_alpha/catalog",
        "src/LiuXin_alpha/caches",
        "src/LiuXin_alpha/databases",
        "src/LiuXin_alpha/jobs",
        "src/LiuXin_alpha/storage",
        "tests/core",
        "tests/support",
    ):
        for path in sorted((ROOT / directory).rglob("*.py")):
            sources[str(path.relative_to(ROOT))] = hashlib.sha256(
                path.read_bytes()
            ).hexdigest()
    sources[str(Path(__file__).relative_to(ROOT))] = hashlib.sha256(
        Path(__file__).read_bytes()
    ).hexdigest()
    (artifacts / "sources.json").write_text(json.dumps(sources, indent=2) + "\n")
    report = {
        "python": sys.version,
        "platform": platform.platform(),
        "profile": args.profile,
        "scope": args.scope,
        "clients": clients,
        "rounds": rounds,
        "readers": args.readers,
        "cells": [],
    }
    environment = {
        **os.environ,
        "PYTHONDONTWRITEBYTECODE": "1",
        "PYTHONUNBUFFERED": "1",
        "LIUXIN_CORE_TORTURE": "1",
        "LIUXIN_TORTURE_CLIENTS": str(clients),
        "LIUXIN_TORTURE_ROUNDS": str(rounds),
        "LIUXIN_TORTURE_READERS": "1" if args.readers else "0",
    }

    def choices(selected, values):
        return values if selected == "all" else (selected,)

    def record(name, paths, env):
        report["cells"].append(run_cell(name, paths, env, artifacts, args.timeout))
        (artifacts / "report.json").write_text(json.dumps(report, indent=2) + "\n")

    matrix = itertools.product(
        choices(args.backend, BACKENDS),
        choices(
            args.cache, ("none", "schema_backed", "database_backed", "numpy_vectorized")
        ),
        choices(args.transport, ("local", "http")),
        choices(args.topology, ("shared", "independent")),
        args.seeds,
    )
    for backend, cache, transport, topology, seed in (
        matrix if args.scope in ("all", "contention") else ()
    ):
        env = {
            **environment,
            "LIUXIN_TORTURE_BACKEND": backend,
            "LIUXIN_TORTURE_CACHE": cache,
            "LIUXIN_TORTURE_TRANSPORT": transport,
            "LIUXIN_TORTURE_TOPOLOGY": topology,
            "LIUXIN_TORTURE_SEED": str(seed),
        }
        record(
            f"{backend}-{cache}-{transport}-{topology}-seed{seed}",
            ["tests/core/test_concurrency_torture.py"],
            env,
        )
    # Every client shares the one owner, so topologies would only repeat these.
    races = itertools.product(
        choices(args.backend, BACKENDS),
        choices(args.cache, ("none", "schema_backed", "numpy_vectorized")),
        choices(args.transport, ("local", "http")),
        args.seeds,
    )
    for backend, cache, transport, seed in (
        races if args.scope in ("all", "metadata") else ()
    ):
        env = {
            **environment,
            "LIUXIN_TORTURE_BACKEND": backend,
            "LIUXIN_TORTURE_CACHE": cache,
            "LIUXIN_TORTURE_TRANSPORT": transport,
            "LIUXIN_TORTURE_SEED": str(seed),
        }
        record(
            f"metadata-{backend}-{cache}-{transport}-seed{seed}",
            ["tests/core/test_metadata_races.py"],
            env,
        )
    # Existing deterministic interleavings complement the new catalogue storms.
    if args.scope in ("all", "lifecycle"):
        record(
            "lifecycle-and-jobs",
            [
                "tests/core/test_shared_core_progress.py",
                "tests/core/test_job_wait_dispatch.py",
                "tests/core/test_durable_storage_audit.py",
                "tests/core/test_service_lifecycle_boundaries.py",
                "tests/core/test_event_delivery.py",
                "tests/core/test_resource_bounds.py",
            ],
            environment,
        )
    # The first two kill real owning processes, and the third interferes with every kind
    # of job. None shares a catalogue.
    separate = {
        "crash": "tests/core/test_core_crash_recovery.py",
        "sync": "tests/core/test_store_sync_crash_recovery.py",
        "gaps": "tests/core/test_gap_torture.py",
    }
    for (scope, path), backend, seed in itertools.product(
        separate.items(), choices(args.backend, BACKENDS), args.seeds
    ):
        if args.scope not in ("all", scope):
            continue
        env = {
            **environment,
            "LIUXIN_TORTURE_BACKEND": backend,
            "LIUXIN_TORTURE_SEED": str(seed),
        }
        record(f"{scope}-{backend}-seed{seed}", [path], env)
    if args.scope in ("all", "crash") and args.backend in ("PostgreSQL", "all"):
        # No other job gives Core's live PostgreSQL tests a server.
        record(
            "postgres-live",
            sorted(
                str(path.relative_to(ROOT))
                for path in (ROOT / "tests/core").glob("test_*_postgres_live.py")
            ),
            environment,
        )
    return 0 if all(cell["passed"] for cell in report["cells"]) else 1


if __name__ == "__main__":
    raise SystemExit(main())

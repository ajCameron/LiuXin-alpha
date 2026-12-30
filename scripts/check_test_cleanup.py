"""Verify a finished CI lane left no owned scratch or recorded live workers."""

from __future__ import annotations

import json

from liuxin_testing import inventory
from liuxin_testing.ownership import alive, read_json, root_path


def main() -> int:
    root = root_path()
    runs = inventory(root)
    problems = []
    workers = 0
    live_workers = 0
    for run in runs:
        if run["state"] != "complete" or run["scratch_bytes"]:
            problems.append(f"Run {run['id']} is not clean: {run['state']}")
        for error in run.get("gate_errors", []):
            problems.append(f"Run {run['id']} reported a cleanup error: {error}")
        evidence = root / "evidence" / run["id"]
        paths = set(evidence.glob("worker-*.json"))
        paths.update(evidence / name for name in run.get("workers", []))
        for path in sorted(paths):
            workers += 1
            worker = read_json(path)  # Missing or unreadable evidence must fail.
            if not worker.get("disposed"):
                problems.append(f"Worker {path.name} was not disposed")
            owners = [worker["guard"], *worker.get("members", [])]
            active = sum(alive(owner) for owner in owners)
            live_workers += active
            if active:
                problems.append(f"Worker {path.name} still has live processes")
    if not runs:
        problems.append("No run evidence exists for this lane")
    print(
        json.dumps(
            {
                "runs": len(runs),
                "workers": workers,
                "scratch_bytes": sum(run["scratch_bytes"] for run in runs),
                "live_recorded_processes": live_workers,
                "problems": problems,
            },
            indent=2,
        )
    )
    return int(bool(problems))


if __name__ == "__main__":
    raise SystemExit(main())

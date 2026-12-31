"""Time everything a person does in LiuXin, on libraries of up to a million books.

It builds one artificial library for each size, each from the one before, and keeps them for
the next time. For each size it opens Core on a copy, in a process of its own, then opens,
browses, searches, edits and imports as people do. The table puts the sizes side by side, so
that a cost which grows with the library stands out. A task which fails or is
over its limit at one size is left out of the larger ones, where it could take hours.

A million books need about 25 GB of disk and about half an hour.

Example:
    python scripts/profile_large_library.py /data/profile
    python scripts/profile_large_library.py /data/profile --books 1000,10000 --repeat 5
    python scripts/profile_large_library.py /data/profile --only search,open --profile
    python scripts/profile_large_library.py /data/profile --compare before.json --check
"""

from __future__ import annotations

import argparse
import json
import os
import platform
import random
import shutil
import sqlite3
import statistics
import subprocess
import sys
import time
from collections.abc import Callable, Iterator
from contextlib import closing, nullcontext, redirect_stderr, redirect_stdout
from dataclasses import dataclass
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parent))
import build_large_library
import run_end_to_end as end_to_end

SIZES = "10000,100000,1000000"
say = end_to_end.say


@dataclass(frozen=True)
class Task:
    """One thing people do, and the longest it should take them at any size."""

    name: str
    group: str
    limit_s: float
    run: Callable[[Bench], Iterator[Callable[[], Any]]]


TASKS: list[Task] = []


def task(name: str, *, limit_s: float) -> Any:
    """Add a task. It yields one call for each time it is to be timed."""

    def add(function: Callable[[Bench], Iterator[Callable[[], Any]]]) -> Any:
        TASKS.append(Task(name, function.__name__.split("_")[0], limit_s, function))
        return function

    return add


class Bench:
    """Hold the one Core, its catalogue, and a repeatable choice of books to ask about."""

    def __init__(self, options: argparse.Namespace, work: Path) -> None:
        self.options = options
        self.run = end_to_end.Run(options, work)
        # The library was made from books of its own seed, and these must be new to it.
        self.run.books = end_to_end.Books(options.books, options.kib, options.seed + 1)
        self.pick = random.Random(options.seed)
        self.catalogue = work / "library.sqlite"
        self.facts: dict[str, Any] = {}

    def ask(self, name: str, **payload: Any) -> Any:
        """Send one query, as any client does."""
        return self.run.core.query(name, payload)

    def times(self) -> range:
        """Count how often to repeat a task."""
        return range(self.options.repeat)

    def sql(self, statement: str, *values: Any) -> list[Any]:
        """Read the catalogue directly, to choose what to ask Core about."""
        with closing(sqlite3.connect(self.catalogue)) as database:
            return database.execute(statement, values).fetchall()

    def count(self, table: str) -> int:
        """Count a table's rows."""
        return int(self.sql(f"SELECT count(*) FROM {table} WHERE {table[:-1]}_id > 0")[0][0])

    def works(self) -> Iterator[tuple[int, str]]:
        """Choose Works from anywhere in the library, with their titles."""
        [(last,)] = self.sql("SELECT max(work_id) FROM works")
        for _ in self.times():
            yield self.sql(
                "SELECT work_id, work_title FROM works WHERE work_id >= ?"
                " AND work_title IS NOT NULL ORDER BY work_id LIMIT 1",
                self.pick.randint(1, last),
            )[0]


# --- what people do ----------------------------------------------------------------------


@task("open the library", limit_s=20)
def open_library(bench: Bench) -> Iterator[Callable[[], Any]]:
    yield bench.run.open


@task("search: the first", limit_s=60)
def search_first(bench: Bench) -> Iterator[Callable[[], Any]]:
    yield lambda: bench.ask("metadata.search", query="river")


@task("search: a common word", limit_s=2)
def search_common(bench: Bench) -> Iterator[Callable[[], Any]]:
    for word in bench.pick.sample(end_to_end.WORDS, len(bench.times())):
        yield lambda word=word: bench.ask("metadata.search", query=word)


@task("search: a rare word", limit_s=2)
def search_rare(bench: Bench) -> Iterator[Callable[[], Any]]:
    for _, title in bench.works():
        word = title.split()[-1]
        yield lambda word=word: bench.ask("metadata.search", query=word)


@task("search: two words", limit_s=2)
def search_two(bench: Bench) -> Iterator[Callable[[], Any]]:
    for _, title in bench.works():
        words = " ".join(title.split()[:2])
        yield lambda words=words: bench.ask("metadata.search", query=words)


@task("search: an author", limit_s=2)
def search_author(bench: Bench) -> Iterator[Callable[[], Any]]:
    [(last,)] = bench.sql("SELECT max(agent_id) FROM agents")
    for _ in bench.times():
        [(name,)] = bench.sql(
            "SELECT agent_canonical_name FROM agents WHERE agent_id >= ? LIMIT 1",
            bench.pick.randint(1, last),
        )
        query = f'author:"{name}"'
        yield lambda query=query: bench.ask("metadata.search", query=query)


@task("search: a tag", limit_s=2)
def search_tag(bench: Bench) -> Iterator[Callable[[], Any]]:
    for place in bench.times():
        tag = end_to_end.TAGS[place % len(end_to_end.TAGS)]
        yield lambda tag=tag: bench.ask("metadata.search", query=f"tag:{tag}")


@task("browse: the first page", limit_s=0.5)
def browse_first(bench: Bench) -> Iterator[Callable[[], Any]]:
    for _ in bench.times():
        yield lambda: bench.ask("browse.works", limit=50)


@task("browse: the last page", limit_s=2)
def browse_last(bench: Bench) -> Iterator[Callable[[], Any]]:
    offset = max(0, bench.count("works") - 50)
    for _ in bench.times():
        yield lambda: bench.ask("browse.works", limit=50, offset=offset)


@task("browse: the newest", limit_s=0.5)
def browse_newest(bench: Bench) -> Iterator[Callable[[], Any]]:
    for _ in bench.times():
        yield lambda: bench.ask("browse.works", limit=50, sort="recent")


@task("browse: works with a tag", limit_s=2)
def browse_tag(bench: Bench) -> Iterator[Callable[[], Any]]:
    tags = bench.sql("SELECT tag_id FROM tags WHERE tag_id > 0 ORDER BY tag_id")
    for place in bench.times():
        tag = tags[place % len(tags)][0]
        yield lambda tag=tag: bench.ask(
            "browse.works", category="tags", category_id=tag, limit=50
        )


@task("browse: authors", limit_s=0.5)
def browse_authors(bench: Bench) -> Iterator[Callable[[], Any]]:
    for _ in bench.times():
        yield lambda: bench.ask("browse.category.items", category="authors", limit=50)


@task("browse: tags and their sizes", limit_s=2)
def browse_tags(bench: Bench) -> Iterator[Callable[[], Any]]:
    for _ in bench.times():
        yield lambda: bench.ask("browse.category.items", category="tags", limit=50)


@task("browse: all categories", limit_s=2)
def browse_categories(bench: Bench) -> Iterator[Callable[[], Any]]:
    for _ in bench.times():
        yield lambda: bench.ask("browse.categories")


@task("book: open it", limit_s=0.2)
def book_open(bench: Bench) -> Iterator[Callable[[], Any]]:
    for work, _ in bench.works():
        yield lambda work=work: bench.ask("browse.work", work_id=work)


@task("book: find its cover", limit_s=0.2)
def book_cover(bench: Bench) -> Iterator[Callable[[], Any]]:
    for work, _ in bench.works():
        yield lambda work=work: bench.ask("acquisition.cover", work_id=work)


@task("book: export its metadata", limit_s=0.5)
def book_export(bench: Bench) -> Iterator[Callable[[], Any]]:
    for work, _ in bench.works():
        [item] = bench.ask("browse.work", work_id=work)["item_ids"][:1]
        yield lambda item=item: bench.ask("metadata.opf.export", item_id=item)


@task("book: change its title", limit_s=0.5)
def book_edit(bench: Bench) -> Iterator[Callable[[], Any]]:
    for work, title in bench.works():
        payload = {"entity_id": work, "data": {"title": f"{title} again"}}
        yield lambda payload=payload: bench.run.core.command("metadata.update", payload)


@task("search: after a change", limit_s=2)
def search_changed(bench: Bench) -> Iterator[Callable[[], Any]]:
    for _ in bench.times():
        yield lambda: bench.ask("metadata.search", query="again")


@task("files: the first page", limit_s=0.5)
def files_first(bench: Bench) -> Iterator[Callable[[], Any]]:
    for _ in bench.times():
        yield lambda: bench.ask("storage.files.list", limit=100)


@task("files: the state of every Store", limit_s=5)
def files_status(bench: Bench) -> Iterator[Callable[[], Any]]:
    yield lambda: bench.ask("storage.status")


@task("import: scan the new books", limit_s=120)
def import_scan(bench: Bench) -> Iterator[Callable[[], Any]]:
    run = bench.run
    end_to_end.build(run)
    before = bench.count("digital_assets")
    yield lambda: end_to_end._sync(
        run,
        "local",
        str(run.originals),
        "Originals",
        "on_disk_existing_unmanaged_drive",
    )
    added = bench.count("digital_assets") - before
    end_to_end.check(added == run.readable, f"{added} files of {run.readable} arrived")


@task("import: plan them", limit_s=60)
def import_plan(bench: Bench) -> Iterator[Callable[[], Any]]:
    # The new books' covers need somewhere to go, since the books' folder is read-only.
    pictures = bench.run.work / "pictures"
    pictures.mkdir()
    with bench.run.alone() as library:
        library.storage.add_store("Pictures", "filesystem", pictures)
    bench.run.core.command(
        "preferences.set", {"key": "cover_store", "value": "Pictures"}
    )
    [(store,)] = bench.sql("SELECT store_id FROM stores WHERE store_name = 'Originals'")

    def plan() -> None:
        bench.facts["plan"] = bench.run.job(
            "ingest.metadata.plan", {"store_id": store, "progress_output": False}
        )

    yield plan


@task("import: add them", limit_s=120)
def import_apply(bench: Bench) -> Iterator[Callable[[], Any]]:
    before = bench.count("works")
    report: dict[str, Any] = {}
    yield lambda: report.update(
        bench.run.job(
            "ingest.metadata.apply.start",
            {"plan_path": bench.facts["plan"]["report_path"]},
        )
    )
    summary = report["summary"]
    added = bench.count("works") - before
    end_to_end.check(added == summary["works_created"] > 0, summary)
    end_to_end.check(summary["covers_saved"] > 0, summary)


@task("close and open again", limit_s=20)
def open_again(bench: Bench) -> Iterator[Callable[[], Any]]:
    bench.run.close()
    yield bench.run.open


# --- measuring ---------------------------------------------------------------------------


def _memory_mib() -> float | None:
    """Say how much memory this process uses now."""
    try:
        import psutil
    except ImportError:
        status = Path("/proc/self/status")
        if not status.exists():
            return None
        [line] = [
            line for line in status.read_text().splitlines() if line.startswith("VmRSS")
        ]
        return round(int(line.split()[1]) / 1024)
    return round(psutil.Process().memory_info().rss / 1024**2)


def time_task(bench: Bench, chosen: Task) -> dict[str, Any]:
    """Time one task, while somebody else browses if it is an import."""
    entry: dict[str, Any] = {"task": chosen.name, "limit_s": chosen.limit_s}
    waits: list[float] = []
    reader = None
    if chosen.group == "import":
        reader = end_to_end.Reader(lambda: bench.run.core)
        reader.start()
    sampler = end_to_end.Sampler() if bench.options.profile else None
    try:
        with sampler or nullcontext():
            for call in chosen.run(bench):
                started = time.perf_counter()
                call()
                waits.append(time.perf_counter() - started)
    except Exception as error:
        entry["error"] = f"{type(error).__name__}: {error}"[:1500]
    if reader is not None:
        reader.stop()
        entry["others_waited_s"] = round(max(reader.waits, default=0), 3)
        if reader.errors:
            entry.setdefault("error", f"a reader was refused: {reader.errors[0]}")
    if waits:
        entry["median_s"] = round(statistics.median(waits), 4)
        entry["longest_s"] = round(max(waits), 4)
    entry["memory_mib"] = _memory_mib()
    if sampler is not None:
        name = "".join(char if char.isalnum() else "-" for char in chosen.name)
        sampler.write(bench.options.report.with_suffix("") / f"{name}.txt")
    return entry


def measure(options: argparse.Namespace) -> int:
    """Time every task on one library. This runs in a process of its own."""
    work = options.measure
    for name in ("LIUXIN_HOME", "LIUXIN_CONFIG_DIR", "LIUXIN_CACHE_DIR"):
        os.environ[name] = str(work / "home")
    # Nothing here may wait for ever: say where every thread is, and stop.
    import faulthandler

    log = (work / "output.txt").open("w", encoding="utf-8", errors="replace")
    faulthandler.dump_traceback_later(options.job_timeout, exit=True, file=log)
    if options.profile:
        options.report.with_suffix("").mkdir(exist_ok=True)
    entries = []
    with log, redirect_stdout(log), redirect_stderr(log):
        bench = Bench(options, work)
        for chosen in TASKS:
            if chosen.group not in options.groups and chosen.group != "open":
                continue
            if chosen.name in options.left_out:
                say(f"  {chosen.name:34} left out: see the smaller library")
                continue
            # A task can end the whole process, by using all the memory there is.
            ended = {
                "task": chosen.name,
                "limit_s": chosen.limit_s,
                "memory_mib": _memory_mib(),
                "error": "it ended the process, perhaps for lack of memory",
            }
            options.report.write_text(json.dumps([*entries, ended], indent=2))
            entry = time_task(bench, chosen)
            entries.append(entry)
            say("  " + _line(entry))
            if bench.run.core is None:
                break
        bench.run.close()
    faulthandler.cancel_dump_traceback_later()
    options.report.write_text(json.dumps(entries, indent=2))
    return 0


def _line(entry: dict[str, Any]) -> str:
    """Describe one task's result in one line."""
    if "error" in entry:
        return f"{entry['task']:34} FAILED: {entry['error']}"
    line = f"{entry['task']:34} {_time(entry['median_s'])}"
    if entry["longest_s"] > entry["median_s"] * 1.5:
        line += f"  (longest {_time(entry['longest_s']).strip()})"
    if "others_waited_s" in entry:
        line += f"  others waited up to {_time(entry['others_waited_s']).strip()}"
    return f"{line}  {entry['memory_mib']} MiB"


def _time(seconds: float | None) -> str:
    """Write a time in the unit which suits it."""
    if seconds is None:
        return f"{'-':>8}"
    if seconds < 1:
        return f"{seconds * 1000:5.0f} ms"
    return f"{seconds:6.1f} s"


def make_library(work: Path, books: int, smaller: Path | None, seed: int) -> Path:
    """Build one size of library, unless an earlier run left it here."""
    path = work / f"library-{books}.sqlite"
    if path.exists():
        return path
    say(f"building {books:,} books")
    command = [
        sys.executable,
        str(Path(build_large_library.__file__)),
        str(path),
        "--books",
        str(books),
        "--seed",
        str(seed),
        *(() if smaller is None else ("--grow-from", str(smaller))),
    ]
    with (work / "build.txt").open("a", encoding="utf-8") as log:
        subprocess.run(command, check=True, stdout=log, stderr=log)
    return path


def measure_size(
    options: argparse.Namespace, library: Path, left_out: set[str]
) -> dict[str, Any]:
    """Time every task on a copy of one library, then delete the copy."""
    scratch = options.work / "now"
    if scratch.exists():
        shutil.rmtree(scratch)
    scratch.mkdir()
    shutil.copyfile(library, scratch / "library.sqlite")
    report = options.work / f"tasks-{library.stem}.json"
    report.unlink(missing_ok=True)
    command = [
        sys.executable,
        str(Path(__file__).resolve()),
        str(options.work),
        "--measure",
        str(scratch),
        "--report",
        str(report),
        "--repeat",
        str(options.repeat),
        "--new-books",
        str(options.new_books),
        "--seed",
        str(options.seed),
        "--only",
        ",".join(sorted(options.groups)),
        "--job-timeout",
        str(options.job_timeout),
        *(part for name in sorted(left_out) for part in ("--leave-out", name)),
        *(("--profile",) if options.profile else ()),
    ]
    ended = subprocess.run(command, check=False).returncode
    if ended:
        shutil.copyfile(scratch / "output.txt", options.work / "failed.txt")
        say(f"  Measuring stopped ({ended}); see {options.work}/failed.txt")
    if not report.exists():
        raise SystemExit("Nothing was measured")
    size = library.stat().st_size / 1024**2
    shutil.rmtree(scratch)
    return {"mib": round(size), "tasks": json.loads(report.read_text())}


# --- reporting ---------------------------------------------------------------------------


def table(results: dict[str, Any], before: dict[str, Any] | None) -> str:
    """Put the sizes side by side, with how the longest compares with its limit."""
    sizes = list(results)
    by_task: dict[str, dict[str, Any]] = {}
    for size in sizes:
        for entry in results[size]["tasks"]:
            by_task.setdefault(entry["task"], {})[size] = entry
    largest = sizes[-1]
    earlier = {
        entry["task"]: entry.get("median_s")
        for entry in (before or {}).get(largest, {}).get("tasks", ())
    }
    head = f"{'':34}" + "".join(f"{int(size):>12,}" for size in sizes)
    lines = [head + (f"{'before':>12}" if earlier else "")]
    for name, entries in by_task.items():
        cells = "".join(
            f"{_cell(entries.get(size)):>12}" for size in sizes
        )
        line = f"{name:34}{cells}"
        if earlier:
            line += f"{_time(earlier.get(name)):>12}"
        slow = [entry for entry in entries.values() if _too_slow(entry)]
        if slow:
            line += f"  over {_time(slow[0]['limit_s']).strip()}"
        lines.append(line)
    for label, key in (("others waited, at most", "others_waited_s"),):
        waits = [
            max((entry.get(key, 0) for entry in results[size]["tasks"]), default=0)
            for size in sizes
        ]
        lines.append(f"{label:34}" + "".join(f"{_time(wait):>12}" for wait in waits))
    memory = [
        max((entry["memory_mib"] or 0 for entry in results[size]["tasks"]), default=0)
        for size in sizes
    ]
    lines.append(f"{'most memory':34}" + "".join(f"{mib:>8.0f} MiB" for mib in memory))
    lines.append(
        f"{'catalogue':34}"
        + "".join(f"{results[size]['mib']:>8.0f} MiB" for size in sizes)
    )
    return "\n".join(lines)


def _cell(entry: dict[str, Any] | None) -> str:
    if entry is None:
        return "left out"
    return "failed" if "error" in entry else _time(entry.get("median_s"))


def _too_slow(entry: dict[str, Any]) -> bool:
    return bool(entry) and entry.get("median_s", 0) > entry["limit_s"]


def main() -> int:
    """Build what is missing, measure each size, and report."""
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument("work", type=Path, help="folder for libraries and reports")
    parser.add_argument("--books", dest="sizes", default=SIZES, help=f"default {SIZES}")
    parser.add_argument("--new-books", type=int, default=50, help="books to import")
    parser.add_argument("--repeat", type=int, default=10, help="times to do each task")
    parser.add_argument("--seed", type=int, default=1)
    groups = sorted({item.group for item in TASKS})
    parser.add_argument("--only", help=f"comma-separated, from {', '.join(groups)}")
    parser.add_argument("--profile", action="store_true", help="sample where time goes")
    parser.add_argument("--compare", type=Path, help="an earlier profile.json")
    parser.add_argument(
        "--check", action="store_true", help="fail when anything is over its limit"
    )
    parser.add_argument(
        "--excuse",
        action="append",
        default=[],
        metavar="TASK",
        help="a task which may fail or be too slow, until it is mended",
    )
    parser.add_argument("--job-timeout", type=float, default=7200.0)
    parser.add_argument("--measure", type=Path, help=argparse.SUPPRESS)
    parser.add_argument("--report", type=Path, help=argparse.SUPPRESS)
    parser.add_argument(
        "--leave-out", dest="left_out", action="append", default=[], help=argparse.SUPPRESS
    )
    options = parser.parse_args()
    options.groups = set((options.only or ",".join(groups)).split(","))
    if unknown := options.groups - set(groups):
        parser.error(f"no such tasks: {', '.join(sorted(unknown))}")
    if unknown := set(options.excuse) - {item.name for item in TASKS}:
        parser.error(f"no such task: {', '.join(sorted(unknown))}")
    # What importing new books needs from run_end_to_end.
    options.books, options.kib, options.library = options.new_books, 16, None
    options.books_with_metadata, options.readers = 10**9, "auto"
    if options.measure is not None:
        return measure(options)

    options.work.mkdir(parents=True, exist_ok=True)
    before = json.loads(options.compare.read_text()) if options.compare else {}
    results: dict[str, Any] = {}
    library, left_out = None, set(options.left_out)
    say(f"{platform.platform()}, Python {platform.python_version()}, {os.cpu_count()} CPUs")
    for books in sorted(int(size) for size in options.sizes.split(",")):
        library = make_library(options.work, books, library, options.seed)
        say(f"{books:,} books")
        found = results[str(books)] = measure_size(options, library, left_out)
        left_out |= {
            entry["task"]
            for entry in found["tasks"]
            if _too_slow(entry) or "error" in entry
        }
    report = {
        "platform": platform.platform(),
        "python": platform.python_version(),
        "cpus": os.cpu_count(),
        "new_books": options.new_books,
        "repeat": options.repeat,
        "sizes": results,
    }
    (options.work / "profile.json").write_text(json.dumps(report, indent=2))
    text = table(results, before.get("sizes"))
    (options.work / "profile.txt").write_text(text + "\n")
    say(f"\n{text}\n\nin {options.work / 'profile.json'}")
    entries = [
        entry
        for size in results.values()
        for entry in size["tasks"]
        if entry["task"] not in options.excuse
    ]
    if any("error" in entry for entry in entries):
        return 1
    return int(options.check and any(map(_too_slow, entries)))


if __name__ == "__main__":
    raise SystemExit(main())

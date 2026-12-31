"""Build a very large artificial catalogue, for profiling.

A few hundred books are imported through Core first. Then every row which those books left
behind is multiplied, with new identities, titles, authors, digests and paths. So the result
has the shape of a real import, with its Items, Assets and Replicas, and not only Works; yet
100,000 books take minutes rather than days.

The multiplied books have no files: use this to profile the catalogue, not to read books.

Example:
    python scripts/build_large_library.py /data/large.sqlite --books 100000
    python scripts/run_end_to_end.py --library /data/large.sqlite --books 200 --profile
"""

from __future__ import annotations

import argparse
import hashlib
import itertools
import json
import random
import re
import shutil
import sqlite3
import sys
import tempfile
import time
import uuid
from argparse import Namespace
from collections.abc import Callable, Iterator
from contextlib import closing
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parent))
import run_end_to_end as end_to_end

from LiuXin_alpha.databases.search_functions import register_search_functions

# Every table in which importing one more book adds rows. Whatever else they point at, such
# as languages, tags and Stores, is shared by all books.
GROWN = (
    "works",
    "expressions",
    "manifestations",
    "items",
    "digital_assets",
    "asset_replicas",
    "agents",
    "human_agents",
    "org_agents",
    "comments",
    "entity_identifiers",
    "expression_work_links",
    "expression_manifestation_links",
    "agent_work_links",
    "agent_manifestation_links",
    "comment_work_links",
    "tag_work_links",
    "digital_asset_item_links",
    "images",
    "image_work_links",
    "digital_asset_image_links",
    "storage_ingest_operations",
)
_DIGEST = re.compile(r'"value":"([0-9a-f]{64})"')
ENTITIES = {
    "work": "works",
    "expression": "expressions",
    "manifestation": "manifestations",
    "item": "items",
}


class Words:
    """Write titles and names in which few words are common and most are rare."""

    def __init__(self, seed: int, size: int = 20_000) -> None:
        self._pick = random.Random(seed)
        starts, middles = (
            "b br c d dr f g gr h k l m n p r s st t th v w".split(),
            "aeiou",
        )
        ends = "l ld m n nd r rn s st th x".split()
        made = dict.fromkeys(end_to_end.WORDS)
        while len(made) < size:
            pick = self._pick
            parts = [pick.choice(starts) + pick.choice(middles) for _ in range(2)]
            made["".join(parts[: pick.randint(1, 2)]) + pick.choice(ends)] = None
            if pick.random() < 0.5:
                made["".join(parts) + pick.choice(starts) + "a"] = None
        self._words = list(made)
        self._weights = list(
            itertools.accumulate(1 / (place + 5) for place in range(len(self._words)))
        )

    def some(self, least: int, most: int) -> str:
        """Return a few words, as a title or a sentence has them."""
        count = self._pick.randint(least, most)
        return " ".join(
            self._pick.choices(self._words, cum_weights=self._weights, k=count)
        ).capitalize()

    def name(self, number: int) -> str:
        """Return a person or publisher which no other number shares."""
        first = self._pick.choice(end_to_end.FIRST)
        return f"{first} {self.some(1, 1)} {number}"


class Table:
    """How to write one table's rows again for another round of books."""

    def __init__(self, database: sqlite3.Connection, name: str) -> None:
        self.name = name
        info = database.execute(f'PRAGMA table_info("{name}")').fetchall()
        self.columns = [row[1] for row in info]
        self.identity = next(row[1] for row in info if row[5])
        self.parents = {
            row[3]: row[2]
            for row in database.execute(f'PRAGMA foreign_key_list("{name}")')
        }
        self.rows = [
            dict(zip(self.columns, row, strict=True))
            # Rows numbered from zero down stand for "none", and belong to no book.
            for row in database.execute(
                f'SELECT * FROM "{name}" WHERE "{self.identity}" > 0'
            )
        ]
        self.step = max((row[self.identity] for row in self.rows), default=0)

    def insert(self) -> str:
        """Return the statement which adds one row."""
        marks = ", ".join("?" * len(self.columns))
        return f'INSERT INTO "{self.name}" VALUES ({marks})'


class Multiplier:
    """Write the seed's rows again, as other books."""

    def __init__(self, database: sqlite3.Connection, seed: int) -> None:
        self._database = database
        self.tables = {name: Table(database, name) for name in GROWN}
        self._words = Words(seed)
        self._change: dict[str, Callable[[dict[str, Any], int], None]] = {
            "works": self._work,
            "digital_assets": self._asset,
            "asset_replicas": self._replica,
            "agents": self._agent,
            "comments": self._comment,
            "entity_identifiers": self._identifier,
            "items": self._item,
            "images": self._image,
            "storage_ingest_operations": self._operation,
        }

    @property
    def books(self) -> int:
        """Count the books in one round."""
        return len(self.tables["works"].rows)

    def add(self, number: int) -> None:
        """Add one more round of books."""
        for table in self.tables.values():
            self._database.executemany(table.insert(), self._round(table, number))

    def _round(self, table: Table, number: int) -> Iterator[tuple[Any, ...]]:
        moves = {
            column: self.tables[parent].step * number
            for column, parent in table.parents.items()
            if parent in self.tables
        }
        moves[table.identity] = table.step * number
        shared = any(parent not in self.tables for parent in table.parents.values())
        if shared:  # A shared parent orders all of its books in one sequence.
            moves |= {
                column: table.step * number
                for column in table.columns
                if column.endswith("_priority")
            }
        change = self._change.get(table.name)
        for old in table.rows:
            row = dict(old)
            for column, move in moves.items():
                if row[column] is not None:
                    row[column] += move
            if change is not None:
                change(row, number)
            yield tuple(row.values())

    def _batch(self, number: int) -> int:
        """Tell this round's books from every other's, even when growing twice."""
        return self.tables["works"].step * number

    def _work(self, row: dict[str, Any], _: int) -> None:
        row["work_title"] = self._words.some(2, 6)

    def _agent(self, row: dict[str, Any], _: int) -> None:
        row["agent_canonical_name"] = self._words.name(row["agent_id"])

    def _comment(self, row: dict[str, Any], _: int) -> None:
        row["comment"] = ". ".join(self._words.some(6, 12) for _ in range(3))

    def _item(self, row: dict[str, Any], number: int) -> None:
        row["item_source_path"] = f"{self._batch(number)}/{row['item_source_path']}"

    def _identifier(self, row: dict[str, Any], number: int) -> None:
        kind = ENTITIES[row["entity_identifier_entity_type"]]
        row["entity_identifier_entity_id"] += self.tables[kind].step * number
        body = f"979{row['entity_identifier_id']:09}"
        digits = sum(
            int(digit) * (3 if place % 2 else 1) for place, digit in enumerate(body)
        )
        row["entity_identifier_value"] = body + str(-digits % 10)

    def _other_digest(self, digest: str, number: int) -> str:
        return hashlib.sha256(f"{self._batch(number)}:{digest}".encode()).hexdigest()

    def _asset(self, row: dict[str, Any], number: int) -> None:
        digest = row["digital_asset_hash_sha256"]
        fresh = self._other_digest(digest, number)
        identity = row["digital_asset_id"]
        before = identity - self.tables["digital_assets"].step * number
        row["digital_asset_hash_sha256"] = fresh
        row["digital_asset_scratch"] = (
            row["digital_asset_scratch"]
            .replace(digest, fresh)
            .replace(f'"digital_asset_id":{before},', f'"digital_asset_id":{identity},')
            .replace('"revision":"d-', f'"revision":"d-{number}-')
        )

    def _other_key(self, key: str, digest: str, number: int) -> str:
        """Say where another book's file is: under its own digest, or its own path."""
        fresh = self._other_digest(digest, number)
        if digest in key:
            return f"objects/sha256/{fresh[:2]}/{fresh}"
        return f"{self._batch(number)}/{key}"

    def _image(self, row: dict[str, Any], number: int) -> None:
        digest = row["image_hash_sha256"]
        row["image_storage_key"] = self._other_key(
            row["image_storage_key"], digest, number
        )
        row["image_hash_sha256"] = self._other_digest(digest, number)

    def _operation(self, row: dict[str, Any], number: int) -> None:
        """Say how another cover was stored, as saving it leaves behind."""
        prefix = "storage_ingest_operation_"
        operation = row[prefix + "uuid"]
        fresh = str(uuid.uuid5(uuid.UUID(operation), str(self._batch(number))))
        text = row[prefix + "scratch"].replace(operation, fresh)
        for name, table in (
            ("digital_asset_id", "digital_assets"),
            ("asset_replica_id", "asset_replicas"),
        ):
            new = row[prefix + name]
            if new is not None:
                old = new - self.tables[table].step * number
                stored = name.replace("asset_replica", "replica")
                text = text.replace(f'"{stored}":{old},', f'"{stored}":{new},')
        found = _DIGEST.search(text)
        if found is not None:
            digest = found[1]
            key = row[prefix + "storage_key"]
            if key is not None:
                row[prefix + "storage_key"] = self._other_key(key, digest, number)
                text = text.replace(
                    _quoted(key), _quoted(row[prefix + "storage_key"])
                )
            text = text.replace(digest, self._other_digest(digest, number))
        row[prefix + "uuid"], row[prefix + "scratch"] = fresh, text

    def _replica(self, row: dict[str, Any], number: int) -> None:
        key = row["asset_replica_storage_key"]
        # A file which nobody has read back has no observed digest, but is named by it.
        observed = row["asset_replica_observed_hash_sha256"]
        digest = observed or key.rpartition("/")[2]
        fresh = self._other_digest(digest, number)
        place = self._other_key(key, digest, number)
        asset, replica = row["asset_replica_digital_asset_id"], row["asset_replica_id"]
        old_asset = asset - self.tables["digital_assets"].step * number
        old_replica = replica - self.tables["asset_replicas"].step * number
        row["asset_replica_observed_hash_sha256"] = observed and fresh
        row["asset_replica_storage_key"] = place
        # The key goes first: it may hold the digest, or characters which JSON escapes.
        row["asset_replica_scratch"] = (
            row["asset_replica_scratch"]
            .replace(_quoted(key), _quoted(place), 1)
            .replace(digest, fresh)
            .replace(f'"digital_asset_id":{old_asset},', f'"digital_asset_id":{asset},')
            .replace(f'"replica_id":{old_replica},', f'"replica_id":{replica},')
            .replace('"revision":"d-', f'"revision":"d-{number}-')
        )


def _quoted(text: str) -> str:
    return json.dumps(text)


def build_seed(work: Path, books: int, seed: int) -> Path:
    """Import a small library through Core, as anybody would."""
    options = Namespace(
        books=books,
        kib=1,
        seed=seed,
        job_timeout=7200.0,
        books_with_metadata=10**9,
        library=None,
        readers="auto",
    )
    run = end_to_end.Run(options, work)
    for name in ("build", "create", "sync", "import-folder", "metadata"):
        end_to_end.STAGES[name](run)
    run.close()
    return work / "library.sqlite"


def grow(path: Path, books: int, seed: int, say: Callable[[str], None] = print) -> int:
    """Multiply an imported library in place until it holds at least so many books."""
    with closing(sqlite3.connect(path)) as database:
        register_search_functions(database)  # Some indexes are built with these.
        database.executescript(
            "PRAGMA foreign_keys=OFF; PRAGMA synchronous=OFF; PRAGMA cache_size=-400000;"
        )
        # Triggers would log and check each row, and indexes slow with size. Both are put
        # back exactly as they were, and everything is checked afterwards.
        kept = [
            row[0]
            for kind in ("index", "trigger")
            for row in database.execute(
                "SELECT sql FROM sqlite_master WHERE type=? AND sql IS NOT NULL",
                (kind,),
            )
        ]
        multiplier = Multiplier(database, seed)
        for kind, name in database.execute(
            "SELECT type, name FROM sqlite_master WHERE sql IS NOT NULL "
            "AND type IN ('index', 'trigger')"
        ).fetchall():
            database.execute(f'DROP {kind} "{name}"')
        rounds = -(-books // multiplier.books)
        started = time.monotonic()
        for number in range(1, rounds):
            multiplier.add(number)
            if number % 50 == 0:
                database.commit()
                done, seconds = number * multiplier.books, time.monotonic() - started
                say(f"{done:,} books in {seconds:.0f} s")
        database.commit()
        say("putting indexes and triggers back")
        for statement in kept:
            database.execute(statement)
        database.commit()
        # Their folders are gone; leave the plain names free for real Stores.
        database.execute(
            "UPDATE stores SET store_name = 'Artificial ' || store_name "
            "WHERE store_name NOT LIKE 'Artificial %'"
        )
        database.commit()
        broken = database.execute("PRAGMA foreign_key_check").fetchmany(5)
        if broken:
            raise SystemExit(f"Rows point at nothing: {broken}")
        count = database.execute("SELECT count(*) FROM works").fetchone()[0]
    return int(count)


def main() -> int:
    """Build the library which was asked for."""
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument("output", type=Path, help="a new SQLite catalogue")
    parser.add_argument("--books", type=int, default=100_000)
    parser.add_argument("--seed-books", type=int, default=200, help="really imported")
    parser.add_argument("--seed", type=int, default=1)
    parser.add_argument(
        "--grow-from",
        type=Path,
        help="multiply this catalogue, made by this script earlier, instead of importing",
    )
    options = parser.parse_args()
    if options.output.exists():
        parser.error(f"{options.output} already exists")
    options.output.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix="liuxin-large-") as scratch:
        if options.grow_from is not None:
            seed = Path(
                shutil.copyfile(options.grow_from, Path(scratch) / "seed.sqlite")
            )
        else:
            print(f"importing {options.seed_books} books", flush=True)
            seed = build_seed(Path(scratch), options.seed_books, options.seed)
        count = grow(seed, options.books, options.seed, lambda t: print(t, flush=True))
        shutil.move(seed, options.output)
    size = options.output.stat().st_size / 1024**2
    print(f"{count:,} books in {options.output}, {size:,.0f} MiB")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

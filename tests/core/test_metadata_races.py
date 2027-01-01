"""Race every kind of metadata edit; run through run_core_torture_tests.py.

Clients edit a few records at once, so nearly every edit meets another. What each was
told is then checked by running the same commands alone (tests/support/core_replay.py).
"""

import os
import random
import threading
from contextlib import ExitStack
from shutil import copyfile
from types import SimpleNamespace

import pytest

from LiuXin_alpha.core import CoreRuntime
from LiuXin_alpha.core.authorization import CoreTransportPolicy
from LiuXin_alpha.core.factory import create_core
from LiuXin_alpha.core.proxies.local import LocalCoreClient
from LiuXin_alpha.core.reader_process import reader_routes
from LiuXin_alpha.databases.database import Database
from tests.core.test_concurrency_torture import (
    BACKEND,
    CACHE,
    CLIENTS,
    READERS,
    ROUNDS,
    SEED,
    ask_for_reader,
    owned,
    race,
)
from tests.core.test_concurrency_torture import clients as clients
from tests.core.test_concurrency_torture import postgres_template as postgres_template
from tests.core.test_native_metadata_completion import node, ref, result, step
from tests.databases.caches.test_metadata_api import (
    metadata_template as metadata_template,
)
from tests.core.test_provider_promotion import REF, _provider
from tests.ingest.test_import_covers import EMMA, SUSAN
from tests.ingest.test_import_covers import Library as Shelves
from tests.support.core_crash import disposable_database
from tests.support.core_replay import Recorder, differences, outcome, replay, steady
from tests.support.embedded_metadata_books import epub_bytes

pytestmark = pytest.mark.skipif(
    os.environ.get("LIUXIN_CORE_TORTURE") != "1",
    reason="use scripts/run_core_torture_tests.py for process deadlines and evidence",
)
NAMES = ("Red", "Green", "Blue", "red", "Émile", "Violet")
# What may be refused when others have just changed something. Any other error is a bug.
EXPECTED = {
    None,
    "metadata_conflict",
    "row_not_found",
    "identity_conflict",
    "in_use",
    "handler_error:CatalogMutationError",
    "handler_error:CustomFieldError",
    "handler_error:HierarchyIntegrityError",
    "handler_error:ValueError",
    "handler_error:DatabaseIntegrityError",
}
TREES = ("genres", "subjects", "series")
FIELDS = (["works", "shelf"], ["works", "mood"])
LEVELS = ("work", "expression", "manifestation", "item")


@pytest.fixture
def grant():
    """Let HTTP clients use every kind of edit, custom fields and settings included."""
    return CoreTransportPolicy.trusted("torture-writer")


@pytest.fixture
def another(metadata_template, postgres_template, tmp_path):
    """Give the place of one more copy of the catalogue the clients started with."""
    with ExitStack() as stack:
        if postgres_template is None:
            path = tmp_path / "another.sqlite"
            copyfile(metadata_template, path)
            location = {"database_path": str(path)}
        else:
            _, private = stack.enter_context(disposable_database(*postgres_template))
            location = {"postgres_url": private, "schema": "library"}
        if READERS:  # So that both catalogues end with the same rows.
            ask_for_reader(location)
        yield location


@pytest.fixture
def alone(another, tmp_path):
    """Give a second Core, for one client at a time and without a reader."""
    if READERS:
        with owned(another, tmp_path / "alone.sqlite", cache="none") as core:
            core._catalogue_owner.readers = None
            yield core
        return
    with (
        Database(
            metadata=another,
            db_type=BACKEND,
            backup=False,
            repair_bootstrap_rows=False,
            enable_storage_manager=False,
            enable_maintenance=False,
        ) as database,
        CoreRuntime(
            library=SimpleNamespace(database=database), cache_type=None
        ) as core,
    ):
        yield core


@pytest.fixture
def workshop(another, tmp_path):
    """Give a Core with Stores, jobs and an online source, as the desktop app has."""
    with create_core(
        **({"database_metadata": another} if BACKEND == "PostgreSQL" else another),
        db_type=BACKEND,
        cache_type=None if CACHE == "none" else CACHE,
        enable_maintenance=False,
        durable_job_path=str(tmp_path / "jobs.sqlite"),
        providers=(_provider(),),
    ) as core:
        yield Shelves(core, tmp_path)


QUESTIONS = (
    ("metadata.search", {"limit": 1000}),
    ("metadata.search", {"query": "tag:Red"}),
    ("metadata.shared.list", {"kind": "tags"}),
    ("metadata.shared.list", {"kind": "agents"}),
    ("browse.works", {"limit": 100}),
    ("browse.category.items", {"category": "tags"}),
)


def assert_nothing_stale(runtime):
    """Ask Core everything, then ask a new one which has remembered nothing."""

    def answers(core):
        works = core.query("metadata.search", {"limit": 1000})["references"]
        questions = [
            *QUESTIONS,
            (
                "metadata.read_many",
                {"entity_ids": [work["entity_id"] for work in works]},
            ),
        ]
        return {
            f"{name} {payload}": steady(outcome(lambda: core.query(name, payload)))
            for name, payload in questions
        }

    remembered = answers(runtime)
    location = dict(runtime.database.metadata)
    runtime.shutdown()
    with (
        Database(
            metadata=location,
            db_type=BACKEND,
            backup=False,
            repair_bootstrap_rows=False,
            enable_storage_manager=False,
            enable_maintenance=False,
        ) as database,
        CoreRuntime(
            library=SimpleNamespace(database=database), cache_type=None
        ) as fresh,
    ):
        found = differences(remembered, answers(fresh))
        assert not found, "\n".join(found)


class World:
    """The records which clients know about, some of them deleted since."""

    def __init__(self):
        self.known = {}
        self.lock = threading.Lock()

    def add(self, kind, identity):
        with self.lock:
            self.known.setdefault(kind, []).append(identity)

    def pick(self, choice, kind):
        """Choose a record, usually one of the few which every client is editing."""
        with self.lock:
            known = self.known[kind]
            return choice.choice(known[:3] if choice.random() < 0.7 else known)


class Editor:
    """One client making random edits, of every kind which Core records."""

    def __init__(self, recorder, client, world, choice):
        self.recorder, self.client = recorder, client
        self.world, self.choice = world, choice
        self.pick = lambda kind: world.pick(choice, kind)

    def send(self, name, /, **payload):
        return self.recorder.command(self.client, name, payload)

    def ask(self, name, /, **payload):
        return self.recorder.query(self.client, name, payload)

    def made(self, kind, sent):
        if sent.code is None and isinstance(sent.answer["result"], int):
            self.world.add(kind, sent.answer["result"])

    def name(self):
        return self.choice.choice(NAMES)

    def token(self, level, identity):
        """Half the time, read a Work first and refuse to overwrite a newer edit."""
        if self.choice.random() < 0.5:
            return {}
        seen = self.ask("metadata.read_for_edit", level=level, entity_id=identity)
        return {"expected_revision": seen.answer["revision"]} if seen.answer else {}

    def edit_title(self):
        work = self.pick("work")
        self.send(
            "metadata.update",
            entity_id=work,
            data={"title": self.name()},
            **self.token("work", work),
        )

    def edit_level(self):
        level, field = self.choice.choice(
            (
                ("expression", "label"),
                ("manifestation", "edition_statement"),
                ("item", "inventory_code"),
            )
        )
        identity = self.pick(level)
        self.send(
            "metadata.update",
            level=level,
            entity_id=identity,
            data={field: self.name()},
            **self.token(level, identity),
        )

    def make_stack(self):
        sent = self.send(
            "metadata.wemi.create_stack",
            work={"title": self.name()},
            expression={"label": "Made"},
            manifestation={"edition_statement": "Made"},
            items=[{"inventory_code": "Made"}],
        )
        if sent.code is None:
            made = sent.answer["result"]
            for level in LEVELS[:3]:
                self.world.add(level, made[f"{level}_id"])
            self.world.add("item", made["item_ids"][0])

    def drop_entity(self):
        level = self.choice.choice(LEVELS)
        identity = self.pick(level)
        self.send(
            "metadata.delete",
            level=level,
            entity_id=identity,
            **self.token(level, identity),
        )

    def relink(self):
        place = self.choice.randrange(3)
        self.send(
            f"metadata.wemi.{self.choice.choice(('link', 'unlink'))}",
            parent_level=LEVELS[place],
            parent_id=self.pick(LEVELS[place]),
            child_level=LEVELS[place + 1],
            child_id=self.pick(LEVELS[place + 1]),
        )

    def credit(self):
        work, agent = self.pick("work"), self.pick("agents")
        role = self.choice.choice(("aut", "edt"))
        how = self.choice.choice(("add", "remove", "set"))
        who = (
            {
                "agent_ids": self.choice.sample(
                    [agent, *self.world.known["agents"][:2]], 2
                )
            }
            if how == "set"
            else {"agent_id": agent}
        )
        self.send(
            f"metadata.credits.{how}",
            entity_id=work,
            role=role,
            **who,
            **self.token("work", work),
        )

    def tag(self):
        work = self.pick("work")
        how = self.choice.choice(("text", "add", "remove", "set"))
        which = {
            "text": {"text": self.name()},
            "add": {"tag_id": self.pick("tags")},
            "remove": {"entity_id": self.pick("tags")},
            "set": {"entity_ids": sorted({self.pick("tags"), self.pick("tags")})},
        }[how]
        how = "add" if how == "text" else how
        self.send(
            f"metadata.memberships.tags.{how}",
            work_id=work,
            **which,
            **self.token("work", work),
        )

    def join_series(self):
        work, how = self.pick("work"), self.choice.choice(("add", "remove", "set"))
        series = self.pick("series")
        which = {"entity_ids": [series]} if how == "set" else {"entity_id": series}
        self.send(f"metadata.memberships.series.{how}", work_id=work, **which)

    def ensure(self):
        kind = self.choice.choice(("tags", "labels", *TREES))
        self.made(
            kind, self.send("metadata.shared.ensure", kind=kind, text=self.name())
        )

    def rename_shared(self):
        kind = self.choice.choice(("tags", "agents", *TREES))
        self.send(
            "metadata.shared.update",
            kind=kind,
            entity_id=self.pick(kind),
            data={"name": self.name()},
        )

    def drop_shared(self):
        kind = self.choice.choice(("tags", *TREES))
        detach = {} if kind == "tags" else {"detach": self.choice.random() < 0.5}
        self.send(
            "metadata.shared.delete", kind=kind, entity_id=self.pick(kind), **detach
        )

    def drop_agent(self):
        self.send(
            "metadata.shared.delete", kind="agents", entity_id=self.pick("agents")
        )

    def make_agent(self):
        self.made(
            "agents",
            self.send("metadata.agents.create_person", data={"name": self.name()}),
        )

    def grow_tree(self):
        kind = self.choice.choice(TREES)
        sent = self.send(
            "metadata.tree.ensure_path", kind=kind, names=self.choice.sample(NAMES, 2)
        )
        if sent.code is None:
            for identity in sent.answer["result"]:
                self.world.add(kind, identity)

    def move_branch(self):
        kind = self.choice.choice(TREES)
        parent = self.choice.choice((None, self.pick(kind)))
        self.send(
            "metadata.tree.move", kind=kind, entity_id=self.pick(kind), parent_id=parent
        )

    def reorder(self):
        kind = self.choice.choice(TREES)
        seen = self.ask("metadata.tree.roots", kind=kind)
        roots = [record["entity_id"] for record in seen.answer["records"]]
        self.choice.shuffle(roots)
        self.send("metadata.tree.reorder", kind=kind, parent_id=None, entity_ids=roots)

    def fell_branch(self):
        kind = self.choice.choice(TREES)
        self.send(
            "metadata.tree.delete_subtree",
            kind=kind,
            entity_id=self.pick(kind),
            detach=True,
        )

    def annotate(self):
        self.send(
            "metadata.text.add",
            kind=self.choice.choice(("notes", "comments", "synopses")),
            entity_id=self.pick("work"),
            text=self.name(),
        )

    def several(self):
        """Make a Work, credit it and tag it, or do none of that."""
        self.made(
            "nothing",
            self.send(
                "metadata.batch",
                operations=[
                    step("work", "metadata.create", data={"title": self.name()}),
                    step(
                        "tag", "metadata.shared.ensure", kind="tags", text=self.name()
                    ),
                    step(
                        "join",
                        "metadata.memberships.tags.add",
                        work_id=ref("work"),
                        tag_id=ref("tag"),
                    ),
                    step(
                        "credit",
                        "metadata.credits.add",
                        entity_id=ref("work"),
                        agent_id=self.pick("agents"),
                        role="aut",
                    ),
                ],
            ),
        )

    def older_routes(self):
        """The item-centred and Catalog routes, which are recorded but not atomic with it."""
        item, work = self.pick("item"), self.pick("work")
        name, payload = self.choice.choice(
            (
                (
                    "metadata.tags.replace",
                    {"item_id": item, "tags": [self.name(), "Older"], "kind": "liuxin"},
                ),
                (
                    "metadata.series.replace",
                    {"item_id": item, "series": [self.name()], "kind": "liuxin"},
                ),
                (
                    "metadata.genre.replace",
                    {"item_id": item, "genre": [self.name()], "kind": "liuxin"},
                ),
                (
                    "catalog.entity.update",
                    {
                        "repository": "works",
                        "entity_id": work,
                        "data": {"title": self.name()},
                    },
                ),
                (
                    "catalog.entity.match-or-create",
                    {"repository": "tags", "candidate": {"tag": self.name()}},
                ),
                (
                    "catalog.field.write-one",
                    {
                        "src_table": "works",
                        "dst_column": "tag",
                        "src_id": work,
                        "dst_value": self.name(),
                    },
                ),
                (
                    "catalog.agent.rename",
                    {"agent_id": self.pick("agents"), "name": self.name()},
                ),
                (
                    "catalog.identifiers.replace",
                    {
                        "level": "work",
                        "entity_id": work,
                        "identifiers": {"isbn": "9780141439518"},
                    },
                ),
            )
        )
        self.send(name, **payload)

    def merge(self):
        """Look at a merge, then do it if nothing it touches has changed since."""
        level = self.choice.choice(("work", "expression"))
        pair = {
            "level": level,
            "source_id": self.pick(level),
            "target_id": self.pick(level),
        }
        plan = self.send("catalog.metadata.merge", **pair, dry_run=True)
        if plan.code is None:
            self.send(
                "catalog.metadata.merge",
                **pair,
                dry_run=False,
                expected_state=plan.answer["state"],
            )

    def fill_field(self):
        """Set, rename or drop values of an administrator's fields, or retire a field."""
        field, owner = (
            self.choice.choice(FIELDS),
            {"table": "works", "id": self.pick("work")},
        )
        value = [self.name(), "Both"] if field == FIELDS[0] else self.name()
        how = self.choice.random()
        if how < 0.6:
            patch = {"owner": owner, "field": field, "value": value}
            if how < 0.3:
                seen = self.ask("custom-fields.native.definitions", attachment="works")
                known = [entry for entry in seen.answer if entry["label"] == field[1]]
                patch["expected_revision"] = known[0]["revision"] if known else 1
            other = {
                "owner": {**owner, "id": self.pick("work")},
                "field": field,
                "value": value,
            }
            self.send(
                "custom-fields.native.patch",
                patches=[patch, other][: self.choice.randint(1, 2)],
            )
        elif how < 0.97:
            seen = self.ask("custom-fields.native.inventory", field=field)
            for entry in (seen.answer or {"items": []})["items"][:1]:
                self.send(
                    "custom-fields.native.rename-value",
                    field=field,
                    value_id=entry["id"],
                    value=self.name(),
                )
        else:
            self.send("custom-fields.native.retire", field=FIELDS[1])

    def prefer(self):
        """Change a library preference, half the time only if nobody else has."""
        seen = self.ask("preferences.get", key="shelf-order", scope="library")
        self.send(
            "preferences.set",
            key="shelf-order",
            value=[self.name(), seen.answer],
            scope="library",
        )

    def look(self):
        """Read something which another client is probably changing."""
        work, kind = self.pick("work"), self.choice.choice(("tags", "agents", *TREES))
        name, payload = self.choice.choice(
            (
                ("metadata.search", {"query": f"work.title:{self.name()}"}),
                ("metadata.search", {"query": f"tag:{self.name()}"}),
                ("metadata.read_many", {"entity_ids": self.world.known["work"][:4]}),
                ("metadata.read_for_edit", {"entity_id": work}),
                ("metadata.credits.list", {"entity_id": work}),
                ("metadata.memberships.tags.list", {"work_id": work}),
                ("metadata.memberships.series.list", {"work_id": work}),
                ("metadata.shared.list", {"kind": kind}),
                ("metadata.shared.suggest", {"kind": "tags", "text": "re"}),
                ("metadata.tree.roots", {"kind": self.choice.choice(TREES)}),
                (
                    "metadata.tree.subtree",
                    {"kind": "genres", "entity_id": self.pick("genres")},
                ),
                (
                    "custom-fields.native.owner",
                    {"owner": {"table": "works", "id": work}},
                ),
                (
                    "custom-fields.native.inventory",
                    {"field": self.choice.choice(FIELDS)},
                ),
                ("catalog.agents.list", {"level": "work", "entity_id": work}),
                ("browse.work", {"work_id": work}),
                ("browse.works", {"limit": 50}),
                ("browse.category.items", {"category": "tags"}),
                ("catalog.graph.get", {"work_id": work}),
                (
                    "catalog.bundle.get",
                    {"level": "item", "entity_id": self.pick("item")},
                ),
            )
        )
        if READERS:  # They have nothing else to do, so give them more of this.
            for route, asked in (
                ("browse.work", {"work_id": work}),
                ("browse.works", {"limit": 50, "category": "newest"}),
                ("browse.category.items", {"category": "authors"}),
                ("metadata.search", {"query": self.name()}),
                ("metadata.search", {"limit": 1000}),
                ("metadata.read_many", {"entity_ids": self.world.known["work"][:4]}),
                ("catalog.bundle.get", {"level": "work", "entity_id": work}),
            ):
                self.ask(route, **asked)
        self.ask(name, **payload)

    ACTIONS = (
        edit_title,
        edit_title,
        edit_level,
        make_stack,
        drop_entity,
        relink,
        credit,
        credit,
        tag,
        tag,
        tag,
        join_series,
        ensure,
        ensure,
        rename_shared,
        drop_shared,
        drop_agent,
        make_agent,
        grow_tree,
        move_branch,
        reorder,
        fell_branch,
        annotate,
        several,
        older_routes,
        older_routes,
        merge,
        fill_field,
        fill_field,
        fill_field,
        prefer,
        look,
        look,
        look,
        look,
        look,
        look,
        look,
        look,
    )

    def run(self, count):
        for _ in range(count):
            self.choice.choice(self.ACTIONS)(self)


def begin(recorder, client, world):
    """Make the few records which every client then edits."""
    editor = Editor(recorder, client, world, random.Random(SEED))
    for _ in range(3):
        editor.make_stack()
        editor.make_agent()
    for kind in ("tags", *TREES):
        for name in NAMES[:3]:
            editor.made(
                kind, editor.send("metadata.shared.ensure", kind=kind, text=name)
            )
    for field, mode in zip(FIELDS, ("set", "scalar"), strict=True):
        editor.send(
            "custom-fields.native.create", attachment="works", label=field[1], mode=mode
        )


def test_any_mix_of_edits_is_as_if_made_one_at_a_time(clients, alone):
    """Each answer, refusal, read and stored row must fit one order of the commands."""
    actors, runtimes = clients
    recorder, world = Recorder(runtimes[0]), World()
    begin(recorder, actors[0], world)
    editors = [
        Editor(recorder, client, world, random.Random(SEED * 1000 + index + 1))
        for index, client in enumerate(actors)
    ]
    finished = threading.Semaphore(0)

    def edit(editor):
        try:
            editor.run(ROUNDS * 8)
        finally:
            finished.release()

    def forget():
        """Make Core read its cache afresh while others edit."""
        for _ in editors:
            finished.acquire()
            if CACHE != "none":
                assert (
                    recorder.command(
                        LocalCoreClient(runtimes[0]), "cache.reload", {}
                    ).code
                    is None
                )

    race(
        [*(lambda editor=editor: edit(editor) for editor in editors), forget], limit=900
    )
    refused = {sent.code for sent in recorder.sent.values()} - EXPECTED
    assert not refused, refused
    replay(recorder, alone, LocalCoreClient(alone))
    if READERS:
        # New custom fields change the tables, and so need new readers. Core answers
        # until those are ready.
        routes = reader_routes()
        asked = sum(seen.name in routes for seen in recorder.seen)
        lanes = runtimes[0].query("health")["readers"]
        answered = sum(lane["answered"] for lane in lanes.values())
        assert asked == answered + sum(lane["passed_on"] for lane in lanes.values())
        assert answered > asked / 2, lanes


def test_code_sharing_the_library_races_with_clients(clients):
    """The desktop app's own objects may be used beside Core, without its lock."""
    actors, runtimes = clients
    runtime, turns = runtimes[0], ROUNDS * 4
    works = [
        result(actors[0], "metadata.create", data={"title": "Shared"}) for _ in range(3)
    ]

    def client(index):
        choice = random.Random(SEED * 1000 + index)
        for turn in range(turns):
            work = choice.choice(works)
            result(
                actors[index],
                "metadata.memberships.tags.add",
                work_id=work,
                text=choice.choice(NAMES),
            )
            result(
                actors[index],
                "metadata.update",
                entity_id=work,
                data={"title": f"C{index}x{turn}"},
            )
            assert (
                None
                not in actors[index].query("metadata.read_many", {"entity_ids": works})[
                    "entities"
                ]
            )

    def neighbour(index):
        choice = random.Random(SEED * 2000 + index)
        catalog, metadata = runtime.services.catalog, runtime.services.metadata
        for turn in range(turns):
            work = choice.choice(works)
            catalog.works.create({"title": f"N{index}x{turn}"})
            catalog.tags.ensure({"name": choice.choice(NAMES)})
            metadata.works.update(work, {"title": f"M{index}x{turn}"})
            gone = metadata.works.create({"title": "Gone"}).result
            assert metadata.works.search(f"title:N{index}x{turn}").references
            metadata.works.delete(gone)
            assert (
                len(runtime.database.get_all_rows("works", iterator_return=False)) >= 3
            )

    pairs = range(max(1, CLIENTS // 2))
    race(
        [lambda i=i, who=who: who(i) for i in pairs for who in (client, neighbour)],
        limit=600,
    )
    found = actors[0].query("metadata.search", {})
    assert found["total_count"] == len(works) + len(pairs) * turns
    names = [row["tag"].casefold() for row in runtime.database.macros.get_rows("tags")]
    assert len(names) == len(set(names)), "a Tag was made twice"
    assert_nothing_stale(runtime)


def test_an_import_under_edits_adds_each_book_whole(workshop):
    """Editors rename, delete and tag what an import is adding, as it adds it."""
    core, count = workshop.core, ROUNDS * 5
    shelf = workshop.store("Shelf", writable=True)
    workshop.shelve(
        "Shelf",
        {
            f"Book{number}": epub_bytes(
                f"Book{number}",
                ["Ann Author", f"Author {number % 3}"],
                tags=["Red", NAMES[number % 5]],
                series="Green",
                cover=(EMMA, SUSAN)[number % 2],
            )
            for number in range(count)
        },
    )
    finished, dropped, refusals = threading.Event(), [], set()

    def add():
        try:
            return workshop.add_books(shelf)["summary"]
        finally:
            finished.set()

    def edit(index):
        choice = random.Random(SEED * 1000 + index)

        def send(name, **payload):
            answer, code, _ = outcome(lambda: core.command(name, payload))
            refusals.add(code)
            return answer if code is None else None

        while not finished.is_set():
            works = core.query("metadata.search", {"limit": 1000})["references"]
            for kind in ("tags", "agents", "series"):
                known = core.query("metadata.shared.list", {"kind": kind})["records"]
                for record in choice.sample(known, min(1, len(known))):
                    if not record["entity_id"]:
                        continue  # Kept for "no Series" and "no Agent".
                    if choice.random() < 0.5:
                        send(
                            "metadata.shared.update",
                            kind=kind,
                            entity_id=record["entity_id"],
                            data={"name": choice.choice(NAMES)},
                        )
                    else:
                        detach = {"detach": True} if kind == "series" else {}
                        send(
                            "metadata.shared.delete",
                            kind=kind,
                            entity_id=record["entity_id"],
                            **detach,
                        )
            for work in choice.sample(works, min(1, len(works))):
                identity = work["entity_id"]
                send(
                    "metadata.memberships.tags.add",
                    work_id=identity,
                    text=choice.choice(NAMES),
                )
                if choice.random() < 0.2:
                    # SQLite may since have given a deleted Work's number to another book.
                    seen = outcome(
                        lambda identity=identity: core.query(
                            "metadata.read_for_edit", {"entity_id": identity}
                        )
                    )[0]
                    if seen and send(
                        "metadata.delete",
                        entity_id=identity,
                        expected_revision=seen["revision"],
                    ):
                        dropped.append(seen["fields"]["title"])
            send(
                "preferences.set",
                key="cover_store",
                value=choice.choice(("book", "default")),
                scope="library",
            )

    summary = race(
        [add, *(lambda i=i: edit(i) for i in range(max(2, CLIENTS // 2)))], limit=600
    )[0]
    assert summary["outcomes"] == {"created": count}, summary
    assert refusals <= {
        None,
        "metadata_conflict",
        "row_not_found",
        "identity_conflict",
        "in_use",
    }, refusals
    titles = [row["work_title"] for row in core.database.macros.get_rows("works")]
    assert sorted([*titles, *dropped]) == sorted(
        f"Book{number}" for number in range(count)
    )
    # PostgreSQL catalogues have no tables for images yet.
    for title, covers in () if BACKEND == "PostgreSQL" else workshop.covers().items():
        assert covers == [("Shelf", (EMMA, SUSAN)[int(title[4:]) % 2])], title
    assert_nothing_stale(core)


def test_everyone_promoting_one_record_makes_one_work(workshop):
    """Each reads the source without the lock, then finds what the first one made."""
    core = workshop.core
    for _ in range(ROUNDS):
        answers = race(
            [lambda: core.command("providers.promote", {"ref": REF})] * CLIENTS
        )
        assert [answer["outcome"] for answer in answers].count("created") == 1
        assert len({answer["work_id"] for answer in answers}) == 1
        assert core.query("metadata.search", {})["total_count"] == 1
        # Removing it while others promote it leaves one whole Work, or none.
        race(
            [
                lambda: core.command(
                    "metadata.delete", {"entity_id": answers[0]["work_id"]}
                ),
                *[lambda: core.command("providers.promote", {"ref": REF})]
                * (CLIENTS - 1),
            ]
        )
        for work in core.query("metadata.search", {})["references"]:
            core.command("metadata.delete", {"entity_id": work["entity_id"]})
    assert_nothing_stale(core)

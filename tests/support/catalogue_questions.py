"""
Ask one small library everything which a reader process can answer.

``fill`` makes a library with something of each kind in it, and ``questions`` lists what to ask.
A test checks that every route which readers answer is among them, so a new one needs a question
here.

Example:
    >>> fill(core)  # doctest: +SKIP
    >>> for name, payload in questions(): core.query(name, payload)  # doctest: +SKIP
"""

from __future__ import annotations

from typing import Any

SHELF = ["works", "shelf"]
MOOD = ["works", "mood"]
CYCLE = ["works", "cycle"]

type Question = tuple[str, dict[str, Any]]


def fill(core: Any) -> None:
    """
    Make three Works with everything that hangs from them, through Core's own commands.

    The records get the numbers which ``questions`` uses, so this is for a new library.
    """

    def do(name: str, /, **payload: Any) -> Any:
        return core.command(name, payload)

    jane = do("metadata.agents.create_person", data={"name": "Jane Austen"})["result"]
    emma = do("metadata.agents.create_person", data={"name": "Emma Tennant"})["result"]
    for title, credited in (
        ("Emma", [jane]),
        ("Emma in Love", [emma, jane]),
        ("Persuasion", [jane]),
    ):
        made = do(
            "metadata.wemi.create_stack",
            work={"title": title},
            expression={"label": "English"},
            manifestation={"edition_statement": "First"},
            items=[{"inventory_code": title[:3].upper()}],
        )["result"]
        for agent in credited:
            do(
                "metadata.credits.add",
                entity_id=made["work_id"],
                agent_id=agent,
                role="aut",
            )
        for tag in ("Romance", title):
            do("metadata.memberships.tags.add", work_id=made["work_id"], text=tag)
    for kind in ("genres", "subjects", "series"):
        do("metadata.tree.ensure_path", kind=kind, names=["Fiction", "Regency"])
        do("metadata.tree.ensure_path", kind=kind, names=["Fiction", "Modern"])
    series = core.query("metadata.tree.roots", {"kind": "series"})["records"]
    do(
        "metadata.memberships.series.add",
        work_id=1,
        entity_id=series[-1]["entity_id"],
    )
    do("metadata.text.add", kind="notes", entity_id=1, text="Read twice.")
    do(
        "catalog.identifiers.replace",
        level="work",
        entity_id=1,
        identifiers={"isbn": "9780141439587"},
    )
    do(
        "custom-fields.native.create",
        attachment="works",
        label="shelf",
        name="Shelf",
        datatype="text",
        mode="list",
    )
    do(
        "custom-fields.native.create",
        attachment="works",
        label="mood",
        name="Mood",
        datatype="text",
    )
    do(
        "custom-fields.native.create",
        attachment="works",
        label="cycle",
        name="Cycle",
        datatype="series",
    )
    do(
        "custom-fields.native.patch",
        patches=[
            {
                "owner": {"table": "works", "id": 1},
                "field": SHELF,
                "value": ["Window", "Lent"],
            },
            {
                "owner": {"table": "works", "id": 2},
                "field": MOOD,
                "value": "Cheerful",
            },
            {
                "owner": {"table": "works", "id": 3},
                "field": CYCLE,
                "value": {"value": "Hampshire", "position": 2.0},
            },
        ],
    )


def questions() -> list[Question]:
    """List what to ask, with at least one question for every route."""
    work = {"level": "work", "entity_id": 1}
    owner = {"table": "works", "id": 1}
    asked: list[Question] = [
        ("browse.categories", {}),
        ("browse.category.items", {"category": "tags", "sort": "popularity"}),
        ("browse.category.items", {"category": "authors"}),
        ("browse.work", {"work_id": 2}),
        ("browse.works", {}),
        ("browse.works", {"text": "emma", "limit": 1, "offset": 1}),
        ("browse.works", {"category": "newest"}),
        ("catalog.agent.resolve", {"name": "Jane Austen"}),
        ("catalog.agents.list", work),
        ("catalog.annotations.list", {"item_id": 1}),
        ("catalog.bundle.get", work),
        ("catalog.entity.get", {"repository": "works", "entity_id": 1}),
        ("catalog.entity.list", {"repository": "tags"}),
        ("catalog.fields.get", {"key": "works.work_title"}),
        ("catalog.fields.list", {}),
        ("catalog.graph.get", {"work_id": 1}),
        ("catalog.hierarchy.list", {**work, "direction": "children"}),
        ("catalog.identifiers.list", work),
        ("catalog.identifiers.primary-values", work),
        ("catalog.inherited.tags", {"level": "item", "entity_id": 1}),
        ("catalog.item.summary", {"item_id": 1}),
        (
            "catalog.match",
            {"repository": "works", "candidate": {"title": "Emma"}},
        ),
        ("catalog.repair.receipt", {"receipt_id": "none"}),
        ("custom-fields.list", {}),
        ("custom-fields.native.audit", {}),
        ("custom-fields.native.definitions", {"attachment": "works"}),
        (
            "custom-fields.native.find",
            {
                "attachment": "works",
                "predicates": [{"field": MOOD, "operator": "eq", "value": "Cheerful"}],
            },
        ),
        ("custom-fields.native.inventory", {"field": SHELF}),
        ("custom-fields.native.next-series", {"field": CYCLE, "series": "Hampshire"}),
        ("custom-fields.native.owner", {"owner": owner}),
        (
            "custom-fields.native.plan",
            {"kind": "migration", "field": SHELF, "changes": {"name": "Shelves"}},
        ),
        ("custom-fields.native.usage", {"field": SHELF, "value": "Window"}),
        ("custom-fields.native.value", {"owner": owner, "field": SHELF}),
        (
            "custom-fields.native.values",
            {"owners": [owner, {**owner, "id": 2}], "fields": [SHELF, MOOD]},
        ),
        ("database.summary", {}),
        ("maintenance.duplicates.find", {"table": "works", "column": "work_title"}),
        ("metadata.credits.list", {"entity_id": 2}),
        ("metadata.get", {"item_id": 1}),
        ("metadata.memberships.series.list", {"work_id": 1}),
        ("metadata.memberships.tags.list", {"work_id": 1}),
        ("metadata.opf.export", {"item_id": 1, "default_lang": "eng"}),
        ("metadata.read_for_edit", {"entity_id": 1}),
        ("metadata.read_many", {"entity_ids": [3, 1]}),
        ("metadata.schema", {}),
        ("metadata.search", {}),
        ("metadata.search", {"query": "emma"}),
        ("metadata.search", {"query": "tag:Romance and not work.title:love"}),
        ("metadata.search.schema", {}),
        ("metadata.search.validate", {"query": "tag:Romance"}),
        (
            "metadata.shared.for_owner",
            {"kind": "notes", "entity_id": 1, "level": "work"},
        ),
        ("metadata.shared.list", {"kind": "tags"}),
        ("metadata.shared.lookup", {"kind": "tags", "fields": {"name": "Romance"}}),
        ("metadata.shared.read_for_edit", {"kind": "tags", "entity_id": 1}),
        ("metadata.shared.read_many", {"kind": "agents", "entity_ids": [1, 2]}),
        ("metadata.shared.suggest", {"kind": "tags", "text": "ro"}),
        ("metadata.tree.ancestors", {"kind": "genres", "entity_id": 2}),
        ("metadata.tree.children", {"kind": "genres", "entity_id": 1}),
        ("metadata.tree.roots", {"kind": "subjects"}),
        ("metadata.tree.subtree", {"kind": "genres", "entity_id": 1}),
        (
            "relations.list",
            {"table": "works", "row_id": 1, "related_table": "tags"},
        ),
        (
            "relations.list",
            {
                "table": "tags",
                "row_id": 1,
                "related_table": "works",
                "include_link_rows": True,
            },
        ),
        ("rows.get", {"table": "works", "row_id": 1}),
        (
            "rows.query",
            {
                "table": "works",
                "text": "emma",
                "text_fields": ["work_title"],
                "sort": [{"field": "work_title"}],
                "limit": 2,
            },
        ),
        ("schema.column", {"table": "works", "column": "work_title"}),
        ("schema.identities.audit", {}),
        ("schema.identities.list", {}),
        ("schema.identity.derive", _identity("Romance")),
        ("schema.identity.get", _identity()),
        ("schema.identity.resolve", _identity("Romance")),
        ("schema.link", {"table": "works", "related_table": "tags"}),
        ("schema.table", {"table": "works"}),
        ("schema.tables", {}),
        ("search.global", {"text": "emma"}),
        ("search.global", {"text": "emma", "tables": ["works", "tags"]}),
    ]
    asked += [
        (f"tree.{name}", {"table": "genres", "row_id": 1, **more})
        for name, more in (
            ("root", {}),
            ("children", {}),
            ("lineage", {}),
            ("walk", {}),
            ("search", {"row_ids": [2, 99]}),
        )
    ]
    return asked


def _identity(value: str | None = None) -> dict[str, Any]:
    """Name the column by which tags are told apart, and perhaps a tag."""
    column = {"table": "tags", "value_column": "tag"}
    return column if value is None else {**column, "value": value}

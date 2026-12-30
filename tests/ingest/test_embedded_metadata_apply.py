"""
Check the metadata ingest apply step: writing a reviewed plan, re-checking it, and its wiring.

The end-to-end tests build a real SQLite catalogue holding Frankenstein by Mary
Shelley and a Gothic tag, register a folder of small books, run the dry run,
optionally edit the plan, and apply it through the cache-aware metadata API, as
Core does.
"""

from __future__ import annotations

import contextlib
import io
import json
import sqlite3
import zipfile
from pathlib import Path
from typing import Any

import pytest

from LiuXin_alpha.core.commands import CoreCommand
from LiuXin_alpha.core.errors import CoreDispatchError
from LiuXin_alpha.core.library_services import LibraryServices
from LiuXin_alpha.core.program_services.ingest import ingest_metadata_apply
from LiuXin_alpha.ingest.embedded_metadata import (
    PlanError,
    RunLog,
    apply_plan,
    applying,
    load_plan,
    plan_store_metadata,
    write_plan,
)
from tests.support.embedded_metadata_books import epub_bytes, fb2_bytes

PROMETHEUS = "<p>A modern Prometheus.</p>"


def _open(database: str, *, create: bool = False) -> LibraryServices:
    """
    Open a catalogue the way Core does.

    Example:
        >>> _open("library.sqlite")  # doctest: +SKIP


    :param database: Catalogue path.
    :param create: Whether to create it.
    :return: Open LibraryServices.
    """
    return LibraryServices.open(
        database_path=database,
        db_type="SQLite",
        create=create,
        backup=False,
        storage_startup_on_add=False,
        enable_maintenance=False,
    )


def _catalogue(root: Path) -> str:
    """
    Create a catalogue holding Frankenstein and a Gothic tag, with a folder of books registered.

    The folder holds Frankenstein (two authors) as an EPUB and an FB2, The Last
    Man in a series, and a broken file.

    Example:
        >>> _catalogue(tmp_path)  # doctest: +SKIP


    :param root: Empty working folder.
    :return: Catalogue path.
    """
    shelf = root / "books" / "shelf"
    shelf.mkdir(parents=True)
    (shelf / "frankenstein.epub").write_bytes(
        epub_bytes(
            "Frankenstein",
            ["Mary Shelley", "Percy Shelley"],
            date="1818-01-01",
            publisher="Lackington",
            identifiers=[("ISBN", "978-0-306-40615-7")],
            tags=["Gothic", "Horror"],
            description=PROMETHEUS,
        )
    )
    (shelf / "frankenstein.fb2").write_bytes(
        fb2_bytes("Frankenstein", [("Mary", "Shelley"), ("Percy", "Shelley")])
    )
    (shelf / "last_man.epub").write_bytes(
        epub_bytes(
            "The Last Man",
            ["Mary Shelley"],
            tags=["Horror"],
            series="Shelley Novels",
            series_index=2,
        )
    )
    (shelf / "broken.epub").write_bytes(b"not a zip")
    database = str(root / "library.sqlite")
    with _open(database, create=True) as lifecycle:
        catalog = lifecycle.core_services.catalog
        created = catalog.mutations.writer.create_wemi_stack(
            work={"title": "Frankenstein"},
            expression={"label": "Text"},
            manifestation={"format_detail": "EPUB"},
            items=(),
        )
        person = catalog.agents.create_person({"name": "Mary Shelley"})
        catalog.agents.link_to_wemi(
            agent_id=person, level="work", entity_id=created.work_id, role="aut"
        )
        catalog.tags.create({"tag": "Gothic"})
        lifecycle.library.register_unmanaged_disk(
            disk_path=str(root / "books"),
            store_name="shelf",
            follow_symlinks=False,
            attach_store_links=True,
            refresh_storage_manager=False,
        )
    return database


def _plan(database: str, path: Path) -> dict[str, Any]:
    """
    Run the dry run over Store 1 and return the written plan.

    Example:
        >>> _plan("library.sqlite", tmp_path / "plan.json")  # doctest: +SKIP


    :param database: Catalogue path.
    :param path: Where to write the plan.
    :return: The plan as loaded back from disk.
    """
    with _open(database) as lifecycle:
        plan = plan_store_metadata(
            database=lifecycle.database,
            library=lifecycle.library,
            catalog=lifecycle.core_services.catalog,
            store_id=1,
        )
    write_plan(plan, path)
    return load_plan(path)


def _apply(database: str, plan: dict[str, Any], **options: Any) -> applying.ApplyReport:
    """
    Apply a plan through the cache-aware metadata API, as Core does.

    Example:
        >>> _apply("library.sqlite", plan)  # doctest: +SKIP


    :param database: Catalogue path.
    :param plan: Plan to apply.
    :param options: Extra apply_plan options.
    :return: The apply report.
    """
    with _open(database) as lifecycle:
        services = lifecycle.core_services
        return apply_plan(
            plan,
            metadata=services.metadata,
            catalog=services.catalog,
            database=lifecycle.database,
            storage=lifecycle.library.storage,
            **options,
        )


def _book(plan: dict[str, Any], title: str) -> dict[str, Any]:
    """
    Find a planned book by title.

    Example:
        >>> _book({"books": [{"title": "T"}]}, "T")
        {'title': 'T'}


    :param plan: Plan.
    :param title: Book title.
    :return: The planned book.
    """
    return next(book for book in plan["books"] if book["title"] == title)


def _count(database: str, sql: str) -> int:
    """
    Run a counting query.

    Example:
        >>> _count("library.sqlite", "SELECT COUNT(*) FROM works")  # doctest: +SKIP


    :param database: Catalogue path.
    :param sql: Query returning one number.
    :return: The number.
    """
    with contextlib.closing(sqlite3.connect(database)) as connection, connection:
        return int(connection.execute(sql).fetchone()[0])


def test_apply_writes_the_plan_and_keeps_the_cache_current(tmp_path: Path) -> None:
    """
    Applying creates Works, formats, credits, tags, identifiers and descriptions, and attaches the files.

    Example:
        python -m pytest -q tests/ingest/test_embedded_metadata_apply.py


    :param tmp_path: Pytest temporary folder.
    :return: None.
    """
    database = _catalogue(tmp_path)
    plan = _plan(database, tmp_path / "plan.json")
    _book(plan, "Frankenstein")["formats"][0]["notes"].append("date_may_be_partial")
    report = _apply(database, plan)

    summary = report.summary()
    assert summary["outcomes"] == {"created": 2}
    assert summary["manifestations_created"] == 3
    assert summary["files_attached"] == 3
    assert summary["names_created"] == {"agents": 2, "series": 1, "tags": 1}
    by_title = {book.title: book for book in report.books}
    frankenstein, last_man = by_title["Frankenstein"], by_title["The Last Man"]
    assert last_man.not_stored == ("series_position: 2",)
    # Only the broken file's Asset is left without an Item.
    assert (
        _count(
            database,
            "SELECT COUNT(*) FROM digital_assets WHERE digital_asset_id NOT IN"
            " (SELECT digital_asset_item_link_digital_asset_id FROM digital_asset_item_links)",
        )
        == 1
    )
    with contextlib.closing(sqlite3.connect(database)) as connection, connection:
        authors = [
            row[0]
            for row in connection.execute(
                "SELECT agent_canonical_name FROM agent_work_links JOIN agents"
                " ON agent_id = agent_work_link_agent_id WHERE agent_work_link_work_id = ?"
                " ORDER BY agent_work_link_priority DESC",
                (frankenstein.work_id,),
            )
        ]
        year, day = connection.execute(
            "SELECT manifestation_pub_year, manifestation_pub_date FROM manifestations WHERE manifestation_id = ?",
            (frankenstein.manifestation_ids[0],),
        ).fetchone()
    assert authors == ["Mary Shelley", "Percy Shelley"]
    assert (year, day) == (1818, None)
    assert (
        _count(
            database,
            "SELECT COUNT(*) FROM agents WHERE agent_canonical_name = 'Mary Shelley'",
        )
        == 1
    )
    assert _count(database, "SELECT COUNT(*) FROM tags WHERE tag = 'Horror'") == 1
    with _open(database) as lifecycle:
        services = lifecycle.core_services
        expression = services.catalog.repositories.manifestations.list_for_expression
        work = services.metadata.works.get(frankenstein.work_id)
        identifiers = services.metadata.identifiers.list_for_wemi(
            level="manifestation", entity_id=frankenstein.manifestation_ids[0]
        )
        comments = services.metadata.comments.list_for_wemi(
            level="work", entity_id=frankenstein.work_id
        )
        stack = services.catalog.repositories.expressions.list_for_work(
            frankenstein.work_id
        )
        formats = expression(stack[0]["expression_id"])
    assert work is not None
    assert "9780306406157" in json.dumps(
        [dict(item.fields) for item in identifiers], default=str
    ).replace("-", "")
    assert PROMETHEUS in json.dumps(
        [dict(item.fields) for item in comments], default=str
    )
    assert sorted(row["manifestation_format_detail"] for row in formats) == [
        "EPUB",
        "FB2",
    ]


def test_apply_reads_only_the_planned_files_replicas(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """
    Checking a planned file reads that Asset's Replicas, never every Replica in the catalogue.

    Example:
        python -m pytest -q tests/ingest/test_embedded_metadata_apply.py


    :param tmp_path: Pytest temporary folder.
    :param monkeypatch: Pytest fixture used to forbid the full Replica load.
    :return: None.
    """
    database = _catalogue(tmp_path)
    plan = _plan(database, tmp_path / "plan.json")

    def every_replica(*args: Any, **kwargs: Any) -> Any:
        """
        Fail if apply loads every Replica.

        Example:
            >>> every_replica()  # doctest: +SKIP


        :param args: Ignored.
        :param kwargs: Ignored.
        :return: Never returns.
        :raises AssertionError: Always.
        """
        raise AssertionError("apply loaded every Replica")

    with _open(database) as lifecycle:
        storage = lifecycle.library.storage
        # Opening the storage manager counts the Replicas once; applying must not read them all.
        monkeypatch.setattr(storage._replicas, "_load_all", every_replica)
        services = lifecycle.core_services
        report = apply_plan(
            plan,
            metadata=services.metadata,
            catalog=services.catalog,
            database=lifecycle.database,
            storage=storage,
        )
    assert report.summary()["outcomes"] == {"created": 2}


def test_apply_logs_each_book_as_its_transaction_finishes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """
    The run log has each book's result and write time; a run stopped part way keeps what it did.

    Example:
        python -m pytest -q tests/ingest/test_embedded_metadata_apply.py


    :param tmp_path: Pytest temporary folder.
    :param monkeypatch: Pytest fixture used to stop the run after its first book.
    :return: None.
    """
    database = _catalogue(tmp_path)
    plan = _plan(database, tmp_path / "plan.json")
    path = tmp_path / "apply.log.jsonl"
    real_apply = applying._BookWriter.apply
    calls: list[int] = []

    def stop_after_one(writer: Any, book: Any) -> Any:
        """
        Write the first book, then stop as Ctrl-C would.

        Example:
            >>> stop_after_one(writer, book)  # doctest: +SKIP


        :param writer: The book writer.
        :param book: Planned book.
        :return: The first book's result.
        :raises KeyboardInterrupt: On the second book.
        """
        calls.append(1)
        if len(calls) > 1:
            raise KeyboardInterrupt
        return real_apply(writer, book)

    monkeypatch.setattr(applying._BookWriter, "apply", stop_after_one)
    with RunLog(path) as log, pytest.raises(KeyboardInterrupt):
        _apply(database, plan, log=log)
    monkeypatch.undo()

    stopped = [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines()]
    assert [line["event"] for line in stopped] == ["apply_started", "book", "apply_stopped"]
    first = stopped[1]
    assert first["outcome"] == "created"
    assert first["seconds"] >= 0
    assert _count(database, "SELECT COUNT(*) FROM works") == 2
    assert first["work_id"] is not None

    # Running the plan again finishes the job and logs the rest.
    with RunLog(path) as log:
        report = _apply(database, plan, log=log)
    lines = [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines()]
    rerun = lines[len(stopped) :]
    books = [line for line in rerun if line["event"] == "book"]
    assert [line["outcome"] for line in books] == [
        book.outcome for book in report.books
    ]
    assert sorted(line["outcome"] for line in books) == ["created", "skipped"]
    assert rerun[-1]["event"] == "apply_finished"
    assert rerun[-1]["summary"] == report.summary()


def test_apply_skips_books_marked_skip_or_whose_files_changed(tmp_path: Path) -> None:
    """
    A book marked skip, or with a moved file, is left alone; a second run skips attached files.

    Example:
        python -m pytest -q tests/ingest/test_embedded_metadata_apply.py


    :param tmp_path: Pytest temporary folder.
    :return: None.
    """
    database = _catalogue(tmp_path)
    plan = _plan(database, tmp_path / "plan.json")
    _book(plan, "Frankenstein")["action"] = "skip"
    # The plan names a key at which the file's Asset has no Replica.
    moved_file = _book(plan, "The Last Man")["formats"][0]["file"]
    moved = moved_file["file_id"]
    moved_file["storage_key"] = "elsewhere.epub"
    works = _count(database, "SELECT COUNT(*) FROM works")

    report = _apply(database, plan)

    reasons = {book.title: book.reason for book in report.books}
    assert report.summary()["outcomes"] == {"skipped": 2}
    assert reasons == {
        "Frankenstein": "marked skip in the plan",
        "The Last Man": f"file {moved} has moved",
    }
    assert _count(database, "SELECT COUNT(*) FROM works") == works

    _book(plan, "Frankenstein")["action"] = "create"
    assert _apply(database, plan).summary()["outcomes"] == {"created": 1, "skipped": 1}
    again = _apply(database, plan)
    assert again.summary()["outcomes"] == {"skipped": 2}
    assert (
        "already attached"
        in _book({"books": [b.to_dict() for b in again.books]}, "Frankenstein")[
            "reason"
        ]
    )


def test_apply_skips_a_book_whose_reused_name_is_gone(tmp_path: Path) -> None:
    """
    A planned reuse of a row deleted since the dry run skips that book only.

    Example:
        python -m pytest -q tests/ingest/test_embedded_metadata_apply.py


    :param tmp_path: Pytest temporary folder.
    :return: None.
    """
    database = _catalogue(tmp_path)
    plan = _plan(database, tmp_path / "plan.json")
    gothic = next(
        tag for tag in _book(plan, "Frankenstein")["tags"] if tag["value"] == "Gothic"
    )
    assert gothic["decision"] == "reuse"
    with _open(database) as lifecycle:
        lifecycle.core_services.metadata.tags.delete(gothic["entity_id"])

    report = _apply(database, plan)

    outcomes = {book.title: (book.outcome, book.reason) for book in report.books}
    assert outcomes["Frankenstein"] == (
        "skipped",
        f"tags {gothic['entity_id']} ('Gothic') no longer exists",
    )
    assert outcomes["The Last Man"][0] == "created"


def test_apply_rolls_back_a_book_that_fails_part_way(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """
    A failure after some writes leaves none of that book behind, and the run carries on.

    Example:
        python -m pytest -q tests/ingest/test_embedded_metadata_apply.py


    :param tmp_path: Pytest temporary folder.
    :param monkeypatch: Pytest fixture used to break one book's manifestation write.
    :return: None.
    """
    database = _catalogue(tmp_path)
    plan = _plan(database, tmp_path / "plan.json")
    works = _count(database, "SELECT COUNT(*) FROM works")
    original = applying._BookWriter._attach_manifestation_values

    def broken(
        self: Any,
        api: Any,
        manifestation_id: int,
        publisher: Any,
        facts: Any,
        source: Any = None,
    ) -> None:
        """
        Fail for the FB2 format, after the book's Work and credits exist.

        Example:
            >>> broken(writer, api, 1, None, facts)  # doctest: +SKIP


        :param self: Writer.
        :param api: Batch metadata API.
        :param manifestation_id: Manifestation being written.
        :param publisher: Publisher id or None.
        :param facts: Format facts.
        :param source: The book's metadata source facts, or None.
        :return: None.
        :raises RuntimeError: For the FB2 format.
        """
        if facts["file"]["extension"] == "fb2":
            raise RuntimeError("disk on fire")
        original(self, api, manifestation_id, publisher, facts, source)

    monkeypatch.setattr(applying._BookWriter, "_attach_manifestation_values", broken)
    report = _apply(database, plan)

    outcomes = {book.title: (book.outcome, book.reason) for book in report.books}
    assert outcomes["Frankenstein"] == ("failed", "RuntimeError: disk on fire")
    assert outcomes["The Last Man"][0] == "created"
    assert _count(database, "SELECT COUNT(*) FROM works") == works + 1
    assert (
        _count(
            database,
            "SELECT COUNT(*) FROM agents WHERE agent_canonical_name = 'Percy Shelley'",
        )
        == 0
    )
    assert (
        _count(
            database,
            "SELECT COUNT(DISTINCT digital_asset_item_link_digital_asset_id)"
            " FROM digital_asset_item_links",
        )
        == 1
    )


def test_apply_rolls_back_asset_links_with_their_book(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """
    A book that fails after linking its Items to their Assets leaves no links.

    Example:
        python -m pytest -q tests/ingest/test_embedded_metadata_apply.py


    :param tmp_path: Pytest temporary folder.
    :param monkeypatch: Pytest monkeypatch fixture.
    :return: None.
    """
    database = _catalogue(tmp_path)
    plan = _plan(database, tmp_path / "plan.json")
    finished = applying._book_result

    def fail_after_links(book: Any, outcome: str, **values: Any) -> Any:
        """
        Fail Frankenstein once its files are linked, as the last step of its batch.

        Example:
            >>> fail_after_links({"title": "T"}, "skipped")  # doctest: +SKIP


        :param book: Planned book.
        :param outcome: The book's outcome.
        :param values: Result values.
        :return: The real result for every other book.
        """
        if book["title"] == "Frankenstein" and outcome == "created":
            raise RuntimeError("after the links")
        return finished(book, outcome, **values)

    monkeypatch.setattr(applying, "_book_result", fail_after_links)
    report = _apply(database, plan)

    outcomes = {book.title: book.outcome for book in report.books}
    assert outcomes == {"Frankenstein": "failed", "The Last Man": "created"}
    assert _count(database, "SELECT COUNT(*) FROM digital_asset_item_links") == 1


def test_apply_limit_leaves_the_rest_for_a_later_run(tmp_path: Path) -> None:
    """
    A limit stops after that many books are created; the rest are reported as not attempted.

    Example:
        python -m pytest -q tests/ingest/test_embedded_metadata_apply.py


    :param tmp_path: Pytest temporary folder.
    :return: None.
    """
    database = _catalogue(tmp_path)
    plan = _plan(database, tmp_path / "plan.json")

    first = _apply(database, plan, limit=1)
    second = _apply(database, plan, limit=1)

    assert first.summary()["outcomes"] == {"created": 1, "not_attempted": 1}
    assert second.summary()["outcomes"] == {"created": 1, "skipped": 1}


def test_load_plan_rejects_files_that_are_not_plans(tmp_path: Path) -> None:
    """
    Unreadable files, other JSON and plans with fileless books are refused before any write.

    Example:
        python -m pytest -q tests/ingest/test_embedded_metadata_apply.py


    :param tmp_path: Pytest temporary folder.
    :return: None.
    """
    cases = {
        "missing.json": None,
        "text.json": "not json",
        "other.json": json.dumps({"books": []}),
        "nostore.json": json.dumps({"dry_run": True, "books": []}),
        "nofiles.json": json.dumps(
            {
                "dry_run": True,
                "store": {"store_id": 1},
                "books": [{"index": 1, "formats": []}],
            }
        ),
    }
    for name, text in cases.items():
        path = tmp_path / name
        if text is not None:
            path.write_text(text, encoding="utf-8")
        with pytest.raises(PlanError):
            load_plan(path)


def test_core_service_refuses_a_plan_for_another_store(tmp_path: Path) -> None:
    """
    Core checks the plan's Store against the one named before applying anything.

    Example:
        python -m pytest -q tests/ingest/test_embedded_metadata_apply.py


    :param tmp_path: Pytest temporary folder.
    :return: None.
    """
    path = tmp_path / "plan.json"
    plan = {
        "dry_run": True,
        "store": {"store_id": 2},
        "books": [{"index": 1, "formats": [{"file": {"file_id": 4}}]}],
    }
    path.write_text(json.dumps(plan), encoding="utf-8")
    runtime: Any = object()

    with pytest.raises(CoreDispatchError, match="for Store 2, not Store 1"):
        ingest_metadata_apply(
            runtime,
            CoreCommand(
                "ingest.metadata.apply", {"plan_path": str(path), "store_id": 1}
            ),
        )
    with pytest.raises(CoreDispatchError, match="Cannot read plan"):
        ingest_metadata_apply(
            runtime,
            CoreCommand(
                "ingest.metadata.apply", {"plan_path": str(tmp_path / "none.json")}
            ),
        )


def test_terminal_applies_a_plan_and_checks_its_options(tmp_path: Path) -> None:
    """
    The terminal needs exactly one mode, refuses dry-run options with --apply, and shows the outcome.

    Example:
        python -m pytest -q tests/ingest/test_embedded_metadata_apply.py


    :param tmp_path: Pytest temporary folder.
    :return: None.
    """
    from LiuXin_alpha.core.factory import create_core
    from LiuXin_alpha.surfaces.terminal.browser import TextDatabaseBrowser

    database = _catalogue(tmp_path)
    plan = tmp_path / "plan.json"
    output = io.StringIO()
    # The dry run is a durable workflow, which needs a Core that owns the
    # catalogue and its jobs ledger.
    with create_core(
        database_path=database,
        db_type="SQLite",
        storage_startup_on_add=False,
        enable_maintenance=False,
    ) as core:
        shell = TextDatabaseBrowser(core, output=output)
        for line in (
            "ingest metadata shelf",
            f'ingest metadata shelf --dry-run --apply "{plan}"',
            f'ingest metadata shelf --apply "{plan}" --background',
        ):
            with pytest.raises(ValueError):
                shell.execute_line(line)
        shell.execute_line(
            f'ingest metadata shelf --dry-run --no-progress --report "{plan}"'
        )
        shell.execute_line(f'ingest metadata shelf --apply "{plan}"')

    rendered = output.getvalue()
    assert "Metadata ingest applied" in rendered
    assert "works_created" in rendered
    assert list(tmp_path.glob("plan.applied-*.json"))
    assert list(tmp_path.glob("plan.applied-*.log.jsonl"))
    assert "| log " in rendered


def test_apply_loads_stores_when_core_was_opened_without_storage(
    tmp_path: Path,
) -> None:
    """
    A Core opened without a storage manager, as the terminal is by default, can still apply and stream.

    Example:
        python -m pytest -q tests/ingest/test_embedded_metadata_apply.py


    :param tmp_path: Pytest temporary folder.
    :return: None.
    """
    from LiuXin_alpha.core.factory import create_core
    from LiuXin_alpha.surfaces.terminal.browser import TextDatabaseBrowser

    database = _catalogue(tmp_path)
    plan = tmp_path / "plan.json"
    output = io.StringIO()
    with create_core(
        database_path=database,
        db_type="SQLite",
        enable_storage_manager=False,
        storage_startup_on_add=False,
        enable_maintenance=False,
    ) as core:
        shell = TextDatabaseBrowser(core, output=output)
        shell.execute_line(
            f'ingest metadata shelf --dry-run --no-progress --report "{plan}"'
        )
        shell.execute_line(f'ingest metadata shelf --apply "{plan}"')
        # A second apply reuses the loaded Stores and skips what the first attached.
        shell.execute_line(f'ingest metadata shelf --apply "{plan}"')

    rendered = output.getvalue()
    assert "Storage manager is not enabled" not in rendered
    assert rendered.count("Metadata ingest applied") == 2
    assert _count(database, "SELECT COUNT(*) FROM works") == 3
    assert (
        _count(
            database,
            "SELECT COUNT(*) FROM digital_asset_item_links"
            " WHERE digital_asset_item_link_id > 0",
        )
        == 3
    )


def test_identifiers_without_a_place_are_reported_not_fatal(tmp_path: Path) -> None:
    """
    Identifiers a Manifestation can't hold are flagged and reported; the book is still written.

    Amazon's schemes become ``asin`` when the value is shaped like one. A
    calibre UUID written as the MOBI ASIN, a bad ISBN and schemes with no
    place on a Manifestation are listed under ``not_stored``.

    Example:
        python -m pytest -q tests/ingest/test_embedded_metadata_apply.py


    :param tmp_path: Pytest temporary folder.
    :return: None.
    """
    shelf = tmp_path / "books" / "shelf"
    shelf.mkdir(parents=True)
    (shelf / "valperga.epub").write_bytes(
        epub_bytes(
            "Valperga",
            ["Mary Shelley"],
            identifiers=[
                ("ISBN", "978-0-306-40615-7"),
                ("AMAZON", "b00test123"),
                ("GOODREADS", "12345"),
                ("DOI", "10.1000/xyz"),
            ],
        )
    )
    (shelf / "mathilda.epub").write_bytes(
        epub_bytes("Mathilda", ["Mary Shelley"], identifiers=[("ISBN", "123")])
    )
    database = str(tmp_path / "library.sqlite")
    with _open(database, create=True) as lifecycle:
        lifecycle.library.register_unmanaged_disk(
            disk_path=str(tmp_path / "books"),
            store_name="shelf",
            follow_symlinks=False,
            attach_store_links=True,
            refresh_storage_manager=False,
        )
    plan = _plan(database, tmp_path / "plan.json")
    for title in ("Valperga", "Mathilda"):
        assert "identifiers_not_stored" in _book(plan, title)["flags"]
    # MOBI and AZW3 readers report calibre's UUID-as-ASIN this way.
    _book(plan, "Valperga")["formats"][0]["identifiers"]["mobi-asin"] = (
        "0b9c1f2e-5d6a-4c3b-9e8f-7a6b5c4d3e2f"
    )

    report = _apply(database, plan)

    books = {book.title: book for book in report.books}
    assert {book.outcome for book in books.values()} == {"created"}
    assert sorted(
        note for note in books["Valperga"].not_stored if note.startswith("identifier:")
    ) == [
        "identifier: doi=10.1000/xyz (no place on a Manifestation)",
        "identifier: goodreads=12345 (no place on a Manifestation)",
        "identifier: mobi-asin=0b9c1f2e-5d6a-4c3b-9e8f-7a6b5c4d3e2f (not an ASIN)",
    ]
    assert "identifier: isbn=123 (invalid value)" in books["Mathilda"].not_stored
    with contextlib.closing(sqlite3.connect(database)) as connection, connection:
        stored = sorted(
            connection.execute(
                "SELECT entity_identifier_scheme, entity_identifier_value"
                " FROM entity_identifiers WHERE entity_identifier_id > 0"
                " AND entity_identifier_entity_type = 'manifestation'"
            ).fetchall()
        )
    assert ("asin", "B00TEST123") in stored
    assert len(stored) == 2
    assert report.summary()["not_stored"]["identifier"] == 4


def test_damaged_files_are_flagged_but_still_planned(tmp_path: Path) -> None:
    """
    A file whose container is cut off still yields metadata, so it is flagged for review.

    Calibre's EPUB reader can find the OPF in an archive whose central
    directory is missing. The dry run records the damage on the format and
    flags the book ``file_damaged``; an intact file in the same run isn't flagged.

    Example:
        python -m pytest -q tests/ingest/test_embedded_metadata_apply.py


    :param tmp_path: Pytest temporary folder.
    :return: None.
    """
    shelf = tmp_path / "books" / "shelf"
    shelf.mkdir(parents=True)
    (shelf / "valperga.epub").write_bytes(epub_bytes("Valperga", ["Mary Shelley"]))
    whole = epub_bytes("Mathilda", ["Mary Shelley"])
    # Drop the end-of-central-directory record, as a download cut short would.
    (shelf / "mathilda.epub").write_bytes(whole[: whole.rindex(b"PK\x05\x06")])
    database = str(tmp_path / "library.sqlite")
    with _open(database, create=True) as lifecycle:
        lifecycle.library.register_unmanaged_disk(
            disk_path=str(tmp_path / "books"),
            store_name="shelf",
            follow_symlinks=False,
            attach_store_links=True,
            refresh_storage_manager=False,
        )

    plan = _plan(database, tmp_path / "plan.json")

    damaged = _book(plan, "Mathilda")
    assert "file_damaged" in damaged["flags"]
    assert damaged["formats"][0]["damage"].startswith("ZIP container is damaged")
    intact = _book(plan, "Valperga")
    assert "file_damaged" not in intact["flags"]
    assert intact["formats"][0]["damage"] is None


def test_plain_sidecar_opf_is_skipped_and_an_opf_with_a_spine_is_a_book(
    tmp_path: Path,
) -> None:
    """
    A metadata-only OPF outside a calibre library is skipped; an OPF with a spine is still a book.

    Such an OPF used to be planned as an ``opf`` format of the book beside it,
    or as a book of its own when its metadata differed. With no ``metadata.db``
    above it and no calibre markers in it, it isn't used as a metadata source.

    Example:
        python -m pytest -q tests/ingest/test_embedded_metadata_apply.py


    :param tmp_path: Pytest temporary folder.
    :return: None.
    """
    library = tmp_path / "books" / "Mary Shelley" / "Valperga (1)"
    library.mkdir(parents=True)
    (library / "Valperga - Mary Shelley.epub").write_bytes(
        epub_bytes("Valperga", ["Mary Shelley"])
    )
    (library / "cover.jpg").write_bytes(b"\xff\xd8\xff\xe0 not really a jpeg")
    (library / "metadata.opf").write_text(
        '<?xml version="1.0" encoding="utf-8"?>\n'
        '<package version="2.0" xmlns="http://www.idpf.org/2007/opf"'
        ' xmlns:dc="http://purl.org/dc/elements/1.1/">'
        "<metadata><dc:title>Valperga: or, the Life of Castruccio</dc:title>"
        "<dc:creator>Mary Wollstonecraft Shelley</dc:creator></metadata>"
        '<guide><reference type="cover" href="cover.jpg"/></guide></package>',
        encoding="utf-8",
    )
    unpacked = tmp_path / "books" / "unpacked"
    unpacked.mkdir()
    (unpacked / "chapter.xhtml").write_text(
        "<html xmlns='http://www.w3.org/1999/xhtml'><body><p>Hi</p></body></html>"
    )
    (unpacked / "content.opf").write_text(
        '<?xml version="1.0" encoding="utf-8"?>\n'
        '<package version="2.0" xmlns="http://www.idpf.org/2007/opf"'
        ' xmlns:dc="http://purl.org/dc/elements/1.1/">'
        "<metadata><dc:title>Mathilda</dc:title><dc:creator>Mary Shelley</dc:creator>"
        "</metadata><manifest>"
        '<item id="c1" href="chapter.xhtml" media-type="application/xhtml+xml"/>'
        '</manifest><spine><itemref idref="c1"/></spine></package>',
        encoding="utf-8",
    )
    database = str(tmp_path / "library.sqlite")
    with _open(database, create=True) as lifecycle:
        lifecycle.library.register_unmanaged_disk(
            disk_path=str(tmp_path / "books"),
            store_name="shelf",
            follow_symlinks=False,
            attach_store_links=True,
            refresh_storage_manager=False,
            # Mixed ingest registers every file; sync store's defaults leave out OPFs.
            ebook_extensions=("epub", "opf", "xhtml", "jpg"),
        )

    plan = _plan(database, tmp_path / "plan.json")

    assert plan["summary"]["files_skipped"].get("metadata_sidecar") == 1
    titles = sorted(book["title"] for book in plan["books"])
    assert titles == ["Mathilda", "Valperga"]
    valperga = _book(plan, "Valperga")
    assert [f["file"]["extension"] for f in valperga["formats"]] == ["epub"]
    mathilda = _book(plan, "Mathilda")
    assert [f["file"]["extension"] for f in mathilda["formats"]] == ["opf"]


def _calibre_opf(title: str, author: str, *, extra: str = "", markers: bool = False) -> str:
    """
    Write a calibre-style ``metadata.opf``: metadata, a cover reference and no spine.

    Example:
        >>> "<spine" in _calibre_opf("T", "A")
        False


    :param title: Title.
    :param author: Author.
    :param extra: More elements for the metadata block.
    :param markers: Whether to add calibre's namespace and timestamp, as calibre does.
    :return: The OPF text.
    """
    namespace = ' xmlns:calibre="http://calibre.kovidgoyal.net/2009/metadata"' if markers else ""
    stamp = '<meta name="calibre:timestamp" content="2020-01-01T00:00:00+00:00"/>' if markers else ""
    return (
        '<?xml version="1.0" encoding="utf-8"?>\n'
        '<package version="2.0" xmlns="http://www.idpf.org/2007/opf"'
        ' xmlns:dc="http://purl.org/dc/elements/1.1/"'
        f' xmlns:opf="http://www.idpf.org/2007/opf"{namespace}>'
        f"<metadata><dc:title>{title}</dc:title>"
        f'<dc:creator opf:role="aut">{author}</dc:creator>{extra}{stamp}</metadata>'
        '<guide><reference type="cover" href="cover.jpg"/></guide></package>'
    )


def test_calibre_library_books_take_their_metadata_from_metadata_opf(
    tmp_path: Path,
) -> None:
    """
    In a calibre library, a folder is one book and its ``metadata.opf`` supplies the book's values.

    The library is recognised by calibre's ``metadata.db`` at its root; a
    stray ``metadata.opf`` outside it counts when it carries calibre's markers.
    The formats' own metadata stays in the plan for review, and the book is
    flagged when it differs. A ``metadata.opf`` with no book beside it is skipped.

    Example:
        python -m pytest -q tests/ingest/test_embedded_metadata_apply.py


    :param tmp_path: Pytest temporary folder.
    :return: None.
    """
    library = tmp_path / "books" / "Calibre Library"
    folder = library / "Mary Shelley" / "Valperga (7)"
    folder.mkdir(parents=True)
    (library / "metadata.db").write_bytes(b"SQLite format 3\x00 stand-in")
    (folder / "Valperga - Mary Shelley.epub").write_bytes(
        epub_bytes("Valperga", ["M. W. Shelley"])
    )
    (folder / "Castruccio - Mary Shelley.epub").write_bytes(
        epub_bytes("Castruccio", ["Shelley"])
    )
    (folder / "metadata.opf").write_text(
        _calibre_opf(
            "Valperga; or, the Life and Adventures of Castruccio",
            "Mary Shelley",
            extra=(
                "<dc:date>1823-02-19T00:00:00+00:00</dc:date>"
                "<dc:publisher>G. and W. B. Whittaker</dc:publisher>"
                "<dc:description>A historical romance.</dc:description>"
                "<dc:subject>Historical fiction</dc:subject>"
                '<dc:identifier opf:scheme="ISBN">978-0-306-40615-7</dc:identifier>'
                '<dc:identifier opf:scheme="GOODREADS">12345</dc:identifier>'
            ),
        ),
        encoding="utf-8",
    )
    orphan = library / "Mary Shelley" / "Lost (8)"
    orphan.mkdir()
    (orphan / "metadata.opf").write_text(
        _calibre_opf("Lost", "Mary Shelley"), encoding="utf-8"
    )
    stray = tmp_path / "books" / "copied out" / "Mathilda (9)"
    stray.mkdir(parents=True)
    (stray / "Mathilda.epub").write_bytes(epub_bytes("mathilda draft", ["Anon"]))
    (stray / "metadata.opf").write_text(
        _calibre_opf("Mathilda", "Mary Shelley", markers=True), encoding="utf-8"
    )
    database = str(tmp_path / "library.sqlite")
    with _open(database, create=True) as lifecycle:
        lifecycle.library.register_unmanaged_disk(
            disk_path=str(tmp_path / "books"),
            store_name="shelf",
            follow_symlinks=False,
            attach_store_links=True,
            refresh_storage_manager=False,
            ebook_extensions=("epub", "opf", "db"),
        )

    plan = _plan(database, tmp_path / "plan.json")

    assert plan["summary"]["files_skipped"].get("metadata_sidecar") == 1
    assert sorted(book["title"] for book in plan["books"]) == [
        "Mathilda",
        "Valperga; or, the Life and Adventures of Castruccio",
    ]
    valperga = _book(plan, "Valperga; or, the Life and Adventures of Castruccio")
    assert sorted(f["title"] for f in valperga["formats"]) == ["Castruccio", "Valperga"]
    assert valperga["metadata_source"]["file"]["storage_key"].endswith(
        "Valperga (7)/metadata.opf"
    )
    assert [item["value"] for item in valperga["authors"]] == ["Mary Shelley"]
    assert {"metadata_from_sidecar", "embedded_metadata_differs"} <= set(
        valperga["flags"]
    )
    mathilda = _book(plan, "Mathilda")
    assert "metadata_from_sidecar" in mathilda["flags"]

    report = _apply(database, plan)

    books = {book.title: book for book in report.books}
    created = books["Valperga; or, the Life and Adventures of Castruccio"]
    assert created.outcome == "created"
    assert len(created.manifestation_ids) == 2
    assert "identifier: goodreads=12345 (no place on a Manifestation)" in created.not_stored
    with contextlib.closing(sqlite3.connect(database)) as connection, connection:
        assert connection.execute(
            "SELECT work_title FROM works WHERE work_id = ?", (created.work_id,)
        ).fetchone() == ("Valperga; or, the Life and Adventures of Castruccio",)
        years = connection.execute(
            "SELECT manifestation_pub_year FROM manifestations WHERE manifestation_id IN (?, ?)",
            created.manifestation_ids,
        ).fetchall()
        assert sorted(years) == [(1823,), (1823,)]
        isbns = connection.execute(
            "SELECT COUNT(*) FROM entity_identifiers WHERE entity_identifier_id > 0"
            " AND entity_identifier_entity_type = 'manifestation'"
            " AND entity_identifier_scheme LIKE 'isbn%'"
        ).fetchone()
        assert isbns == (2,)
        assert connection.execute(
            "SELECT COUNT(*) FROM comments WHERE comment = 'A historical romance.'"
        ).fetchone() == (1,)


def test_a_malformed_identifier_does_not_stop_the_work_check(tmp_path: Path) -> None:
    """
    A bad ISBN is left out of the Work check, so the book is still checked for duplicates.

    The matcher used to raise on the malformed value, flagging the book
    ``match_error`` and skipping the check. A copy of a catalogued book with a
    bad ISBN must still be found as a possible duplicate.

    Example:
        python -m pytest -q tests/ingest/test_embedded_metadata_apply.py


    :param tmp_path: Pytest temporary folder.
    :return: None.
    """
    first = tmp_path / "books" / "first"
    first.mkdir(parents=True)
    (first / "frankenstein.epub").write_bytes(
        epub_bytes("Frankenstein", ["Mary Shelley"])
    )
    database = str(tmp_path / "library.sqlite")
    with _open(database, create=True) as lifecycle:
        lifecycle.library.register_unmanaged_disk(
            disk_path=str(tmp_path / "books"),
            store_name="shelf",
            follow_symlinks=False,
            attach_store_links=True,
            refresh_storage_manager=False,
        )
    _apply(database, _plan(database, tmp_path / "first.json"))
    second = tmp_path / "books" / "second"
    second.mkdir()
    (second / "frankenstein-copy.epub").write_bytes(
        epub_bytes(
            "Frankenstein", ["Mary Shelley"], identifiers=[("ISBN", "123")]
        )
    )
    with _open(database) as lifecycle:
        lifecycle.library.register_unmanaged_disk(
            disk_path=str(tmp_path / "books"),
            store_name="shelf",
            follow_symlinks=False,
            attach_store_links=True,
            refresh_storage_manager=False,
        )

    plan = _plan(database, tmp_path / "second.json")

    book = _book(plan, "Frankenstein")
    assert book["work_check"]["decision"] != "error"
    assert "match_error" not in book["flags"]
    assert "possible_duplicate_in_catalogue" in book["flags"]
    assert "identifiers_not_stored" in book["flags"]


def test_a_zipped_book_is_planned_and_a_container_zip_is_skipped(tmp_path: Path) -> None:
    """
    Plan a zipped HTML book as a format, read through its main page; skip a ZIP of books.

    The ZIP metadata reader only looks for packaged ebooks inside, so a zipped
    HTML book used to fail. A ZIP holding an EPUB is expanded by mixed ingest
    and planned from its own Store, so the archive itself is skipped.

    Example:
        python -m pytest -q tests/ingest/test_embedded_metadata_apply.py


    :param tmp_path: Pytest temporary folder.
    :return: None.
    """
    shelf = tmp_path / "books" / "shelf"
    shelf.mkdir(parents=True)
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w") as archive:
        archive.writestr(
            "Mathilda/body.html",
            "<html><head><title>Mathilda</title></head><body><p>Text.</p></body></html>",
        )
        archive.writestr("Mathilda/style.css", "p {}")
    (shelf / "mathilda.zip").write_bytes(buffer.getvalue())
    holder = io.BytesIO()
    with zipfile.ZipFile(holder, "w") as archive:
        archive.writestr("valperga.epub", epub_bytes("Valperga", ["Mary Shelley"]))
    (shelf / "holds-epub.zip").write_bytes(holder.getvalue())
    database = str(tmp_path / "library.sqlite")
    with _open(database, create=True) as lifecycle:
        lifecycle.library.register_unmanaged_disk(
            disk_path=str(tmp_path / "books"),
            store_name="shelf",
            follow_symlinks=False,
            attach_store_links=True,
            refresh_storage_manager=False,
            ebook_extensions=("zip",),
        )

    plan = _plan(database, tmp_path / "plan.json")

    assert plan["summary"]["files_skipped"].get("archive_container") == 1
    assert [book["title"] for book in plan["books"]] == ["Mathilda"]
    assert [f["file"]["extension"] for f in plan["books"][0]["formats"]] == ["zip"]
    assert plan["failures"] == []


@pytest.mark.parametrize("sql", ["SELECT 1", "SELECT * FROM absent_table"])
def test_count_closes_connection_even_if_query_fails(tmp_path, monkeypatch, sql):
    """Release the real SQLite handle even while a caller retains its object."""
    connect = sqlite3.connect
    opened = []

    def tracked_connect(*args, **kwargs):
        """Retain handles so garbage collection cannot conceal missing close."""
        connection = connect(*args, **kwargs)
        opened.append(connection)
        return connection

    monkeypatch.setattr(sqlite3, "connect", tracked_connect)
    try:
        if "absent_table" in sql:
            with pytest.raises(sqlite3.OperationalError, match="no such table"):
                _count(str(tmp_path / "count.sqlite"), sql)
        else:
            assert _count(str(tmp_path / "count.sqlite"), sql) == 1
        assert len(opened) == 1
        with pytest.raises(sqlite3.ProgrammingError, match="closed"):
            opened[0].execute("SELECT 1")
    finally:
        for connection in opened:
            connection.close()

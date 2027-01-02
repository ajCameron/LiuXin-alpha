"""
Ask the catalogue's owner for what a metadata plan needs, in short steps.

A plan reads files for most of its time, and needs the catalogue only to find the files
and to match what they say. The job asks for that by name; see ``core/claimed_work.py``.
Each step answers as much as fits in a moment, so that other clients are never kept
waiting, and the job asks again for the rest. Nothing is written.

Steps may see the library at slightly different moments. That is safe: applying a plan
checks every decision again.
"""

from __future__ import annotations

import time
from collections.abc import Callable, Iterator, Mapping, Sequence
from dataclasses import asdict
from typing import Any, Literal, Protocol
from uuid import UUID

from LiuXin_alpha.catalog.matching.row_index import IndexBuilding, building_in_slices
from LiuXin_alpha.databases.column_reads import read_columns
from LiuXin_alpha.ingest.embedded_metadata.covers import COVERS_OFF, cover_choice
from LiuXin_alpha.ingest.embedded_metadata.models import Resolution, WorkCheck
from LiuXin_alpha.ingest.embedded_metadata.planning import CatalogMatcher, Name
from LiuXin_alpha.ingest.embedded_metadata.store_files import (
    StoreFile,
    file_rows,
    page_of_files,
)

# How long one step may go on answering, in seconds.
SLICE_SECONDS = 0.05
PAGE = 1000
MAX_QUESTIONS = 100
_STORE_COLUMNS = (
    "store_id",
    "store_uuid",
    "store_name",
    "store_kind",
    "store_root_uri",
)


class Owner(Protocol):
    """The catalogue, and what the job was asked to do."""

    @property
    def database(self) -> Any:
        """The open catalogue."""
        ...

    @property
    def storage(self) -> Callable[[], Any]:
        """Give the storage manager."""
        ...

    @property
    def services(self) -> Any:
        """The library's Catalog and preferences."""
        ...

    @property
    def options(self) -> Mapping[str, Any]:
        """The job's own arguments."""
        ...


class Work(Protocol):
    """What a plan asks of the catalogue's owner; see ``core/claimed_work.py``."""

    def step(self, name: str, **arguments: Any) -> dict[str, Any]:
        """Run one of the steps below."""
        ...

    def store(self, store_ref: UUID) -> Any:
        """Borrow a Store for the contents of its files."""
        ...

    def checkpoint(self) -> None:
        """Stop here if the job was cancelled or has run out of time."""
        ...


# --- the owner -----------------------------------------------------------------------


def _store(owner: Owner) -> dict[str, Any]:
    """
    Load the columns which identify the job's Store.

    Example:
        >>> _store(owner)["store_kind"]  # doctest: +SKIP
        'on_disk_existing_unmanaged_drive'


    :param owner: The catalogue and the job's arguments.
    :return: Id, UUID, name, kind and root URI.
    :raises ValueError: If no such Store exists.
    """
    store_id = int(owner.options["store_id"])
    row = owner.database.get_row_from_id("stores", store_id)
    if row is None:
        raise ValueError(f"No store found for id {store_id}.")
    return {name: row[name] for name in _STORE_COLUMNS}


def begin(owner: Owner, arguments: Mapping[str, Any]) -> dict[str, Any]:
    """Describe the Store, and say whether the library keeps covers."""
    choice = cover_choice(owner.services.library_preferences)
    return {"store": _store(owner), "covers": choice != COVERS_OFF}


def files(owner: Owner, arguments: Mapping[str, Any]) -> dict[str, Any]:
    """List some of the Store's files, and say where to go on."""
    found, last = page_of_files(
        owner.database,
        owner.storage(),
        UUID(str(_store(owner)["store_uuid"])),
        after=int(arguments["after"]),
        limit=PAGE,
    )
    return {"files": found, "after": last}


def tags(owner: Owner, arguments: Mapping[str, Any]) -> dict[str, Any]:
    """List some of the catalogue's tags, and say where to go on."""
    rows = read_columns(
        owner.database.macros,
        "tags",
        ("tag_id", "tag"),
        after=int(arguments["after"]),
        limit=PAGE,
    )
    return {
        "tags": [str(name) for _, name in rows if name],
        "after": int(rows[-1][0]) if len(rows) == PAGE else None,
    }


def _answered[Q](questions: Sequence[Q], ask: Callable[[Q], Any]) -> dict[str, Any]:
    """
    Answer questions in order until the time is up.

    The first lookup in a library may have to index its names or titles. That goes on
    over as many calls as it takes, each of which may then answer nothing.

    Example:
        >>> _answered([1, 2], lambda number: Resolution("x", "reuse", number))["answers"][1]["entity_id"]
        2


    :param questions: Questions, of which at most ``MAX_QUESTIONS`` are allowed.
    :param ask: Gives the answer to one, as a dataclass.
    :return: Answers to the first few.
    """
    if len(questions) > MAX_QUESTIONS:
        raise ValueError("Too many questions in one step")
    until = time.monotonic() + SLICE_SECONDS
    answers: list[dict[str, Any]] = []
    with building_in_slices(until):
        for question in questions:
            try:
                answers.append(asdict(ask(question)))
            except IndexBuilding:
                break
            if time.monotonic() >= until:
                break
    return {"answers": answers}


def names(owner: Owner, arguments: Mapping[str, Any]) -> dict[str, Any]:
    """Say how some names would be stored."""
    matcher = CatalogMatcher(owner.services.catalog)
    return _answered(
        arguments["questions"],
        lambda name: matcher.resolve([(str(name[0]), str(name[1]))])[0],
    )


def works(owner: Owner, arguments: Mapping[str, Any]) -> dict[str, Any]:
    """Look for Works like some books."""
    matcher = CatalogMatcher(owner.services.catalog)
    return _answered(arguments["questions"], lambda book: matcher.check([book])[0])


Run = Callable[[Any, dict[str, Any]], dict[str, Any]]
STEPS: dict[str, tuple[Run, Literal["read"]]] = {
    "plan.begin": (begin, "read"),
    "plan.files": (files, "read"),
    "plan.tags": (tags, "read"),
    "plan.names": (names, "read"),
    "plan.works": (works, "read"),
}


# --- the job -------------------------------------------------------------------------


class PlanSource:
    """
    Give a plan the Store's files and the catalogue's answers.

    Example:
        >>> source = PlanSource(work)  # doctest: +SKIP
        >>> source.store["store_name"]  # doctest: +SKIP
        'shelf'

    :ivar store: The Store's identifying columns.
    :ivar keeps_covers: Whether the library keeps covers.
    """

    def __init__(self, work: Work) -> None:
        """
        Look the Store up.

        Example:
            >>> PlanSource(work).keeps_covers  # doctest: +SKIP
            True


        :param work: The job's way to the catalogue's owner.
        :return: None.
        """
        self._work = work
        answer = work.step("plan.begin")
        self.store: dict[str, Any] = answer["store"]
        self.keeps_covers: bool = answer["covers"]
        self.checkpoint = work.checkpoint

    def open_store(self) -> Any:
        """
        Borrow the Store, to read its files.

        Example:
            >>> PlanSource(work).open_store().open_file("a.epub")  # doctest: +SKIP


        :return: The Store.
        """
        return self._work.store(UUID(str(self.store["store_uuid"])))

    def _pages(self, step: str, field: str) -> Iterator[Any]:
        """
        Go through everything a step lists.

        Example:
            >>> list(source._pages("plan.tags", "tags"))  # doctest: +SKIP
            ['Gothic']


        :param step: Step to repeat.
        :param field: Where its answer has the list.
        :return: Each item.
        """
        after: int | None = 0
        while after is not None:
            page = self._work.step(step, after=after)
            yield from page[field]
            after = page["after"]

    def rows(self) -> list[dict[str, Any]]:
        """
        List the Store's files, one row for each Asset.

        Example:
            >>> len(source.rows())  # doctest: +SKIP
            12


        :return: Rows for ``select_files``.
        """
        listed: Iterator[StoreFile] = self._pages("plan.files", "files")
        return file_rows(listed)

    def known_tags(self) -> list[str]:
        """
        List every tag in the catalogue, for splitting keywords.

        Example:
            >>> source.known_tags()  # doctest: +SKIP
            ['Gothic', 'Science fiction']


        :return: Tag names.
        """
        return list(self._pages("plan.tags", "tags"))

    def _ask(self, step: str, questions: Sequence[Any]) -> Iterator[dict[str, Any]]:
        """
        Put questions until all are answered.

        Example:
            >>> list(source._ask("plan.names", []))  # doctest: +SKIP
            []


        :param step: Step which answers them.
        :param questions: Any number of questions.
        :return: The answers, in order.
        """
        done = 0
        while done < len(questions):
            some = list(questions[done : done + MAX_QUESTIONS])
            answers = self._work.step(step, questions=some)["answers"]
            yield from answers
            done += len(answers)

    def resolve(self, names: Sequence[Name]) -> list[Resolution]:
        """
        Resolve names, in the order asked.

        Example:
            >>> source.resolve([("tag", "Gothic")])[0].decision  # doctest: +SKIP
            'reuse'


        :param names: Kinds and names.
        :return: One resolution each.
        """
        return [
            Resolution(**{**answer, "alternatives": tuple(answer["alternatives"])})
            for answer in self._ask("plan.names", [list(name) for name in names])
        ]

    def check(self, questions: Sequence[Mapping[str, Any]]) -> list[WorkCheck]:
        """
        Look for Works like these books.

        Example:
            >>> source.check([{"title": "Emma"}])[0].decision  # doctest: +SKIP
            'no_match'


        :param questions: Books, each as ``work_question`` gives it.
        :return: One check each.
        """
        return [
            WorkCheck(**{**answer, "alternatives": tuple(answer["alternatives"])})
            for answer in self._ask("plan.works", questions)
        ]


__all__ = ["STEPS", "Owner", "PlanSource", "Work"]

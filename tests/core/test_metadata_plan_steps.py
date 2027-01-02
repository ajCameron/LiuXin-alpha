"""Plan metadata imports which ask the catalogue's owner for what they need.

Real books and a real catalogue. Every job here runs where opening a catalogue fails the
test.
"""

from __future__ import annotations

import json
import threading
import time
from collections import Counter
from pathlib import Path

import pytest

from LiuXin_alpha.catalog.matching import row_index
from LiuXin_alpha.core.claimed_work import ClaimedWork
from LiuXin_alpha.core.errors import CoreDispatchError, CoreHandlerError
from LiuXin_alpha.ingest.embedded_metadata import plan_source as steps
from LiuXin_alpha.ingest.embedded_metadata import plan_store_metadata
from tests.core.test_claimed_work import Held, run
from tests.core.test_store_sync_workflow import catalogue as catalogue
from tests.core.test_store_sync_workflow import empty as empty
from tests.core.test_store_sync_workflow import sealed as sealed
from tests.support.embedded_metadata_books import epub_bytes, plan_source

pytestmark = pytest.mark.usefixtures("sealed")
TITLES = ["Emma", "Persuasion", "Sanditon", "Northanger Abbey", "Lady Susan"]


@pytest.fixture
def shelf(catalogue, tmp_path):
    """Register five books, two of which the catalogue knows already."""
    books = tmp_path / "shelf"
    for number, title in enumerate(TITLES):
        (books / str(number)).mkdir(parents=True)
        (books / str(number) / "book.epub").write_bytes(
            epub_bytes(title, ["Jane Austen", f"Editor {number}"], tags=["Gothic"])
        )
    run(catalogue, "ingest.disk.start", {"disk_path": str(books)})
    catalog = catalogue.runtime.services.catalog
    for title in TITLES[:2]:
        catalog.works.create({"title": title})
    catalog.agents.create_person({"name": "Jane Austen"})
    for number in range(6):
        catalog.tags.create({"tag": f"Tag {number}"})
    return books


@pytest.fixture
def asked(monkeypatch):
    """Count the steps, and how many of them brought no answer."""
    counted, step = Counter(), ClaimedWork.step

    def counting(work, name, **arguments):
        counted[name] += 1
        answer = step(work, name, **arguments)
        if answer.get("answers") == []:
            counted["unready"] += 1
        return answer

    monkeypatch.setattr(ClaimedWork, "step", counting)
    return counted


def planned(catalogue, **payload):
    """Plan through Core, and read the plan which the job wrote."""
    result = run(catalogue, "ingest.metadata.plan", {"store_id": 1, **payload}).result
    return json.loads(Path(result["report_path"]).read_text(encoding="utf-8"))


def without_times(plan):
    return {key: value for key, value in plan.items() if key != "created_at"}


def test_a_plan_is_made_without_opening_the_catalogue(catalogue, shelf, asked):
    before = catalogue.stored()
    plan = planned(catalogue)
    assert catalogue.stored() == before
    assert [book["title"] for book in plan["books"]] == TITLES
    decisions = [book["work_check"]["decision"] for book in plan["books"]]
    assert decisions == ["match"] * 2 + ["no_match"] * 3
    people = [book["authors"] for book in plan["books"]]
    assert {found[0]["decision"] for found in people} == {"reuse"}
    assert {found[1]["decision"] for found in people} == {"new"}
    # It asks about all the books together, unless this machine is very slow.
    assert asked["plan.files"] == 1
    assert asked["plan.works"] - asked["unready"] <= len(TITLES)


def test_small_steps_give_the_same_plan(catalogue, shelf, asked, monkeypatch):
    """Lists come in pieces, each step answers one question, and indexes are built in turns."""
    services = catalogue.runtime._library_services
    direct = plan_store_metadata(plan_source(services)).to_dict()
    row_index._SHARED.clear()
    monkeypatch.setattr(steps, "PAGE", 2)
    monkeypatch.setattr(steps, "SLICE_SECONDS", 0)
    monkeypatch.setattr(row_index, "SLICE_ROWS", 1)
    plan = planned(catalogue)
    assert without_times(plan) == without_times(json.loads(json.dumps(direct)))
    assert asked["plan.files"] == 3
    assert asked["unready"] > 0
    assert asked["plan.works"] >= len(TITLES)


def test_known_tags_are_listed_in_pieces(catalogue, shelf, monkeypatch):
    monkeypatch.setattr(steps, "PAGE", 2)
    source = plan_source(catalogue.runtime._library_services)
    assert source.known_tags() == [f"Tag {number}" for number in range(6)]


def test_core_keeps_its_indexes_for_the_next_plan(catalogue, shelf, asked, monkeypatch):
    monkeypatch.setattr(steps, "SLICE_SECONDS", 0)
    monkeypatch.setattr(row_index, "SLICE_ROWS", 1)
    planned(catalogue)
    asked.clear()
    catalogue.runtime.services.catalog.works.create({"title": "Lady Susan"})
    plan = planned(catalogue)
    assert asked["unready"] == 0
    assert plan["books"][-1]["work_check"]["decision"] == "match"


def test_others_use_core_while_an_index_is_built(catalogue, shelf, monkeypatch):
    """Somebody adds a Work after the titles were first looked at. The plan knows it."""
    row_index._SHARED.clear()
    monkeypatch.setattr(steps, "SLICE_SECONDS", 0)
    monkeypatch.setattr(row_index, "SLICE_ROWS", 1)
    step, added = ClaimedWork.step, []

    def busy(work, name, **arguments):
        answer = step(work, name, **arguments)
        if name == "plan.works" and not answer["answers"] and not added:
            other = threading.Thread(
                target=lambda: added.append(
                    catalogue.runtime.command(
                        "metadata.create", {"data": {"title": "Lady Susan"}}
                    )
                )
            )
            other.start()
            other.join(30)
        return answer

    monkeypatch.setattr(ClaimedWork, "step", busy)
    plan = planned(catalogue)
    assert added
    assert plan["books"][-1]["work_check"]["decision"] == "match"


def test_a_cancelled_plan_stops_between_files(catalogue, shelf, monkeypatch):
    from LiuXin_alpha.ingest.embedded_metadata import runner

    read, opened = runner.read_file, []

    def cancelling(*arguments, **options):
        opened.append(arguments)
        catalogue.repository.request_cancel(catalogue.last().job_run_id)
        return read(*arguments, **options)

    monkeypatch.setattr(runner, "read_file", cancelling)
    run(catalogue, "ingest.metadata.plan", {"store_id": 1}, state="cancelled")
    assert len(opened) == 1


def test_a_missing_store_is_reported(catalogue):
    failed = run(catalogue, "ingest.metadata.plan", {"store_id": 99}, state="failed")
    assert "No store found for id 99" in failed.run.error_text


def test_steps_answer_only_for_the_job_s_store_and_in_bounded_numbers(catalogue, shelf):
    held = Held(catalogue, "ingest.metadata.plan", {"store_id": 1})
    begun = held.work.step("plan.begin", store_id=99)
    assert begun["store"]["store_id"] == 1
    many = [["tag", str(number)] for number in range(steps.MAX_QUESTIONS + 1)]
    with pytest.raises((CoreDispatchError, CoreHandlerError)):
        held.work.step("plan.names", questions=many)
    with pytest.raises((CoreDispatchError, CoreHandlerError)):
        held.work.step("plan.names", questions=[["repositories", "x"]])
    with pytest.raises(CoreHandlerError):
        held.work.step("plan.apply")
    catalogue.repository.request_cancel(held.claim.run_id)
    with pytest.raises((CoreDispatchError, CoreHandlerError)):
        held.work.step("plan.files", after=0)


def test_a_slow_answer_ends_the_step(monkeypatch):
    """The time is for a whole step, however many questions it was sent."""
    monkeypatch.setattr(steps, "SLICE_SECONDS", 0.02)

    def slow(number):
        time.sleep(0.015)
        return steps.Resolution("x", "reuse", number)

    answers = steps._answered(list(range(50)), slow)["answers"]
    assert 1 <= len(answers) <= 2

"""Admission holds preserve intent, attempts, cancellation and claim ownership."""

from dataclasses import replace

import pytest

from LiuXin_alpha.jobs.api import (
    JobDefinition,
    JobHandlerRegistry,
    JobRepository,
    JobWorker,
)
from LiuXin_alpha.jobs.models import JobDefinitionState
from LiuXin_alpha.jobs.repository import JobLeaseLost
from LiuXin_alpha_plugins.jobs import JobHandlerBase


class Handler(JobHandlerBase):
    job_kind = "admission"
    reason = "Plugin is disabled"
    calls = 0

    def validate_payload(self, payload_json):
        pass

    def admission_reason(self, payload_json):
        return self.reason

    def run(self, *, payload_json, run_context):
        self.calls += 1
        return {"payload": payload_json}


@pytest.fixture
def setup(tmp_path):
    repo = JobRepository(tmp_path / "jobs.sqlite")
    handler = Handler()
    handlers = JobHandlerRegistry()
    handlers.register(handler)
    run = repo.submit_job(
        JobDefinition(
            job_kind="admission",
            job_name="source",
            payload_json='{"revision":"original"}',
        ),
        request_key="one",
    )
    return repo, handler, JobWorker(repository=repo, handlers=handlers), run


def test_holds_survive_reopen_and_polling_has_no_event_storm(setup):
    repo, handler, worker, original = setup
    assert worker.run_once()
    held = repo.get_run(original.job_run_id)
    assert held.state.value == "queued" and held.attempt_number == 1
    assert held.admission_reason == handler.reason and held.lease_token is None
    count = len(repo.list_events(original.job_run_id))
    for _ in range(20):
        assert not worker.run_once()
    assert len(repo.list_events(original.job_run_id)) == count
    assert JobRepository(repo.sqlite_path).get_run(original.job_run_id).admission_reason
    handler.reason = None
    assert worker.run_once()
    done = repo.get_run(original.job_run_id)
    assert done.state.value == "succeeded" and done.attempt_number == 1
    assert done.payload_json == original.payload_json and handler.calls == 1


@pytest.mark.parametrize(
    "state", [JobDefinitionState.PAUSED, JobDefinitionState.DISABLED]
)
def test_reenable_does_not_undo_operator_pause(setup, state):
    repo, handler, worker, run = setup
    worker.run_once()
    repo.update_definition(
        replace(repo.get_definition(run.job_definition_id), state=state)
    )
    handler.reason = None
    for _ in range(3):
        assert not worker.run_once()
    assert repo.get_run(run.job_run_id).state.value == "queued"
    assert repo.get_definition(run.job_definition_id).state is state
    assert handler.calls == 0


def test_cancelled_hold_is_not_released_by_reenable(setup):
    repo, handler, worker, run = setup
    worker.run_once()
    repo.request_cancel(run.job_run_id)
    handler.reason = None
    assert not worker.run_once()
    assert repo.get_run(run.job_run_id).state.value == "cancelled"
    assert handler.calls == 0


def test_disable_between_claim_and_effects_returns_same_attempt(setup, monkeypatch):
    repo, handler, worker, run = setup
    handler.reason = None
    mark = repo.mark_running

    def disable(*args, **kwargs):
        result = mark(*args, **kwargs)
        handler.reason = "Disabled after leasing"
        return result

    monkeypatch.setattr(repo, "mark_running", disable)
    assert worker.run_once()
    current = repo.get_run(run.job_run_id)
    assert current.state.value == "queued" and current.attempt_number == 1
    assert current.started_timestamp_ep_k is None and handler.calls == 0
    assert current.progress_message is None


def test_stale_claim_cannot_return_new_owner_to_queue(setup):
    repo, _, _, run = setup
    old = repo.lease_next_run(worker_id="old", lease_for_s=60)
    with repo._connection(write=True) as connection:
        connection.execute("UPDATE job_runs SET lease_expires_timestamp_ep_k=1")
    new = repo.lease_next_run(worker_id="new", lease_for_s=60)
    with pytest.raises(JobLeaseLost):
        repo.set_admission_hold(
            run.job_run_id, "disabled", worker_id="old", lease_token=old.lease_token
        )
    assert repo.get_run(run.job_run_id).lease_token == new.lease_token


def test_hold_does_not_starve_unrelated_work(setup):
    repo, handler, worker, run = setup
    worker.run_once()
    other = Handler()
    other.job_kind = "unrelated"
    other.reason = None
    worker.handlers.register(other)
    second = repo.submit_job(
        JobDefinition(job_kind="unrelated", job_name="other", payload_json="{}"),
        request_key="other",
    )
    assert worker.run_once()
    assert repo.get_run(second.job_run_id).state.value == "succeeded"
    assert handler.calls == 0


def test_admitted_operation_finishes_after_disable(setup, monkeypatch):
    repo, handler, worker, run = setup
    handler.reason = None

    def running(**kwargs):
        handler.reason = "Disabled during operation"
        return {"completed": True}

    monkeypatch.setattr(handler, "run", running)
    assert worker.run_once()
    assert repo.get_run(run.job_run_id).state.value == "succeeded"


def test_admission_failure_holds_without_leaking_error_details(setup, monkeypatch):
    repo, handler, worker, run = setup

    def fail(payload):
        raise RuntimeError("secret in backend error")

    monkeypatch.setattr(handler, "admission_reason", fail)
    worker.run_once()
    held = repo.get_run(run.job_run_id)
    assert held.state.value == "queued"
    assert "secret" not in held.admission_reason and handler.calls == 0

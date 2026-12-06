"""Acquisition failure boundaries, digest checks and repeatable recovery."""

import hashlib
import io
import json
from contextlib import contextmanager

import pytest
from liuxin_alpha_plugins.providers.api import (
    BaseProvider,
    ExternalAssetDescriptor,
    ExternalDigest,
    ProviderAssetStream,
    ProviderCapabilities,
    ProviderDescription,
    ProviderRecordRef,
    ProviderUnavailable,
)
from liuxin_alpha_plugins.providers.plugin import ProviderPlugin

from LiuXin_alpha.core import provider_workflows as workflow
from LiuXin_alpha.plugins.provider_sources import ProviderSources
from LiuXin_alpha.storage.stores.filesystem import FilesystemStore


@pytest.fixture
def acquisition(tmp_path, monkeypatch):
    data = b"verified source bytes" * 500
    state = {
        "data": data,
        "version": "1",
        "size": len(data),
        "digest": hashlib.sha256(data).hexdigest(),
        "close_error": False,
    }

    class Source(BaseProvider):
        description = ProviderDescription(
            "source", "test", "Test", ProviderCapabilities(open_asset=True)
        )

        @contextmanager
        def open_asset(self, ref):
            descriptor = ExternalAssetDescriptor(
                ref,
                ProviderRecordRef("source", "book", "one"),
                size_bytes=state["size"],
                revision=state["version"],
                digests=()
                if state["digest"] is None
                else (ExternalDigest("sha256", state["digest"]),),
            )
            with io.BytesIO(state["data"]) as reader:
                yield ProviderAssetStream(descriptor, reader)
            if state["close_error"]:
                raise ProviderUnavailable("Source close check failed")

    @contextmanager
    def factory(pid, options):
        yield Source()

    monkeypatch.setattr(
        "LiuXin_alpha.plugins.provider_sources.load_provider_plugin",
        lambda name: ProviderPlugin("test", factory),
    )
    sources = ProviderSources(tmp_path / "sources")
    config = sources.configure("source", "test", {})
    store = FilesystemStore(tmp_path / "store")
    store.startup()
    kwargs = {
        "source_directory": str(sources.directory),
        "workflow_id": "a" * 64,
        "provider_id": "source",
        "configuration_revision": config.revision,
        "snapshot": None,
        "asset_id": "asset",
        "store": store,
        "destination_key": "book.bin",
        "store_fingerprint": workflow.configuration_fingerprint(store),
        "max_bytes": len(data) + 1,
    }
    try:
        yield state, kwargs
    finally:
        store.close()


def test_acquire_verifies_source_and_destination_and_replay(acquisition):
    source, kwargs = acquisition
    first = workflow.acquire(**kwargs)
    assert first["state"] == "complete" and not first["reconciled"]
    assert first["local"]["sha256"] == source["digest"]
    source["data"] = b"changed after completion"
    again = workflow.acquire(**kwargs)
    assert again["reconciled"]
    assert again["local"] == first["local"]
    assert "locations" not in json.dumps(again)


@pytest.mark.parametrize(
    "failure", ["digest", "short", "long", "close", "budget", "revision"]
)
def test_source_failures_never_publish(acquisition, failure):
    source, kwargs = acquisition
    if failure == "digest":
        source["digest"] = "0" * 64
    elif failure == "short":
        source["data"] = source["data"][:-1]
    elif failure == "long":
        source["data"] += b"extra"
    elif failure == "close":
        source["close_error"] = True
    elif failure == "budget":
        kwargs["max_bytes"] = 1
    else:
        kwargs["expected_revision"] = "old"
    with pytest.raises(ProviderUnavailable):
        workflow.acquire(**kwargs)
    assert not kwargs["store"].exists(kwargs["store"].location("book.bin"))
    assert not list(
        (kwargs["store"].driver.root_path / ".liuxin-staging").glob("*.part")
    )


@pytest.mark.parametrize(
    "phase", ["prepared", "transferring", "ready", "published", "complete"]
)
def test_resume_after_journal_boundary(acquisition, monkeypatch, phase):
    source, kwargs = acquisition
    real = workflow.atomic_json

    def interrupted(path, state):
        real(path, state)
        if state.get("phase") == phase:
            raise SystemExit("process lost")

    with monkeypatch.context() as patch:
        patch.setattr(workflow, "atomic_json", interrupted)
        with pytest.raises(SystemExit):
            workflow.acquire(**kwargs)
    assert workflow.can_resume(kwargs)
    result = workflow.acquire(**kwargs)
    assert result["local"]["sha256"] == source["digest"]
    assert (
        kwargs["store"].read_bytes(kwargs["store"].location("book.bin"))
        == source["data"]
    )


def test_crash_after_publication_before_journal_is_reconciled(acquisition, monkeypatch):
    source, kwargs = acquisition
    from LiuXin_alpha.storage.drivers.filesystem import _FilesystemWriteSession

    commit = _FilesystemWriteSession.commit

    def lost_receipt(session):
        commit(session)
        raise SystemExit("published, acknowledgement lost")

    with monkeypatch.context() as patch:
        patch.setattr(_FilesystemWriteSession, "commit", lost_receipt)
        with pytest.raises(SystemExit):
            workflow.acquire(**kwargs)
    result = workflow.acquire(**kwargs)
    assert result["reconciled"] and result["local"]["sha256"] == source["digest"]


def test_unversioned_interruption_requires_review(acquisition, monkeypatch):
    source, kwargs = acquisition
    source.update(version=None, digest=None)
    real = workflow.atomic_json

    def interrupted(path, state):
        real(path, state)
        if state["phase"] == "transferring":
            raise SystemExit

    with monkeypatch.context() as patch:
        patch.setattr(workflow, "atomic_json", interrupted)
        with pytest.raises(SystemExit):
            workflow.acquire(**kwargs)
    assert not workflow.can_resume(kwargs)
    with pytest.raises(workflow.ProviderReviewRequired):
        workflow.acquire(**kwargs)


def test_changed_source_after_interruption_never_restarts_silently(
    acquisition, monkeypatch
):
    source, kwargs = acquisition
    real = workflow.atomic_json

    def interrupted(path, state):
        real(path, state)
        if state["phase"] == "transferring":
            raise SystemExit

    with monkeypatch.context() as patch:
        patch.setattr(workflow, "atomic_json", interrupted)
        with pytest.raises(SystemExit):
            workflow.acquire(**kwargs)
    source["version"] = "2"
    with pytest.raises(workflow.ProviderReviewRequired, match="evidence changed"):
        workflow.acquire(**kwargs)


def test_preexisting_destination_is_never_overwritten(acquisition):
    _, kwargs = acquisition
    store = kwargs["store"]
    store.write_bytes(store.location("book.bin"), b"keep")
    with pytest.raises(workflow.ProviderReviewRequired, match="already exists"):
        workflow.acquire(**kwargs)
    assert store.read_bytes(store.location("book.bin")) == b"keep"


def test_cancellation_before_publish_aborts_staging(acquisition, monkeypatch):
    _, kwargs = acquisition
    path = workflow.journal_path(kwargs["source_directory"], kwargs["workflow_id"])

    def checkpoint():
        if path.exists() and json.loads(path.read_text())["phase"] == "ready":
            raise RuntimeError("cancelled")

    monkeypatch.setattr(workflow, "checkpoint", checkpoint)
    with pytest.raises(RuntimeError, match="cancelled"):
        workflow.acquire(**kwargs)
    assert not kwargs["store"].exists(kwargs["store"].location("book.bin"))


@pytest.mark.parametrize("accepted", [7, 0])
def test_partial_or_stalled_destination_write(acquisition, monkeypatch, accepted):
    source, kwargs = acquisition
    from LiuXin_alpha.storage.drivers.filesystem import _FilesystemWriteSession

    write = _FilesystemWriteSession.write
    monkeypatch.setattr(
        _FilesystemWriteSession,
        "write",
        lambda session, data: write(session, data[:accepted]),
    )
    if accepted:
        result = workflow.acquire(**kwargs)
        assert result["local"]["sha256"] == source["digest"]
    else:
        with pytest.raises(ProviderUnavailable, match="write progress"):
            workflow.acquire(**kwargs)
        assert not kwargs["store"].exists(kwargs["store"].location("book.bin"))


def test_destination_change_after_receipt_requires_review(acquisition):
    _, kwargs = acquisition
    workflow.acquire(**kwargs)
    store = kwargs["store"]
    from LiuXin_alpha.storage.api import WriteMode

    store.write_bytes(store.location("book.bin"), b"foreign", mode=WriteMode.REPLACE)
    with pytest.raises(workflow.ProviderReviewRequired):
        workflow.acquire(**kwargs)


def test_recovery_rejects_a_different_captured_preferences_context(acquisition):
    from LiuXin_alpha.plugins.provider_host import standalone_preferences

    source, kwargs = acquisition
    saved = (
        standalone_preferences(
            "test", "source", {}, revision=kwargs["configuration_revision"]
        )
        .snapshot()
        .document()
    )
    kwargs["plugin_preferences"] = saved
    assert workflow.acquire(**kwargs)["state"] == "complete"
    assert workflow.acquire(**kwargs)["reconciled"]
    changed = {**saved, "application": {"network_timeout": 99}}
    with pytest.raises(workflow.ProviderReviewRequired):
        workflow.acquire(**{**kwargs, "plugin_preferences": changed})

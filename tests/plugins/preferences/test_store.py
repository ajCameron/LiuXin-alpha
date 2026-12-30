"""Independent writer and commit-boundary guarantees for general plugin settings."""

import contextlib
import multiprocessing
from contextlib import contextmanager

import pytest
from LiuXin_alpha_plugins.preferences import (
    PluginPreferencesClient,
    PreferenceError,
    PreferenceScope,
)

from LiuXin_alpha.core.plugin_preferences import PluginPreferencesService
from LiuXin_alpha.plugins.management.service import PluginManager

from .test_core import declaration


def _writer(path, barrier, output, number):
    service = PluginPreferencesService(PluginManager(path), {}, (declaration(),))
    bound = PluginPreferencesClient(
        service, PreferenceScope("extension:example", "one")
    )
    barrier.wait(15)
    try:
        bound.set("count", number)
        output.put("committed")
    except PreferenceError as error:
        output.put(error.code)


def test_independent_writers_conflict_without_lost_update(tmp_path):
    ctx = multiprocessing.get_context("spawn")
    barrier = ctx.Barrier(2)
    queue = ctx.Queue()
    processes = [
        ctx.Process(target=_writer, args=(str(tmp_path), barrier, queue, number))
        for number in (7, 8)
    ]
    try:
        for p in processes:
            p.start()
        assert sorted(queue.get(timeout=30) for _ in processes) == [
            "committed",
            "configuration_conflict",
        ]
        for p in processes:
            p.join(10)
            assert p.exitcode == 0
    finally:
        for p in processes:
            if p.is_alive():
                p.kill()
                p.join()
        queue.close()
    service = PluginPreferencesService(PluginManager(tmp_path), {}, (declaration(),))
    assert PluginPreferencesClient(
        service, PreferenceScope("extension:example", "one")
    ).get("count") in (7, 8)


@pytest.mark.parametrize("after_commit", [False, True])
def test_failed_commit_and_lost_acknowledgement(tmp_path, monkeypatch, after_commit):
    manager = PluginManager(tmp_path)
    service = PluginPreferencesService(manager, {}, (declaration(),))
    bound = PluginPreferencesClient(
        service, PreferenceScope("extension:example", "one")
    )
    original = manager.policy.transaction

    @contextmanager
    def interrupted():
        with original() as connection:
            yield connection
            if not after_commit:
                raise OSError("before commit")
        raise OSError("after commit")

    monkeypatch.setattr(manager.policy, "transaction", interrupted)
    with pytest.raises(OSError):
        bound.set("count", 9, command_id="interrupted")
    monkeypatch.setattr(manager.policy, "transaction", original)
    current = PluginPreferencesClient(service, bound.scope)
    assert current.get("count") == (9 if after_commit else 5)
    result = bound.set("count", 9, command_id="interrupted")
    assert result["replayed"] is after_commit
    assert result["state"] == "succeeded"


def test_lost_profile_tables_do_not_silently_reset_settings(tmp_path):
    import sqlite3

    manager = PluginManager(tmp_path)
    service = PluginPreferencesService(manager, {}, (declaration(),))
    bound = PluginPreferencesClient(
        service, PreferenceScope("extension:example", "one")
    )
    bound.set("count", 9)
    with (
        contextlib.closing(sqlite3.connect(manager.policy.path)) as connection,
        connection,
    ):
        connection.execute("DROP TABLE preference_profiles")
        connection.execute("DROP TABLE preference_selections")
    with pytest.raises(PreferenceError):
        bound.refresh()

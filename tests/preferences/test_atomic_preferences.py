"""Application settings reject stale writers and publish complete detached batches."""

from pathlib import Path

import pytest

from LiuXin_alpha.configuration import ConfigurationPaths
from LiuXin_alpha.preferences import Preferences
from LiuXin_alpha.utils.config.persistence import ConfigurationConflict


def store(root):
    return Preferences(
        paths=ConfigurationPaths(root / "settings", root / "components"),
        upgrade_on_load=False,
    )


def test_stale_writer_conflicts_then_refresh_preserves_other_edit(tmp_path):
    first, second = store(tmp_path), store(tmp_path)
    first["plugin_one"] = 11
    with pytest.raises(ConfigurationConflict):
        second["plugin_two"] = 22
    assert "plugin_two" not in second
    assert store(tmp_path)["plugin_one"] == 11
    second.refresh()
    second["plugin_two"] = 22
    reloaded = store(tmp_path)
    assert (reloaded["plugin_one"], reloaded["plugin_two"]) == (11, 22)


def test_batch_validation_and_publication_failure_restore_memory(tmp_path, monkeypatch):
    from LiuXin_alpha import preferences as module

    prefs = store(tmp_path)
    prefs["first"] = "original"
    before = Path(prefs.config_file_path).read_bytes()
    with pytest.raises(NotImplementedError):
        prefs.update(first="changed", invalid=object())
    assert prefs["first"] == "original" and "invalid" not in prefs
    assert Path(prefs.config_file_path).read_bytes() == before

    def failed(*args):
        raise OSError("simulated publication failure")

    monkeypatch.setattr(module, "publish_bytes", failed)
    with pytest.raises(OSError):
        prefs.update(first="changed", second=2)
    assert prefs["first"] == "original" and "second" not in prefs
    assert Path(prefs.config_file_path).read_bytes() == before


def test_values_do_not_alias_callers_or_reads(tmp_path):
    prefs = store(tmp_path)
    value = {"items": [1]}
    prefs["nested"] = value
    value["items"].append(2)
    prefs.get("nested")["items"].append(3)
    prefs["nested"]["items"].append(4)
    assert prefs["nested"] == {"items": [1]}
    assert store(tmp_path)["nested"] == {"items": [1]}


def test_batch_revision_and_atomic_replacement(tmp_path, monkeypatch):
    from LiuXin_alpha.utils.config import persistence

    prefs = store(tmp_path)
    assert prefs.revision is None
    assert not tmp_path.joinpath("settings").exists()
    revision = prefs.update_revision({"first": 1, "second": 2}, expected_revision=None)
    assert revision and revision == store(tmp_path).revision
    with pytest.raises(ConfigurationConflict):
        prefs.update_revision({"first": 9}, expected_revision=None)
    old = Path(prefs.config_file_path).read_bytes()

    def interrupted(*args):
        raise KeyboardInterrupt()

    monkeypatch.setattr(persistence.os, "replace", interrupted)
    with pytest.raises(KeyboardInterrupt):
        prefs["first"] = 5
    assert prefs["first"] == 1
    assert Path(prefs.config_file_path).read_bytes() == old
    assert not list(Path(prefs.config_file_path).parent.glob(".settings-*"))


def _writer(root, ready, results, key):
    prefs = store(Path(root))
    ready.wait(timeout=20)
    try:
        prefs[key] = key
    except ConfigurationConflict:
        prefs.refresh()
        prefs[key] = key
        results.put("conflict-retried")
    else:
        results.put("first")


def test_independent_processes_cannot_lose_an_update(tmp_path):
    import multiprocessing

    context = multiprocessing.get_context("spawn")
    ready, results = context.Barrier(2), context.Queue()
    workers = [
        context.Process(target=_writer, args=(str(tmp_path), ready, results, key))
        for key in ("one", "two")
    ]
    try:
        for worker in workers:
            worker.start()
        answers = sorted(results.get(timeout=30) for _ in workers)
        for worker in workers:
            worker.join(timeout=30)
            assert worker.exitcode == 0
        assert answers == ["conflict-retried", "first"]
        prefs = store(tmp_path)
        assert prefs["one"] == "one" and prefs["two"] == "two"
    finally:
        for worker in workers:
            if worker.is_alive():
                worker.terminate()
                worker.join(timeout=10)
        results.close()
        results.join_thread()


@pytest.mark.parametrize(
    "broken", ["not an ini", "[Startup]\nfirst = invalid type encoding\n"]
)
def test_failed_refresh_preserves_last_complete_memory_view(tmp_path, broken):
    from LiuXin_alpha.preferences import ParseError

    prefs = store(tmp_path)
    prefs["first"] = "original"
    previous = prefs.read_snapshot()
    Path(prefs.config_file_path).write_text(broken)
    with pytest.raises(ParseError):
        prefs.refresh()
    assert prefs.read_snapshot() == previous
    with pytest.raises(ConfigurationConflict):
        prefs["first"] = "cannot overwrite corruption"
    assert Path(prefs.config_file_path).read_text() == broken

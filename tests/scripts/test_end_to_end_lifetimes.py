"""Exercise the end-to-end entry point with real files, sockets and threads."""

import argparse
import builtins
import json
import os
import runpy
import sqlite3
import subprocess
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest
from liuxin_testing import inventory

from scripts import run_end_to_end as end_to_end


def test_fixture_builders_can_import_book_helpers_without_testing_dependency(
    monkeypatch,
):
    original_import = builtins.__import__

    def without_testing(name, *args, **kwargs):
        if name == "liuxin_testing" or name.startswith("liuxin_testing."):
            raise ImportError(
                "Testing helper intentionally unavailable to fixture builders"
            )
        return original_import(name, *args, **kwargs)

    monkeypatch.setattr(builtins, "__import__", without_testing)
    namespace = runpy.run_path(end_to_end.__file__, run_name="fixture_builder")
    assert namespace["Books"](50, 1, 1).book(0)["number"] == 0


@pytest.mark.parametrize("destination", ["default", "reports", "work"])
@pytest.mark.parametrize("fails", [False, True])
def test_entrypoint_removes_default_library_and_preserves_reports(
    tmp_path, destination, fails
):
    registry = tmp_path / "registry"
    env = {**os.environ, "LIUXIN_TEST_ROOT": str(registry)}
    for name in ("LIUXIN_TEST_RUN_ID", "LIUXIN_TEST_SCRATCH", "LIUXIN_TEST_SUPERVISED"):
        env.pop(name, None)
    args = [
        "--books",
        "50",
        "--only",
        "build,create" if fails else "build",
        "--profile",
    ]
    if fails:
        args += ["--library", str(tmp_path / "missing.sqlite")]
    if destination != "default":
        args += ["--" + destination, str(tmp_path / destination)]
    result = subprocess.run(
        [sys.executable, str(Path(end_to_end.__file__)), *args],
        env=env,
        capture_output=True,
        text=True,
        timeout=60,
    )
    assert result.returncode == int(fails), result.stdout + result.stderr
    rows = inventory(registry)
    assert rows and all(
        row["state"] == "complete" and row["scratch_bytes"] == 0 for row in rows
    )
    reports = (
        next((registry / "evidence").rglob("report.json")).parent
        if destination == "default"
        else tmp_path / destination
    )
    report = json.loads((reports / "report.json").read_text())
    assert report["passed"] is not fails
    assert (reports / "output.txt").is_file()
    assert (reports / "profile-build.txt").is_file()
    work = Path(
        next(
            line.rsplit(" in ", 1)[1]
            for line in result.stdout.splitlines()
            if ", in " in line
        )
    )
    assert work.exists() is (destination == "work")
    if destination == "work":
        assert len(list((work / "originals").rglob("*.epub"))) == 50
    else:
        assert not list(reports.rglob("*.epub"))


@pytest.mark.parametrize("failure", ["interrupt", "discovery", "partial-server"])
def test_stage_failures_release_reader_core_and_started_websites(
    tmp_path, monkeypatch, failure
):
    connection = sqlite3.connect(tmp_path / "library.sqlite")
    connection.execute("CREATE TABLE retained (id)")
    readers, sites = [], []
    reader_type, website_type = end_to_end.Reader, end_to_end.Website

    def reader(core):
        instance = reader_type(core)
        readers.append(instance)
        return instance

    def website(root):
        if failure == "partial-server" and len(sites) == 2:
            raise RuntimeError("Injected website startup failure")
        instance = website_type(root)
        sites.append(instance)
        return instance

    def build(run):
        run.core = SimpleNamespace(shutdown=connection.close)
        run.originals.mkdir()
        if failure == "partial-server":
            return end_to_end.start_website(run)
        run.sites.append(website(tmp_path))
        if failure == "interrupt":
            raise KeyboardInterrupt
        return {}

    def offered(run):
        if failure == "discovery":
            raise ValueError("Injected discovery failure")
        return set()

    monkeypatch.setattr(end_to_end, "Reader", reader)
    monkeypatch.setattr(end_to_end, "Website", website)
    monkeypatch.setattr(end_to_end, "offered", offered)
    monkeypatch.setattr(end_to_end, "STAGES", {"build": build})
    options = argparse.Namespace(
        only="build",
        skip="",
        may_be_unavailable="",
        library=None,
        books=50,
        kib=1,
        seed=1,
        profile=False,
    )
    try:
        if failure == "partial-server":
            assert end_to_end.run_stages(options, tmp_path) == 1
            assert len(sites) == 2
        else:
            with pytest.raises(
                KeyboardInterrupt if failure == "interrupt" else ValueError
            ):
                end_to_end.run_stages(options, tmp_path)
        assert readers and not readers[0]._thread.is_alive()
        assert sites and all(
            site._server.fileno() == -1 and not site._thread.is_alive()
            for site in sites
        )
        with pytest.raises(sqlite3.ProgrammingError, match="closed"):
            connection.execute("SELECT 1")
    finally:
        # A broken implementation must not make its regression leak resources.
        for instance in readers:
            instance.stop()
        for instance in sites:
            instance.stop()
        connection.close()


def test_website_thread_start_failure_closes_listening_socket(tmp_path, monkeypatch):
    servers = []
    server_type = end_to_end.ThreadingHTTPServer

    def server(*args, **kwargs):
        instance = server_type(*args, **kwargs)
        servers.append(instance)
        return instance

    def fail_start(thread):
        raise RuntimeError("Injected thread start failure")

    monkeypatch.setattr(end_to_end, "ThreadingHTTPServer", server)
    monkeypatch.setattr(end_to_end.threading.Thread, "start", fail_start)
    try:
        with pytest.raises(RuntimeError, match="thread start failure"):
            end_to_end.Website(tmp_path)
        assert servers and servers[0].fileno() == -1
    finally:
        for instance in servers:
            instance.server_close()

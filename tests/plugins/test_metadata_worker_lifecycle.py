"""Actual source workers obey shared-instance admission and queued cancellation."""

from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from queue import Queue
from threading import Event

import pytest

from LiuXin_alpha.metadata.web_sources.base import Source
from LiuXin_alpha.metadata.web_sources.covers import Worker as CoverWorker
from LiuXin_alpha.metadata.web_sources.identify import Worker as IdentifyWorker


@pytest.mark.parametrize("kind", ["identify", "cover"])
def test_waiting_worker_rechecks_abort_and_cleans_context(kind):
    attempting = Event()
    calls = []

    class Example(Source):
        name = "Worker lifecycle fixture"

        @contextmanager
        def operation(self, **attributes):
            attempting.set()
            with super().operation(**attributes):
                yield self

        def identify(self, *args, **kwargs):
            calls.append("identify")

        def download_cover(self, **kwargs):
            calls.append("cover")

    plugin = Example(None)
    abort = Event()
    if kind == "identify":
        worker = IdentifyWorker(plugin, {}, abort)
    else:
        worker = CoverWorker(plugin, abort, "Title", ["Author"], {}, 1, Queue(), False)
    with ThreadPoolExecutor(max_workers=1) as executor:
        # Hold the real plugin lock until the worker reaches admission.
        with plugin:
            pending = executor.submit(worker.run)
            assert attempting.wait(5)
            abort.set()
            assert calls == []
        pending.result(timeout=5)
    assert calls == []
    assert plugin._resource_contexts == []
    abort.clear()
    worker.run()
    assert calls == [kind]
    plugin.retire()

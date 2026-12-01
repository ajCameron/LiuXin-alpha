"""Kill a real acquisition process at a durable effect boundary."""

import json
import os
import sys
from pathlib import Path

from LiuXin_alpha.core import provider_workflows as workflow
from LiuXin_alpha.plugins import provider_sources
from LiuXin_alpha.plugins.provider_builtins import local_files
from LiuXin_alpha.storage.stores.filesystem import FilesystemStore


def main():
    configuration = json.loads(Path(sys.argv[1]).read_text())
    phase = sys.argv[2]
    provider_sources.load_provider_plugin = lambda name: local_files
    real = workflow.atomic_json

    def save(path, state):
        real(path, state)
        if state.get("phase") == phase:
            os._exit(79)

    workflow.atomic_json = save
    if phase == "after-publish":
        from LiuXin_alpha.storage.drivers.filesystem import _FilesystemWriteSession

        real_commit = _FilesystemWriteSession.commit

        def commit(session):
            result = real_commit(session)
            os._exit(79)
            return result

        _FilesystemWriteSession.commit = commit
    store = FilesystemStore(configuration.pop("root"), uuid=configuration.pop("uuid"))
    store.startup()
    try:
        print(json.dumps(workflow.acquire(store=store, **configuration)))
    finally:
        store.close()


if __name__ == "__main__":
    main()

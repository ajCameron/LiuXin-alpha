"""Process death, without context cleanup, across provider publication boundaries."""

from tests.support.runtime_imports import application_import_root

import hashlib
import json
import os
import subprocess
import sys
from pathlib import Path

import pytest
from LiuXin_alpha_plugins.providers.api import ProviderRecordRef, SourceRecord
from LiuXin_alpha_plugins.providers.index import build_index

from LiuXin_alpha.core.provider_workflows import configuration_fingerprint
from LiuXin_alpha.metadata.providers.files import file_asset
from LiuXin_alpha.plugins.provider_sources import ProviderSources
from LiuXin_alpha.storage.stores.filesystem import FilesystemStore


@pytest.mark.parametrize(
    "phase",
    ["prepared", "transferring", "ready", "after-publish", "published", "complete"],
)
def test_process_death_replays_with_one_verified_destination(tmp_path, phase):
    source = tmp_path / "source"
    source.mkdir()
    data = b"source content" * 1000
    path = source / "book.txt"
    path.write_bytes(data)
    ref = ProviderRecordRef("files", "file", "book.txt")
    descriptor = file_asset(source, path, ref, "publication")
    index = tmp_path / "index.sqlite"
    build_index(
        index,
        [(SourceRecord(ref), [descriptor])],
        kind="local-files",
        metadata={"root": str(source)},
    )
    sources = ProviderSources(tmp_path / "managed")
    configuration = sources.configure(
        "files", "local-files", {"root": str(source), "catalogue": str(index)}
    )
    store = FilesystemStore(tmp_path / "destination")
    store.startup()
    try:
        options = {
            "root": str(tmp_path / "destination"),
            "uuid": str(store.configuration.store_uuid),
            "source_directory": str(sources.directory),
            "workflow_id": "c" * 64,
            "provider_id": "files",
            "configuration_revision": configuration.revision,
            "snapshot": None,
            "asset_id": descriptor.ref.external_id,
            "destination_key": "book.txt",
            "store_fingerprint": configuration_fingerprint(store),
        }
        config_path = tmp_path / "operation.json"
        config_path.write_text(json.dumps(options))
        script = Path(__file__).with_name("acquisition_process.py")
        env = {
            **os.environ,
            "PYTHONPATH": str(application_import_root(Path(__file__).parents[2])),
        }
        killed = subprocess.run(
            [sys.executable, str(script), str(config_path), phase],
            env=env,
            capture_output=True,
            text=True,
            timeout=30,
        )
        assert killed.returncode == 79, killed.stderr
        resumed = subprocess.run(
            [sys.executable, str(script), str(config_path), "none"],
            env=env,
            capture_output=True,
            text=True,
            timeout=30,
        )
        assert resumed.returncode == 0, resumed.stderr
        receipt = json.loads(resumed.stdout)
        assert receipt["local"]["sha256"] == hashlib.sha256(data).hexdigest()
        assert store.read_bytes(store.location("book.txt")) == data
    finally:
        store.close()

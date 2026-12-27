"""
Provide test core program api utility behavior.

The module keeps compatibility policy, normalization and resource ownership explicit
for callers.

Example:
    Exercise test core program api through a consuming regression::

        python -m pytest -q tests/core/test_core_program_api.py
"""

from __future__ import annotations

import base64
import hashlib
import uuid
import zipfile
from dataclasses import dataclass, field
from types import SimpleNamespace
from typing import Any

import pytest

from LiuXin_alpha.core import CoreHttpDaemon, CoreRuntime, RemoteCoreClient
from LiuXin_alpha.core.authorization import CoreTransportPolicy
from LiuXin_alpha.library import Library
from LiuXin_alpha.storage.api import (
    Digest,
    DigitalAssetDeclaration,
    DigitalAssetMetadata,
    Location,
    ReplicaMode,
)
from LiuXin_alpha.utils.jobs import JobRequest


@dataclass
class _CapturingJobManager:
    """
    Provide the capturingjobmanager contract for validated ebook processing.

    Example:
        Exercise  CapturingJobManager through a consuming regression::

            python -m pytest -q tests/core/test_core_program_api.py
    """

    requests: list[JobRequest] = field(default_factory=list)

    def submit(self, request: JobRequest, **_kwargs: Any) -> str:
        """
        Perform the submit operation under explicit file-format and conversion rules.

        Example:
            Exercise  CapturingJobManager.submit through a consuming regression::

                python -m pytest -q tests/core/test_core_program_api.py


        :param request: Value supplied for request under the utility contract.
        :param _kwargs: Value supplied for kwargs under the utility contract.
        :return: The normalized value, metadata record, path, stream result or collection
            described above.
        """
        self.requests.append(request)
        return f"captured-job-{len(self.requests)}"


def test_managed_storage_graph_local_and_rpc_round_trip(db, tmp_path) -> None:
    """
    Perform the test managed storage graph local and rpc round trip operation under explicit file-format and conversion rules.

    Example:
        Exercise test managed storage graph local and rpc round trip through a consuming regression::

            python -m pytest -q tests/core/test_core_program_api.py


    :param db: Value supplied for db under the utility contract.
    :return: None; the operation mutates state, writes output or performs cleanup in
        place.
    """
    runtime = CoreRuntime(
        library=Library(
            database=db,
        ),
    )
    token = uuid.uuid4().hex
    created: list[tuple[str, int]] = []
    daemon = None
    try:
        replication = runtime.command(
            "storage.resource.create",
            {
                "resource": "replication-policy",
                "values": {
                    "name": f"core-replication-{token}",
                    "min_copies": 1,
                    "target_copies": 1,
                },
            },
        )
        replication_id = int(replication["id"])
        created.append(("replication-policy", replication_id))

        backup = runtime.command(
            "storage.resource.create",
            {
                "resource": "backup-policy",
                "values": {
                    "name": f"core-backup-{token}",
                    "min_backup_copies": 1,
                    "target_backup_copies": 1,
                },
            },
        )
        backup_id = int(backup["id"])
        created.append(("backup-policy", backup_id))

        manager = runtime.library.storage
        content = ("core-owned-" + token).encode()
        asset_record = manager.declare_digital_asset(
            DigitalAssetDeclaration(
                size_bytes=len(content),
                digests=(Digest("sha256", hashlib.sha256(content).hexdigest()),),
                metadata=DigitalAssetMetadata(
                    name="core-asset-" + token,
                    original_name="asset.epub",
                    media_type="application/epub+zip",
                ),
            )
        )
        asset_id = int(asset_record.digital_asset_id)
        created.append(("asset", asset_id))
        runtime.command(
            "storage.asset.policies.set",
            {
                "asset_id": asset_id,
                "replication_policy_id": replication_id,
                "backup_policy_id": backup_id,
            },
        )

        before = runtime.query(
            "storage.policy.assess",
            {"asset_id": asset_id},
        )
        assert before["replication"]["meets_minimum"] is False
        assert before["backup"]["meets_minimum"] is False

        root = tmp_path / "owned-replicas"
        root.mkdir()
        store_name = "core-claims-" + token
        runtime.command(
            "storage.store.save",
            {
                "store": {
                    "store_name": store_name,
                    "store_kind": "filesystem",
                    "store_access_protocol": "file",
                    "store_root_uri": str(root),
                    "store_is_read_only": 0,
                    "store_online_status": "online",
                    "store_operational_role": "live",
                }
            },
        )
        runtime.command(
            "storage.refresh",
            {"startup_on_add": True, "clear_existing": True, "strict": True},
        )
        store_ref = next(
            config.store_uuid
            for config in manager.iter_store_configurations()
            if config.store_name == store_name
        )
        for mode in ("active", "backup"):
            key = mode + ".epub"
            (root / key).write_bytes(content)
            adopted = manager.adopt_location(
                Location(store_ref, key),
                digital_asset_id=asset_id,
                replica_mode=ReplicaMode(mode),
                verify=True,
            )
            created.append(("replica", int(adopted.replica_record.replica_id)))

        assessment = runtime.query(
            "storage.policy.assess",
            {"asset_id": asset_id},
        )
        assert assessment["replication"]["meets_target"] is True
        assert assessment["backup"]["meets_target"] is True

        complete_asset = runtime.query(
            "storage.asset.get",
            {"asset_id": asset_id},
        )
        assert complete_asset["asset"]["values"]["name"] == (f"core-asset-{token}")
        assert {
            replica["values"]["mode"] for replica in complete_asset["replicas"]
        } == {"active", "backup"}

        updated = manager.set_digital_asset_name(asset_id, "renamed-" + token)
        assert (
            runtime.query(
                "storage.resource.get", {"resource": "asset", "id": asset_id}
            )["record"]["values"]["name"]
            == updated.metadata.name
        )

        daemon = CoreHttpDaemon(
            runtime,
            endpoint_namespace="core-program-storage",
            policy=CoreTransportPolicy.trusted("test-core-parity"),
        )
        daemon.start()
        remote = RemoteCoreClient(
            endpoint=daemon.base_url, bearer_token="test-core-parity"
        )
        assert remote.query(
            "storage.asset.get",
            {"asset_id": asset_id},
        ) == runtime.query(
            "storage.asset.get",
            {"asset_id": asset_id},
        )
    finally:
        if daemon is not None:
            daemon.stop()
        for resource, resource_id in reversed(created):
            if resource == "replica":
                runtime.library.storage.forget_replica(
                    resource_id, require_bytes_absent=False
                )
            elif resource == "asset":
                runtime.library.storage.forget_digital_asset(resource_id)
            else:
                runtime.command(
                    "storage.resource.delete", {"resource": resource, "id": resource_id}
                )
        runtime.shutdown()


def test_storage_integrity_reconcile_and_migration_operations_are_real(
    db,
    tmp_path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """
    Perform the test storage integrity reconcile and migration operations are real operation under explicit file-format and conversion rules.

    Example:
        Exercise test storage integrity reconcile and migration operations are real through a consuming regression::

            python -m pytest -q tests/core/test_core_program_api.py


    :param db: Value supplied for db under the utility contract.
    :param tmp_path: Value supplied for tmp path under the utility contract.
    :param monkeypatch: Value supplied for monkeypatch under the utility contract.
    :return: None; the operation mutates state, writes output or performs cleanup in
        place.
    """
    runtime = CoreRuntime(
        library=Library(database=db),
    )
    # Exercise the domain adapters directly for manager fault injection; public
    # durable acceptance/reopening is covered by test_workflow_operations.
    from LiuXin_alpha.core.commands import CoreCommand
    from LiuXin_alpha.core.workflow_operations import handlers

    adapters = handlers()

    def execute(name, payload=None):
        selected = adapters.get(name)
        if selected is not None:
            return selected(runtime, CoreCommand(name, payload or {}))
        return runtime.command(name, payload or {})

    root = tmp_path / "integrity-store"
    root.mkdir()
    backup_root = tmp_path / "backup-store"
    backup_root.mkdir()
    evacuation_root = tmp_path / "evacuation-store"
    evacuation_root.mkdir()
    offline_root = tmp_path / "offline-folder-store"
    try:
        saved = execute(
            "storage.store.save",
            {
                "store": {
                    "store_name": f"integrity-{uuid.uuid4().hex}",
                    "store_kind": "filesystem",
                    "store_access_protocol": "file",
                    "store_root_uri": str(root),
                    "store_is_read_only": 0,
                    "store_online_status": "online",
                    "store_operational_role": "live",
                }
            },
        )
        store_name = str(saved["store"]["store_name"])
        backup_saved = execute(
            "storage.store.save",
            {
                "store": {
                    "store_name": f"backup-{uuid.uuid4().hex}",
                    "store_kind": "filesystem",
                    "store_access_protocol": "file",
                    "store_root_uri": str(backup_root),
                    "store_is_read_only": 0,
                    "store_online_status": "online",
                    "store_operational_role": "backup",
                }
            },
        )
        backup_store_name = str(backup_saved["store"]["store_name"])
        evacuation_saved = execute(
            "storage.store.save",
            {
                "store": {
                    "store_name": f"evacuation-{uuid.uuid4().hex}",
                    "store_kind": "filesystem",
                    "store_access_protocol": "file",
                    "store_root_uri": str(evacuation_root),
                    "store_is_read_only": 0,
                    "store_online_status": "online",
                    "store_operational_role": "live",
                }
            },
        )
        evacuation_store_name = str(evacuation_saved["store"]["store_name"])
        offline_saved = execute(
            "storage.store.save",
            {
                "store": {
                    "store_name": f"offline-{uuid.uuid4().hex}",
                    "store_kind": "filesystem",
                    "store_access_protocol": "file",
                    "store_root_uri": str(offline_root),
                    "store_is_read_only": 1,
                    "store_online_status": "offline",
                    "store_operational_role": "archive",
                }
            },
        )
        offline_store_name = str(offline_saved["store"]["store_name"])
        execute(
            "storage.refresh",
            {
                "startup_on_add": True,
                "include_offline": False,
                "clear_existing": True,
                "strict": True,
            },
        )
        execute("storage.default.set", {"store": store_name})
        stored = execute(
            "storage.file.put",
            {
                "content_base64": base64.b64encode(b"integrity-test").decode("ascii"),
                "original_name": "integrity.epub",
            },
        )
        asset_id = int(stored["asset"]["digital_asset_id"])
        replica_id = int(stored["replica_id"])
        recovery_operations = runtime.query(
            "storage.recovery.list", {"limit": 10, "offset": 0}
        )
        assert recovery_operations["total"] >= 1
        assert any(
            operation["state"] == "committed"
            for operation in recovery_operations["operations"]
        )

        backup_plan = runtime.query(
            "backup.plan",
            {
                "source_store": store_name,
                "destination_store": backup_store_name,
                "target_pack_size_bytes": 1024 * 1024,
                "output_key_prefix": "packs/naïve # set",
            },
        )
        assert backup_plan["count"] == 1
        assert backup_plan["packs"][0]["source_count"] == 1

        replica = execute("storage.replica.verify", {"replica_id": replica_id})
        assert replica["healthy"] is True
        asset = execute(
            "storage.asset.verify",
            {"asset_id": asset_id, "all_replicas": True},
        )
        assert asset["healthy"] is True
        audit = execute("storage.audit", {"limit": 10000})
        assert audit["checked"] >= 1
        assert any(int(value["replica_id"]) == replica_id for value in audit["results"])

        status = runtime.query("storage.status")
        assert "healthy" in status
        assert status["summary"]["configured_stores"] >= 4
        assert status["summary"]["folder_stores"] >= 4
        assert status["summary"]["digital_assets"] >= 1
        assert status["summary"]["live_replicas"] >= 1
        primary_overview = next(
            store for store in status["stores"] if store["name"] == store_name
        )
        assert primary_overview["root"] == str(root)
        assert primary_overview["role"] == "live"
        assert primary_overview["supports_folders"] is True
        assert primary_overview["available"] is True
        assert primary_overview["writable"] is True
        assert primary_overview["is_default"] is True
        assert primary_overview["assets"] == 1
        assert primary_overview["replicas"] == 1
        assert primary_overview["logical_bytes"] == len(b"integrity-test")
        assert primary_overview["replica_bytes"] == len(b"integrity-test")
        assert primary_overview["replica_states"] == {"verified": 1}
        offline_overview = next(
            store for store in status["stores"] if store["name"] == offline_store_name
        )
        assert offline_overview["root"] == str(offline_root)
        assert offline_overview["online_status"] == "offline"
        assert offline_overview["health"] == "offline"
        assert offline_overview["available"] is False
        assert offline_overview["read_only"] is True
        assert offline_overview["registered"] is False
        assert offline_overview["loaded"] is False
        durable_only_show = runtime.query(
            "storage.store.get", {"store": offline_store_name}
        )
        assert durable_only_show["loaded"] is False
        assert durable_only_show["status"]["available"] is False
        durable_only_update = execute(
            "storage.store.update",
            {
                "store": offline_store_name,
                "changes": {"add_tags": ["durable-only"]},
            },
        )
        assert durable_only_update["configuration"]["store_tags"] == ["durable-only"]
        offline_store_ref = uuid.UUID(str(durable_only_update["store_uuid"]))
        assert runtime.library.storage.remove_store(
            offline_store_ref,
            forget_configuration=False,
        )
        durable_only_delete = execute(
            "storage.store.delete",
            {
                "store": offline_store_name,
                "delete_from_database": True,
            },
        )
        assert durable_only_delete["unregistered"] is True
        assert durable_only_delete["deleted_from_database"] is True
        assert not runtime.database.search(
            "stores", "store_uuid", str(offline_store_ref)
        )
        plan = runtime.query("storage.reconcile.plan")
        assert "safe_apply_scope" in plan
        reconciled = execute("storage.reconcile.apply", {"max_actions": 10})
        assert "actions" in reconciled

        updated = execute(
            "storage.store.update",
            {
                "store": backup_store_name,
                "changes": {"add_tags": ["offsite", "verified-target"]},
            },
        )
        assert updated["configuration"]["store_tags"] == [
            "offsite",
            "verified-target",
        ]

        repair_plan = runtime.query(
            "storage.repair.plan",
            {"asset_id": asset_id, "max_assets": 1},
        )
        assert repair_plan["deletes_bytes"] is False
        assert repair_plan["asset_id"] == asset_id
        repaired = execute(
            "storage.repair.apply",
            {
                "asset_id": asset_id,
                "max_assets": 1,
                "max_actions": 10,
                "max_transfer_bytes": 1024 * 1024,
            },
        )
        assert all(action["ok"] for action in repaired["actions"]), repaired["actions"]
        assert repaired["ok"] is True, repaired
        assert repaired["deletes_bytes"] is False
        assert repaired["after"]["action_count"] == 0

        evacuation_plan = runtime.query(
            "storage.store.evacuate.plan",
            {
                "store": store_name,
                "destination_store": evacuation_store_name,
                "max_assets": 10,
            },
        )
        assert evacuation_plan["blocked"] is False
        assert evacuation_plan["replicas_planned"] >= 1
        assert any(path.is_file() for path in root.rglob("*"))
        manager = runtime.library.storage
        original_replicate = manager.replicate_digital_asset

        def _fail_replacement(*_args: Any, **_kwargs: Any) -> None:
            """
            Perform the fail replacement operation under explicit file-format and conversion rules.

            Example:
                Exercise test storage integrity reconcile and migration operations are real. fail replacement through a consuming regression::

                    python -m pytest -q tests/core/test_core_program_api.py


            :param _args: Value supplied for args under the utility contract.
            :param _kwargs: Value supplied for kwargs under the utility contract.
            :return: None; the operation mutates state, writes output or performs cleanup in
                place.
            """
            raise RuntimeError("simulated replacement failure")

        monkeypatch.setattr(manager, "replicate_digital_asset", _fail_replacement)
        refused = execute(
            "storage.store.evacuate.apply",
            {
                "store": store_name,
                "destination_store": evacuation_store_name,
                "max_assets": 10,
                "max_actions": 20,
                "max_transfer_bytes": 1024 * 1024,
                "keep_source_bytes": True,
            },
        )
        assert refused["ok"] is False
        assert any(
            action["action"] == "retain_source_replicas"
            for action in refused["actions"]
        )
        assert not any(
            action["action"] == "remove_source_replica" for action in refused["actions"]
        )
        assert any(path.is_file() for path in root.rglob("*"))
        monkeypatch.setattr(manager, "replicate_digital_asset", original_replicate)
        evacuated = execute(
            "storage.store.evacuate.apply",
            {
                "store": store_name,
                "destination_store": evacuation_store_name,
                "max_assets": 10,
                "max_actions": 20,
                "max_transfer_bytes": 1024 * 1024,
                "keep_source_bytes": False,
            },
        )
        assert evacuated["ok"] is True
        assert evacuated["after"]["replicas_planned"] == 0
        assert not any(path.is_file() for path in root.rglob("*"))
        assert runtime.library.storage.read_asset(asset_id) == b"integrity-test"

        migration_status = runtime.query("database.migrations.status")
        assert "storage" in migration_status
        migration_plan = runtime.query("database.migrations.plan")
        assert "actions" in migration_plan
        migrated = execute("database.migrations.apply")
        assert migrated["migrated"] is True

        backup_path = tmp_path / "core program # naïve backup.sqlite"
        backed_up = execute(
            "database.backup",
            {"output_path": str(backup_path), "verify": True},
        )
        assert backed_up["backed_up"] is True
        assert backed_up["verification"]["ok"] is True
        assert backup_path.is_file()

        described = runtime.describe_api(include_targets=False)
        operations = {
            value["name"]
            for family in ("queries", "commands")
            for value in described[family]
        }
        assert {
            "storage.status",
            "storage.replica.verify",
            "storage.asset.verify",
            "storage.audit",
            "storage.reconcile.plan",
            "storage.reconcile.apply",
            "storage.repair.plan",
            "storage.repair.apply",
            "storage.store.evacuate.plan",
            "storage.store.evacuate.apply",
            "storage.recovery.list",
            "storage.recovery.recover-pending",
            "storage.recovery.retry-ingest",
            "storage.store.update",
            "database.migrations.status",
            "database.migrations.plan",
            "database.migrations.apply",
        }.issubset(operations)
    finally:
        runtime.shutdown()


def test_browse_projection_covers_work_list_detail_and_acquisition(
    db,
    tmp_path,
) -> None:
    """
    Perform the test browse projection covers work list detail and acquisition operation under explicit file-format and conversion rules.

    Example:
        Exercise test browse projection covers work list detail and acquisition through a consuming regression::

            python -m pytest -q tests/core/test_core_program_api.py


    :param db: Value supplied for db under the utility contract.
    :param tmp_path: Value supplied for tmp path under the utility contract.
    :return: None; the operation mutates state, writes output or performs cleanup in
        place.
    """
    runtime = CoreRuntime(
        library=Library(
            database=db,
        ),
    )
    title = f"Core browse {uuid.uuid4().hex}"
    try:
        stack = runtime.command(
            "catalog.wemi.create",
            {
                "work": {"title": title},
                "expression": {"label": "Core browse expression"},
                "manifestation": {"subtitle": "Core browse manifestation"},
                "items": [{"inventory_code": uuid.uuid4().hex}],
            },
        )
        work_id = int(stack["work_id"])
        identifier_value = str(uuid.uuid4())
        runtime.command(
            "catalog.identifiers.replace",
            {
                "level": "work",
                "entity_id": work_id,
                "identifiers": {"uuid": identifier_value},
            },
        )
        identifiers = runtime.query(
            "catalog.identifiers.list",
            {"level": "work", "entity_id": work_id},
        )
        assert identifier_value in str(identifiers["identifiers"])

        person = runtime.command(
            "catalog.agent.create-person",
            {
                "data": {"name": f"Core Browse Author {uuid.uuid4().hex}"},
                "details": {},
            },
        )
        agent_id = int(person["agent"]["agent_id"])
        runtime.command(
            "catalog.agent.link",
            {
                "agent_id": agent_id,
                "level": "work",
                "entity_id": work_id,
                "role": "author",
                "priority": 1,
            },
        )
        agents = runtime.query(
            "catalog.agents.list",
            {
                "level": "work",
                "entity_id": work_id,
                "role": "author",
            },
        )
        assert agent_id in {int(agent["agent_id"]) for agent in agents["agents"]}
        hierarchy = runtime.query(
            "catalog.hierarchy.list",
            {
                "level": "work",
                "entity_id": work_id,
                "direction": "children",
            },
        )
        assert (
            int(hierarchy["entities"][0]["expression_id"]) == (stack["expression_id"])
        )
        global_search = runtime.query(
            "search.global",
            {"text": title, "tables": ["works"]},
        )
        assert global_search["total"] == 1

        store_root = tmp_path / "managed-store"
        managed_file = store_root / "managed" / "chapter.epub"
        managed_file.parent.mkdir(parents=True)
        managed_content = b"core-managed-acquisition"
        managed_file.write_bytes(managed_content)
        saved_store = runtime.command(
            "storage.store.save",
            {
                "store": {
                    "store_name": f"core-managed-{uuid.uuid4().hex}",
                    "store_kind": "on_disk_existing_managed_drive",
                    "store_access_protocol": "file",
                    "store_root_uri": str(store_root),
                    "store_is_read_only": 0,
                    "store_online_status": "online",
                    "store_supports_folders": 1,
                    "store_supports_hierarchical_list": 1,
                    "store_supports_random_read": 1,
                    "store_supports_random_write": 1,
                    "store_supports_delete": 1,
                    "store_supports_checksums": 1,
                    "store_supports_immutable_objects": 0,
                }
            },
        )
        runtime.command(
            "storage.refresh",
            {"startup_on_add": True, "clear_existing": True, "strict": True},
        )
        store_ref = next(
            config.store_uuid
            for config in runtime.library.storage.iter_store_configurations()
            if config.store_name == saved_store["store"]["store_name"]
        )
        adopted = runtime.library.storage.adopt_location(
            Location(store_ref, "managed/chapter.epub"),
            replica_mode=ReplicaMode.ACTIVE,
            metadata=DigitalAssetMetadata(
                name="chapter.epub",
                original_name="chapter.epub",
                media_type="application/epub+zip",
            ),
            verify=True,
        )
        managed_asset_id = int(adopted.asset_record.digital_asset_id)
        composite = runtime.command(
            "storage.resource.create",
            {
                "resource": "composite",
                "values": {
                    "name": "Core multipart edition",
                    "attributes": {"media_category": "ebook"},
                    "members": [{"digital_asset_id": managed_asset_id}],
                },
            },
        )
        composite_id = int(composite["id"])
        runtime.command(
            "storage.resource.create",
            {
                "resource": "composite-item-link",
                "values": {
                    "composite_digital_asset_id": composite_id,
                    "item_id": stack["item_ids"][0],
                    "type": "primary_payload",
                },
            },
        )
        categories = runtime.query("browse.categories")
        assert {category["category"] for category in categories["categories"]} == {
            "all",
            "newest",
            "authors",
            "tags",
            "series",
        }

        page = runtime.query(
            "browse.works",
            {
                "category": "all",
                "text": title,
                "limit": 10,
            },
        )
        assert [record["work_id"] for record in page["records"]] == [work_id]

        detail = runtime.query("browse.work", {"work_id": work_id})
        assert detail["work"]["title"] == title
        assert detail["item_ids"] == stack["item_ids"]

        formats = runtime.query(
            "acquisition.formats",
            {"work_id": work_id},
        )
        assert formats["work_id"] == work_id
        assert len(formats["formats"]) == 1
        assert formats["formats"][0]["extension"] == "epub"
        assert formats["formats"][0]["composite_id"] == composite_id
        replica_id = int(formats["formats"][0]["id"])
        resolution = runtime.query(
            "acquisition.resolve",
            {"kind": "replica", "id": replica_id},
        )
        assert resolution["delivery"] == "core"
        acquired = runtime.query(
            "acquisition.read",
            {"kind": "replica", "id": replica_id},
        )
        assert base64.b64decode(acquired["content"]["base64"]) == (managed_content)
    finally:
        runtime.shutdown()


def test_database_identity_and_tree_semantics_are_core_operations(db) -> None:
    """
    Perform the test database identity and tree semantics are core operations operation under explicit file-format and conversion rules.

    Example:
        Exercise test database identity and tree semantics are core operations through a consuming regression::

            python -m pytest -q tests/core/test_core_program_api.py


    :param db: Value supplied for db under the utility contract.
    :return: None; the operation mutates state, writes output or performs cleanup in
        place.
    """
    runtime = CoreRuntime(
        library=Library(
            database=db,
        ),
    )
    created: list[int] = []
    token = uuid.uuid4().hex
    try:
        identities = runtime.query("schema.identities.list")
        assert identities["identities"]
        tag_identity = runtime.query(
            "schema.identity.get",
            {"table": "tags", "value_column": "tag"},
        )
        assert tag_identity["identity"]["table"] == "tags"
        derived = runtime.query(
            "schema.identity.derive",
            {
                "table": "tags",
                "value_column": "tag",
                "value": "  Core Identity  ",
            },
        )
        assert derived["identity_value"] == "core identity"

        for name in ("parent", "child"):
            result = runtime.command(
                "admin.row.create",
                {
                    "table": "series",
                    "values": {
                        "series": f"{name}{token}",
                    },
                },
            )
            created.append(int(result["record"]["row_id"]))
        parent_id, child_id = created
        nested = runtime.command(
            "tree.nest",
            {
                "table": "series",
                "parent_id": parent_id,
                "child_ids": [child_id],
            },
        )
        assert nested["nested"] is True
        assert (
            runtime.query(
                "tree.root",
                {"table": "series", "row_id": child_id},
            )["root"]["row_id"]
            == parent_id
        )
        assert [
            record["row_id"]
            for record in runtime.query(
                "tree.children",
                {"table": "series", "row_id": parent_id},
            )["records"]
        ] == [child_id]
        assert [
            record["row_id"]
            for record in runtime.query(
                "tree.lineage",
                {"table": "series", "row_id": child_id},
            )["records"]
        ] == [parent_id, child_id]
    finally:
        for row_id in reversed(created):
            try:
                runtime.command(
                    "admin.row.delete",
                    {"table": "series", "row_id": row_id},
                )
            except Exception:
                pass
        runtime.shutdown()


def test_backup_workflow_persistence_is_available_directly_and_over_rpc(
    db,
) -> None:
    """
    Perform the test backup workflow persistence is available directly and over rpc operation under explicit file-format and conversion rules.

    Example:
        Exercise test backup workflow persistence is available directly and over rpc through a consuming regression::

            python -m pytest -q tests/core/test_core_program_api.py


    :param db: Value supplied for db under the utility contract.
    :return: None; the operation mutates state, writes output or performs cleanup in
        place.
    """
    runtime = CoreRuntime(
        library=Library(
            database=db,
        ),
    )
    token = uuid.uuid4().hex
    daemon = None
    try:
        saved = runtime.command(
            "backup.workflow.save",
            {
                "workflow_spec": {
                    "workflow_name": f"core-backup-{token}",
                    "workflow_kind": "squashfs_pack",
                    "output_url": f"/tmp/core-backup-{token}.squashfs",
                    "sources": [
                        {
                            "source_kind": "local_path",
                            "source_identifier": f"/tmp/source-{token}",
                            "archive_path": "books/source.epub",
                        }
                    ],
                    "verify_after_build": False,
                }
            },
        )
        workflow_id = int(saved["workflow_id"])
        assert saved["created"] is True

        detail = runtime.query(
            "backup.workflow.get",
            {"workflow_id": workflow_id},
        )
        assert detail["spec"]["workflow_name"] == (f"core-backup-{token}")
        assert detail["state"]["status"] == "draft"
        assert detail["spec"]["sources"][0]["archive_path"] == ("books/source.epub")

        listing = runtime.query("backup.workflows.list")
        assert workflow_id in {
            int(record["workflow_id"]) for record in listing["records"]
        }

        daemon = CoreHttpDaemon(
            runtime,
            endpoint_namespace="core-program-backup",
            policy=CoreTransportPolicy.trusted("test-core-parity"),
        )
        daemon.start()
        remote = RemoteCoreClient(
            endpoint=daemon.base_url, bearer_token="test-core-parity"
        )
        assert (
            remote.query(
                "backup.workflow.get",
                {"workflow_id": workflow_id},
            )
            == detail
        )
    finally:
        if daemon is not None:
            daemon.stop()
        runtime.shutdown()


def test_program_discovery_and_local_support_cover_every_capability_family(
    db,
) -> None:
    """
    Perform the test program discovery and local support cover every capability family operation under explicit file-format and conversion rules.

    Example:
        Exercise test program discovery and local support cover every capability family through a consuming regression::

            python -m pytest -q tests/core/test_core_program_api.py


    :param db: Value supplied for db under the utility contract.
    :return: None; the operation mutates state, writes output or performs cleanup in
        place.
    """
    runtime = CoreRuntime(
        library=Library(
            database=db,
        ),
    )
    daemon = None
    preference_key = f"core-program-{uuid.uuid4().hex}"
    try:
        capabilities = runtime.query("capabilities.list")
        assert capabilities["api_version"] == "2.0"
        assert capabilities["inventory_complete"] is True
        assert {"jobs", "metadata", "storage", "maintenance"} <= set(
            capabilities["families"]
        )
        assert capabilities["readiness_probed"] is False
        assert (
            capabilities["operations"]["conversion.start"]["availability"]
            == "unavailable"
        )
        assert capabilities["operations"]["browse.works"]["availability"] == "available"

        assert runtime.query("database.info")["type"] in {
            "SQLite",
            "SQLite_apsw",
        }
        assert runtime.query("database.summary")["table_count"] > 0
        assert runtime.query(
            "schema.column",
            {"table": "works", "column": "work_title"},
        )
        assert isinstance(
            runtime.query("custom-fields.list")["fields"],
            list,
        )

        runtime.command(
            "preferences.set",
            {
                "scope": "library",
                "key": preference_key,
                "value": {"enabled": True},
            },
        )
        preference = runtime.query(
            "preferences.get",
            {"scope": "library", "key": preference_key},
        )
        assert preference["exists"] is True
        assert preference["value"] == {"enabled": True}

        assert runtime.query("ingest.formats")["ebook_extensions"]
        assert runtime.query("metadata.file.formats")["readable"]
        assert "sources" in runtime.query("metadata.online.sources")
        assert runtime.query("conversion.formats")["output"]
        assert runtime.query("storage.sources.supported")["kinds"]
        storage_backends = runtime.query("storage.backends.list")
        assert storage_backends["count"] >= 10
        filesystem_backend = next(
            backend
            for backend in storage_backends["backends"]
            if backend["kind"] == "filesystem"
        )
        assert filesystem_backend["location_type"] == "dir"
        assert filesystem_backend["read_only_default"] is False
        assert filesystem_backend["capabilities"]["folders"] is True
        assert filesystem_backend["capabilities"]["random_write"] is True
        assert "credentials" in storage_backends
        assert "plugins" in runtime.query("maintenance.status")

        daemon = CoreHttpDaemon(
            runtime,
            endpoint_namespace="core-program-capabilities",
            policy=CoreTransportPolicy.trusted("test-core-parity"),
        )
        daemon.start()
        remote = RemoteCoreClient(
            endpoint=daemon.base_url, bearer_token="test-core-parity"
        )
        assert remote.query("capabilities.list") == capabilities
    finally:
        try:
            runtime.command(
                "preferences.delete",
                {"scope": "library", "key": preference_key},
            )
        except Exception:
            pass
        if daemon is not None:
            daemon.stop()
        runtime.shutdown()


def test_named_workflows_submit_only_serializable_core_job_requests(db) -> None:
    """
    Perform the test named workflows submit only serializable core job requests operation under explicit file-format and conversion rules.

    Example:
        Exercise test named workflows submit only serializable core job requests through a consuming regression::

            python -m pytest -q tests/core/test_core_program_api.py


    :param db: Value supplied for db under the utility contract.
    :return: None; the operation mutates state, writes output or performs cleanup in
        place.
    """
    manager = _CapturingJobManager()
    runtime = CoreRuntime(
        library=Library(
            database=db,
        ),
        job_manager=manager,  # type: ignore[arg-type]
        close_job_manager_on_shutdown=False,
    )
    runtime._durable_jobs = SimpleNamespace(
        stop=lambda **kwargs: None, wake=lambda: None
    )
    token = uuid.uuid4().hex
    try:
        runtime.command(
            "ingest.disk.start",
            {"disk_path": f"/tmp/core-ingest-{token}"},
        )
        runtime.command(
            "ingest.remote-html.start",
            {
                "kind": "native_html",
                "options": {"base_url": "https://example.invalid/"},
            },
        )
        runtime.command(
            "conversion.start",
            {
                "input_path": f"/tmp/input-{token}.epub",
                "output_path": f"/tmp/output-{token}.txt",
            },
        )
        runtime.command(
            "metadata.identify.start",
            {"title": f"Core metadata {token}"},
        )
        runtime.command(
            "metadata.covers.start",
            {"identifiers": {"isbn": "9780000000000"}},
        )
        saved = runtime.command(
            "backup.workflow.save",
            {
                "workflow_spec": {
                    "workflow_name": f"core-job-{token}",
                    "workflow_kind": "squashfs_pack",
                    "output_url": f"/tmp/core-job-{token}.squashfs",
                    "sources": [],
                }
            },
        )
        runtime.command(
            "backup.workflow.start",
            {"workflow_id": saved["workflow_id"]},
        )

        from LiuXin_alpha.databases import command_outbox

        with db.macros.read_transaction() as connection:
            intents = [
                intent
                for _, intent in command_outbox.pending(
                    connection, getattr(db.driver, "schema", None)
                )
            ]
        assert [intent["function"] for intent in intents] == [
            "run_ingest_disk_job",
            "run_ingest_remote_html_job",
            "run_conversion_job",
            "run_metadata_identify_job",
            "run_metadata_cover_job",
            "run_persisted_backup_job",
        ]
        assert intents[-1]["kwargs"]["workflow_id"] == saved["workflow_id"]
        assert not manager.requests
    finally:
        runtime.shutdown()


def test_metadata_file_read_and_write_stay_inside_core(db, tmp_path) -> None:
    """
    Perform the test metadata file read and write stay inside core operation under explicit file-format and conversion rules.

    Example:
        Exercise test metadata file read and write stay inside core through a consuming regression::

            python -m pytest -q tests/core/test_core_program_api.py


    :param db: Value supplied for db under the utility contract.
    :param tmp_path: Value supplied for tmp path under the utility contract.
    :return: None; the operation mutates state, writes output or performs cleanup in
        place.
    """
    book_path = tmp_path / "core-metadata.epub"
    container_xml = b"""<?xml version="1.0"?>
<container version="1.0"
 xmlns="urn:oasis:names:tc:opendocument:xmlns:container">
  <rootfiles>
    <rootfile full-path="content.opf"
      media-type="application/oebps-package+xml"/>
  </rootfiles>
</container>
"""
    opf = b"""<?xml version="1.0" encoding="utf-8"?>
<package xmlns="http://www.idpf.org/2007/opf"
 xmlns:dc="http://purl.org/dc/elements/1.1/"
 xmlns:opf="http://www.idpf.org/2007/opf"
 version="2.0" unique-identifier="book-id">
  <metadata>
    <dc:identifier id="book-id">core-test</dc:identifier>
    <dc:title>Before Core</dc:title>
    <dc:creator opf:role="aut">Test Author</dc:creator>
    <dc:language>en</dc:language>
  </metadata>
  <manifest/>
  <spine/>
</package>
"""
    with zipfile.ZipFile(book_path, "w") as archive:
        archive.writestr(
            "mimetype",
            "application/epub+zip",
            compress_type=zipfile.ZIP_STORED,
        )
        archive.writestr("META-INF/container.xml", container_xml)
        archive.writestr("content.opf", opf)

    runtime = CoreRuntime(
        library=Library(
            database=db,
        ),
    )
    try:
        before = runtime.query(
            "metadata.file.inspect",
            {"path": str(book_path)},
        )
        assert before["metadata"]["title"] == "Before Core"

        written = runtime.command(
            "metadata.file.write",
            {
                "path": str(book_path),
                "metadata": {
                    "title": "After Core",
                    "authors": ["Core Author"],
                },
            },
        )
        assert written["updated"] is True
        assert written["content"] is None

        after = runtime.query(
            "metadata.file.inspect",
            {"path": str(book_path)},
        )
        assert after["metadata"]["title"] == "After Core"
        assert after["metadata"]["authors"] == ["Core Author"]
    finally:
        runtime.shutdown()


def test_schema_policy_and_custom_fields_round_trip_through_core(db) -> None:
    """
    Perform the test schema policy and custom fields round trip through core operation under explicit file-format and conversion rules.

    Example:
        Exercise test schema policy and custom fields round trip through core through a consuming regression::

            python -m pytest -q tests/core/test_core_program_api.py


    :param db: Value supplied for db under the utility contract.
    :return: None; the operation mutates state, writes output or performs cleanup in
        place.
    """
    runtime = CoreRuntime(
        library=Library(
            database=db,
        ),
    )
    label = f"core_{uuid.uuid4().hex}"
    created_num = None
    try:
        policy = runtime.query(
            "schema.column",
            {"table": "works", "column": "work_title"},
        )
        updated_policy = runtime.command(
            "schema.column.update",
            {
                "table": "works",
                "column": "work_title",
                "policy": {
                    "case_sensitive": policy["case_sensitive"],
                },
            },
        )
        assert updated_policy["updated"] is True

        created = runtime.command(
            "custom-fields.create",
            {
                "name": "Core custom field",
                "label": label,
                "datatype": "text",
                "table": "works",
            },
        )
        created_num = int(created["num"])
        assert created["schema_changed"] is True
        assert created_num in {
            int(field["num"])
            for field in runtime.query("custom-fields.list")["fields"]
            if field.get("num") is not None
        }

        changed = runtime.command(
            "custom-fields.update",
            {
                "num": created_num,
                "changes": {"name": "Core renamed field"},
            },
        )
        assert changed["updated"] is True
    finally:
        if created_num is not None:
            try:
                runtime.command(
                    "custom-fields.delete",
                    {"num": created_num},
                )
            except Exception:
                pass
        runtime.shutdown()

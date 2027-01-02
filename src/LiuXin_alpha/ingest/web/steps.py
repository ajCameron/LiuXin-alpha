"""What a web ingest needs from the catalogue, as steps which its owner runs.

The job itself crawls and downloads, and never sees the catalogue. It asks for these by
name; see ``core/claimed_work.py``. Each takes and returns plain values. The run's controls
come from the job as it was accepted, or from the saved run, never from the worker.

Every step but the first names the run and the claim which the first one returned. A
worker whose claim has expired or gone to another changes nothing.
"""

from __future__ import annotations

import json
import mimetypes
import re
from collections.abc import Callable, Mapping
from datetime import UTC, datetime
from pathlib import Path, PurePosixPath
from typing import Any, Literal, Protocol
from urllib.parse import unquote, urlsplit
from uuid import NAMESPACE_URL, UUID, uuid5

from LiuXin_alpha.ingest.sources.html_common import (
    is_within_root_scope,
    normalize_http_url,
)
from LiuXin_alpha.ingest.web.models import WebIngestOptions
from LiuXin_alpha.ingest.web.repository import WebIngestRepository
from LiuXin_alpha.storage.api import Digest, DigitalAssetMetadata, Location
from LiuXin_alpha.storage.api.storage_manager_api import (
    ReplicaObservation,
    ReplicaState,
)

# At most this many links or saved files pass in one step.
MAX_LINKS = 50
PAGE = 500


class Owner(Protocol):
    """The catalogue, and what the job was asked to do."""

    @property
    def database(self) -> Any:
        """The open catalogue."""
        ...

    @property
    def storage(self) -> Callable[[], Any]:
        """Give the storage manager, for a run which needs it."""
        ...

    @property
    def options(self) -> Mapping[str, Any]:
        """The job's own arguments."""
        ...

    @property
    def resumed(self) -> bool:
        """Tell whether an earlier attempt at this very job was cut off or failed."""
        ...


def lease_ms(options: WebIngestOptions) -> int:
    """Outlast a few slow requests, but not a dead worker for long."""
    return int(max(120.0, options.timeout_s * 3) * 1000)


def _saved_options(repository: WebIngestRepository, run_id: str) -> WebIngestOptions:
    saved = repository.run(run_id)["web_ingest_run_options_json"]
    return WebIngestOptions.from_mapping(json.loads(saved))


def _new_options(owner: Owner) -> WebIngestOptions:
    """Complete a new run's controls. Downloads wait beside a catalogue which is a file."""
    values = dict(owner.options["options"])
    kind = str(owner.options["db_type"]).strip().casefold()
    if not values.get("state_directory") and kind in {"sqlite", "sqlite_apsw", "apsw"}:
        folder = Path(owner.options["database_path"]).expanduser().resolve().parent
        values["state_directory"] = str(folder / "web-ingest")
    return WebIngestOptions.from_mapping(values)


def _pinned(owner: Owner, options: WebIngestOptions) -> WebIngestOptions:
    """Settle which Store gets the files, before a new run is saved."""
    import dataclasses

    manager = owner.storage()
    chosen = (
        UUID(options.destination)
        if options.destination
        else manager.get_default_store_ref()
    )
    if manager.get_store_configuration(chosen).read_only:
        raise ValueError("web downloads require a writable managed destination")
    return dataclasses.replace(options, destination=str(chosen))


def begin(owner: Owner, arguments: dict[str, Any]) -> dict[str, Any]:
    """Save a new run, or find the one to continue, and claim it for this worker.

    A job which is tried again continues the run it began. Nobody else can be running that
    one: the executor proves that the earlier attempt is over before it starts another.
    """
    del arguments
    resume, request = owner.options["resume"], owner.options["request_id"]
    if not resume and (options := _new_options(owner)).dry_run:
        return {"run_id": None, "claim": None, "options": options.to_dict()}
    repository = WebIngestRepository(owner.database)
    run_id = (
        str(uuid5(NAMESPACE_URL, "liuxin:web-run:" + request))
        if request and not resume
        else resume
    )
    if run_id is not None and (resume or repository.has_run(run_id)):
        options = _saved_options(repository, run_id)
    else:
        options = _new_options(owner)
        if options.mode == "download":
            options = _pinned(owner, options)
        run_id = repository.new_run(options, run_id)
    claim = repository.claim(
        run_id, lease_ms=lease_ms(options), request=request, again=owner.resumed
    )
    run = repository.run(run_id)
    return {
        "run_id": run_id,
        "claim": claim,
        "options": options.to_dict(),
        "resuming": resume is not None or owner.resumed,
        "discovered": bool(run["web_ingest_run_discovery_complete"]),
        "received": int(run["web_ingest_run_bytes_received"]),
    }


class _Run:
    """One claimed run, for a step which continues it."""

    def __init__(self, owner: Owner, arguments: dict[str, Any]) -> None:
        self.repository = WebIngestRepository(owner.database, create=False)
        self.run_id = str(UUID(arguments["run_id"]))
        self.claim = str(arguments["claim"])
        self.repository.require_owner(self.run_id, self.claim)
        self.options = _saved_options(self.repository, self.run_id)

    def item(self, remote_id: str) -> dict[str, Any]:
        """Return a file this run selected."""
        item = self.repository.item(self.run_id, str(UUID(remote_id)))
        if item is None:
            raise ValueError("This run did not select that file")
        return item

    def receipt(self, remote_id: str) -> dict[str, Any]:
        """Return what was saved about a file's download."""
        receipt: dict[str, Any] = json.loads(
            self.item(remote_id)["web_ingest_item_receipt_json"]
        )
        return receipt

    def save(self, remote_id: str, state: str, receipt: dict[str, Any]) -> None:
        """Replace what is known about a file."""
        self.repository.save_item(
            self.run_id, self.claim, remote_id, state=state, receipt=receipt
        )

    def select(self, remote_id: str) -> None:
        """Add a file to the run, unless it is there already."""
        if self.repository.item(self.run_id, remote_id) is None:
            new = "registered" if self.options.mode == "register" else "pending"
            self.save(remote_id, new, {})


def known(owner: Owner, arguments: dict[str, Any]) -> dict[str, Any]:
    """Return a page of the links recorded for a website, in the order of their addresses."""
    repository = WebIngestRepository(owner.database, create=False)
    files = repository.page(arguments["root_url"], arguments["after"], PAGE)
    return {"files": files, "more": len(files) == PAGE}


def selected(owner: Owner, arguments: dict[str, Any]) -> dict[str, Any]:
    """Return a page of the files this run selected, and how far each has got."""
    run = _Run(owner, arguments)
    files = run.repository.selection(run.run_id, arguments["after"], PAGE)
    return {"files": files, "more": len(files) == PAGE}


def select(owner: Owner, arguments: dict[str, Any]) -> dict[str, Any]:
    """Record links which were seen on the website, and select them for this run."""
    run, links = _Run(owner, arguments), arguments["links"]
    _few(links)
    for link in links:
        url = link["url"]
        if (
            normalize_http_url(url) != url
            or not run.options.accepts(url)
            or not is_within_root_scope(
                run.options.root_url, url, span_hosts=False, no_parent=True
            )
        ):
            raise ValueError("A link is not one this run asked for")
        seen = run.repository.observe(run.options.root_url, url, link["referrer"])
        run.select(seen["remote_file_id"])
    return {}


def choose(owner: Owner, arguments: dict[str, Any]) -> dict[str, Any]:
    """Select links which were recorded earlier. They aren't seen again by that."""
    run, wanted = _Run(owner, arguments), arguments["remote_ids"]
    _few(wanted)
    for remote_id in wanted:
        recorded = run.repository.file(str(UUID(remote_id)))
        if recorded is None or not run.options.accepts(recorded["remote_file_url"]):
            raise ValueError("A link is not one this run asked for")
        run.select(recorded["remote_file_id"])
    return {}


def _few(things: list[Any]) -> None:
    if not 1 <= len(things) <= MAX_LINKS:
        raise ValueError("Too many links in one step")


def discovered(owner: Owner, arguments: dict[str, Any]) -> dict[str, Any]:
    """Note that the website need not be read again to continue this run."""
    run = _Run(owner, arguments)
    run.repository.discovery_complete(run.run_id, run.claim)
    return {}


def progress(owner: Owner, arguments: dict[str, Any]) -> dict[str, Any]:
    """Keep the claim, and save how many bytes have been received altogether."""
    run = _Run(owner, arguments)
    run.repository.heartbeat(
        run.run_id,
        run.claim,
        lease_ms=lease_ms(run.options),
        received=arguments["received"],
    )
    return {}


def staged(owner: Owner, arguments: dict[str, Any]) -> dict[str, Any]:
    """Save what was downloaded, so that it need not be downloaded again."""
    run, remote_id = _Run(owner, arguments), arguments["remote_id"]
    run.item(remote_id)
    receipt, link = dict(arguments["receipt"]), run.repository.file(remote_id)
    if link is None or receipt["source_url"] != link["remote_file_url"]:
        raise ValueError("A download belongs to another link")
    if not re.fullmatch("[0-9a-f]{64}", receipt["sha256"]):
        raise ValueError("A download needs its SHA-256")
    if not 0 <= receipt["size_bytes"] <= run.options.max_file_bytes:
        raise ValueError("A download is larger than this run allows")
    run.save(remote_id, "staged", receipt)
    return {}


def _name(receipt: Mapping[str, Any]) -> str:
    path = unquote(urlsplit(receipt["source_url"]).path)
    return PurePosixPath(path).name or str(receipt["remote_file_id"])


def _destination(run: _Run) -> UUID:
    if run.options.destination is None:
        raise ValueError("This run keeps no files")
    return UUID(run.options.destination)


def plan_copy(owner: Owner, arguments: dict[str, Any]) -> dict[str, Any]:
    """Say where the Store has a downloaded file already, or should get it."""
    run = _Run(owner, arguments)
    receipt = run.receipt(arguments["remote_id"])
    exists, location = owner.storage().plan_identified_copy(
        receipt["size_bytes"],
        Digest("sha256", receipt["sha256"]),
        _destination(run),
        name=_name(receipt),
    )
    return {"exists": exists, "copy_key": location.key}


def record_copy(owner: Owner, arguments: dict[str, Any]) -> dict[str, Any]:
    """Record a file which the worker has put in the Store and read back.

    The file, its copy and the run's receipt are saved together. A copy which turned out
    to be bad is only noted as such, and the worker asks for another place.
    """
    run, remote_id = _Run(owner, arguments), arguments["remote_id"]
    receipt, found = run.receipt(remote_id), arguments["found"]
    state, sha256 = ReplicaState(found["state"]), found["sha256"]
    verified = state is ReplicaState.VERIFIED
    if verified and (found["size"], sha256) != (
        receipt["size_bytes"],
        receipt["sha256"],
    ):
        raise ValueError("A verified copy must match its download")
    name = _name(receipt)
    result = owner.storage().record_identified_copy(
        receipt["size_bytes"],
        Digest("sha256", receipt["sha256"]),
        Location(_destination(run), found["copy_key"]),
        ReplicaObservation(
            state,
            observed_size_bytes=found["size"],
            observed_digests=() if sha256 is None else (Digest("sha256", sha256),),
            checked_at=datetime.now(UTC),
            failure_reason=found["problem"],
        ),
        metadata=DigitalAssetMetadata(
            original_name=name,
            media_type=receipt.get("content_type") or mimetypes.guess_type(name)[0],
            attributes=(("web_provenance", json.dumps(receipt, sort_keys=True)),),
        ),
    )
    if not verified:
        return {"receipt": None}
    captured = {
        **receipt,
        "operation_id": str(uuid5(UUID(run.run_id), remote_id + ":" + sha256)),
        "digital_asset_id": int(result.asset_record.digital_asset_id),
        "replica_id": int(result.replica_record.replica_id),
        "asset_created": result.asset_created,
        "replica_created": result.replica_created,
        "verified": True,
    }
    run.save(remote_id, "downloaded", captured)
    return {"receipt": captured}


def failed(owner: Owner, arguments: dict[str, Any]) -> dict[str, Any]:
    """Save why a file failed. What was downloaded completely is kept for another try."""
    run, remote_id = _Run(owner, arguments), arguments["remote_id"]
    item = run.item(remote_id)
    state = item["web_ingest_item_state"]
    retained = state in {"staged", "downloaded"}
    run.repository.save_item(
        run.run_id,
        run.claim,
        remote_id,
        state=state if retained else "failed",
        receipt=run.receipt(remote_id) if retained else {},
        error=str(arguments["error"]),
    )
    return {}


def finish(owner: Owner, arguments: dict[str, Any]) -> dict[str, Any]:
    """Save the report and give up the claim."""
    run = _Run(owner, arguments)
    run.repository.finish(run.run_id, run.claim, dict(arguments["report"]))
    return {}


Kind = Literal["read", "write", "declare"]
Run = Callable[[Any, dict[str, Any]], dict[str, Any]]

# ``begin`` may add tables and uses transactions of its own; the writing ones share one.
STEPS: dict[str, tuple[Run, Kind]] = {
    "web.begin": (begin, "declare"),
    "web.known": (known, "read"),
    "web.selected": (selected, "read"),
    "web.select": (select, "write"),
    "web.choose": (choose, "write"),
    "web.discovered": (discovered, "write"),
    "web.progress": (progress, "write"),
    "web.staged": (staged, "write"),
    "web.copy.plan": (plan_copy, "read"),
    "web.copy.record": (record_copy, "write"),
    "web.failed": (failed, "write"),
    "web.finish": (finish, "write"),
}

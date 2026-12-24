"""Guide folder registration, optional managed copies, and embedded metadata ingestion."""

from pathlib import Path

from LiuXin_alpha_plugins.api.terminal.commands import TerminalCommandAPI

from LiuXin_alpha.surfaces.terminal.commands.ingest_metadata import (
    IngestMetadataCommand,
)
from LiuXin_alpha.surfaces.terminal.commands.ingest_metadata_stream import (
    submitted_job_id,
)
from LiuXin_alpha.surfaces.terminal.job_failure import job_failure


def _choice(browser, prompt, choices, *, default):
    while True:
        selection = (
            browser.prompt_text(f"{prompt} [{default}]", default=None).strip().lower()
            or default
        )
        if selection in choices:
            return choices[selection]
        browser.emit("Choose one of: " + ", ".join(choices))


def _destination(browser):
    from LiuXin_alpha.storage.api import ReplicaMode
    from LiuXin_alpha.storage.utils.store_configuration import (
        store_configuration_from_row,
    )

    stores = []
    for row in browser.db.get_all_rows("stores", iterator_return=True):
        configuration = store_configuration_from_row(row)
        if (
            configuration.read_only
            or ReplicaMode.ACTIVE not in configuration.supported_replica_modes
        ):
            continue
        if str(row["store_online_status"]).lower() == "offline":
            continue
        stores.append(
            {
                "store_uuid": str(configuration.store_uuid),
                "store_name": configuration.store_name,
                "store_root_uri": configuration.store_root_uri,
            }
        )
    browser.emit("Copy destination (originals are always kept):")
    browser.emit(
        "Configured writable stores; availability is checked when the import runs."
    )
    browser.emit(
        browser.render_table(
            ["Choice", "Store", "Location"],
            [
                [str(index), store["store_name"], store["store_root_uri"]]
                for index, store in enumerate(stores, 1)
            ]
            + [
                ["n", "Create a local managed store", "New or empty folder"],
                ["q", "Cancel", ""],
            ],
        )
    )
    choices = {str(index): store for index, store in enumerate(stores, 1)}
    selected = _choice(
        browser, "Destination", {**choices, "n": "new", "q": None}, default="n"
    )
    if selected is None:
        return None
    if selected != "new":
        return {"copy_store_uuid": str(selected["store_uuid"])}
    raw = browser.prompt_text(
        "New store folder (outside the source folder)", default=""
    ).strip()
    if not raw:
        return None
    root = Path(raw).expanduser().resolve()
    name = (
        browser.prompt_text(f"Store name [{root.name}]", default=None).strip()
        or root.name
    )
    return {"copy_root": str(root), "copy_name": name}


def _run_scan(browser, source, options):
    submitted = browser.execute_core_command(
        "ingest.disk.start",
        payload={
            "disk_path": str(source),
            "folder_options": options,
            "label": "folder import",
        },
    )
    job_id = submitted_job_id(browser, submitted)
    if not job_id:
        raise RuntimeError("Core did not return a folder import job id")
    browser.emit(f"Folder import job: {job_id}")
    completed = browser.execute_core_query(
        "jobs.result", payload={"job_id": job_id, "timeout_s": None}
    )
    execution = (completed or {}).get("execution", {})
    if not execution.get("ok", False):
        raise RuntimeError(job_failure(job_id, execution))
    return execution.get("result", {})


def _report(browser, report):
    fields = (
        "scanned_files",
        "ebook_candidates",
        "candidate_bytes",
        "skipped_files",
        "inserted_assets",
        "inserted_replicas",
        "reused_replicas",
        "copied_assets",
        "reused_copies",
    )
    browser.emit_detail_sections(
        [("Results", [(field, report.get(field, 0)) for field in fields])],
        title="Preview (no files registered or copied):"
        if report.get("preview_only")
        else "Folder import results:",
        max_cell_width=120,
    )
    errors = report.get("errors", [])
    for error in errors:
        browser.emit(f"Import error: {error}")
    if errors:
        browser.emit(
            "Preview is incomplete."
            if report.get("preview_only")
            else "Import is incomplete. Successful registrations/copies are retained; originals are unchanged."
        )


class ImportFolderCommand(TerminalCommandAPI):
    group = "ingest"
    group_aliases = ("import",)
    name = "folder"
    aliases = ("import-folder",)
    summary = "Guided folder import: in place, verified copies, or preview."
    usage = "import folder [path] (or import <path>; Tab completes folders)"
    expose_direct = True

    def execute(self, browser, args: list[str]) -> bool:
        if args in (["status"], ["cancel"]):
            activity = getattr(browser, "folder_activity", None)
            if activity is None:
                browser.emit("No background folder import in this session.")
            else:
                if args == ["cancel"]:
                    activity.cancel()
                for line in activity.lines():
                    browser.emit(line)
            return True
        background = getattr(type(browser), "start_folder_activity", None)
        current = getattr(browser, "folder_activity", None) if background else None
        if current is not None and current.active:
            raise ValueError(
                "A folder import is already running; use import folder status or cancel"
            )
        if len(args) > 1:
            raise ValueError(f"Usage: {self.usage}; quote paths containing spaces")
        raw = args[0] if args else browser.prompt_text("Folder to import", default="")
        if not raw.strip():
            browser.emit("Import cancelled.")
            return True
        source = Path(raw).expanduser().resolve(strict=True)
        if not source.is_dir():
            raise ValueError(f"Not a folder: {source}")
        browser.emit(f"Import folder: {source}")
        browser.emit(
            "Includes subfolders and recognised ebook formats; skips symlinks. Never moves or deletes originals."
        )
        browser.emit(
            browser.render_table(
                ["Choice", "Action"],
                [
                    ["1 / a", "Register ebooks in place"],
                    ["2 / b", "Register in place and keep verified copies in a store"],
                    ["3 / c", "Preview ebook counts and sizes only"],
                    ["q", "Cancel"],
                ],
            )
        )
        mode = _choice(
            browser,
            "Import mode",
            {
                "1": "place",
                "a": "place",
                "2": "copy",
                "b": "copy",
                "3": "preview",
                "c": "preview",
                "q": "cancel",
            },
            default="1",
        )
        if mode == "cancel":
            browser.emit("Import cancelled.")
            return True
        options = {"preview_only": mode == "preview"}
        if mode == "copy":
            destination = _destination(browser)
            if destination is None:
                browser.emit("Import cancelled.")
                return True
            options.update(destination)
        metadata = "none"
        if mode != "preview":
            browser.emit(
                "Metadata: 1 = add books now; 2 = write a review plan; 3 = register files only"
            )
            browser.emit(
                "Metadata includes all unattached files in this source store, including earlier imports."
            )
            metadata = _choice(
                browser,
                "Metadata action",
                {"1": "stream", "2": "dry-run", "3": "none"},
                default="1",
            )
            browser.emit(f"Source: {source}; mode: {mode}; metadata: {metadata}")
            if mode == "copy":
                browser.emit(
                    f"Copy destination: {options.get('copy_root') or options['copy_store_uuid']}"
                )
            if not browser.prompt_yes_no("Proceed with this import?", default=False):
                browser.emit("Import cancelled; nothing registered or copied.")
                return True
        if background is not None:
            browser.start_folder_activity(source, options, metadata)
            return True
        report = _run_scan(browser, source, options)
        _report(browser, report)
        if mode != "preview" and metadata != "none" and not report.get("errors"):
            rows = browser.db.search("stores", "store_uuid", report["store_uuid"])
            if len(rows) != 1:
                raise RuntimeError(
                    "Files imported, but the source store could not be resolved for metadata ingestion"
                )
            IngestMetadataCommand().execute(
                browser, [str(rows[0]["store_id"]), f"--{metadata}"]
            )
        elif report.get("errors"):
            browser.emit(
                "Metadata was not started. Review the errors, then retry this import."
            )
        return True

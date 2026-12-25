"""Explicit live promotion check: one record, previewed and promoted twice through Core.

Uses the same switches and request audit as ``live_services_probe``. A throwaway
SQLite catalogue in the given directory receives the Work; nothing else is written.
Requests: one search (or browse), then one record read each for the preview,
the promotion and the repeat.
"""

import json
import sys
from pathlib import Path

try:
    from tests.providers import live_services_probe as live
except ModuleNotFoundError:  # Run as a script from its own folder.
    import live_services_probe as live

REQUEST_LIMIT = 6
PROCESS_TIMEOUT = 150
QUERY = "Pride and Prejudice"


def run(directory: Path) -> dict:
    service = live.selected_service()
    requests = live.request_budget(REQUEST_LIMIT)
    provider = live.open_live_provider(service, directory)

    from LiuXin_alpha.core.factory import create_core
    from LiuXin_alpha.databases import entity_sources

    core = create_core(
        database_path=directory / "library.sqlite",
        create=True,
        providers=(provider,),
        enable_maintenance=False,
        enable_storage_manager=False,
    )
    try:
        if service == "opds":
            page = core.query("providers.browse", {"provider_id": "live", "limit": 1})
        else:
            page = core.query(
                "providers.search",
                {"provider_id": "live", "query": QUERY, "limit": 1},
            )
        if not page["items"]:
            raise RuntimeError("Live source returned no record to promote.")
        ref = page["items"][0]["ref"]
        preview = core.query("providers.promote.preview", {"ref": ref})
        created = core.command(
            "providers.promote",
            {"ref": ref, "expected_revision": preview["revision"]},
        )
        again = core.command("providers.promote", {"ref": ref})
        work_id = created["work_id"]
        catalog = core.services.catalog
        work = catalog.works.get(work_id)
        with core.database.macros.read_transaction() as connection:
            links = entity_sources.for_record(
                connection, ref["provider_id"], ref["kind"], ref["external_id"]
            )
            credits = connection.execute(
                "SELECT count(*) FROM agent_work_links"
                " WHERE agent_work_link_work_id = ?",
                (work_id,),
            ).fetchone()[0]
        return {
            "provider": service,
            "record_kind": ref["kind"],
            "outcomes": [preview["outcome"], created["outcome"], again["outcome"]],
            "same_ids": (again["work_id"], again["expression_id"])
            == (work_id, created["expression_id"]),
            "work_title": None if work is None else work["work_title"],
            "proposed_title": preview["proposal"]["title"],
            "authors": [item["decision"] for item in preview["authors"]],
            "credits": credits,
            "language": None
            if created["language"] is None
            else created["language"]["value"],
            "has_description": created["proposal"]["description"] is not None,
            "flags": created["flags"],
            "not_stored_fields": sorted(
                {line.split(":", 1)[0] for line in created["not_stored"]}
            ),
            "links": [(link.entity_type, link.revision) for link in links],
            "requests": len(requests),
        }
    finally:
        core.shutdown()
        close = getattr(provider, "close", None)
        if close is not None:
            close()


if __name__ == "__main__":
    try:
        print(json.dumps(run(Path(sys.argv[1])), sort_keys=True))
    except Exception as error:
        # Third-party exceptions can retain URLs/API keys; report only their class,
        # plus the message of errors built from sanitized Provider errors.
        from LiuXin_alpha.core.errors import CoreDispatchError, CoreError
        from LiuXin_alpha.providers.api import ProviderError

        report = {"failed": type(error).__name__}
        if isinstance(error, CoreError):
            report["code"] = error.code
        if isinstance(error, (ProviderError, CoreDispatchError)):
            report["detail"] = str(error)
        print(json.dumps(report), file=sys.stderr)
        raise SystemExit(1) from None

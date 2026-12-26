"""Background orchestration never waits for a running worker or repeats a submission."""

from unittest.mock import Mock

from LiuXin_alpha.surfaces.terminal.folder_activity import FolderActivity


def activity(metadata="stream"):
    browser = Mock()
    browser.execute_core_command.return_value = {"command_id": "accepted"}
    return browser, FolderActivity(browser, "/books", {}, metadata)


def test_delayed_receipt_and_poll_failure_do_not_resubmit():
    browser, task = activity()
    browser.execute_core_query.side_effect = [
        TimeoutError("offline"),
        {},
        {"job_id": "job"},
        {"job": {"execution": None}},
    ]
    for _ in range(3):
        task.poll()
    assert task.active
    assert browser.execute_core_command.call_count == 1
    assert task.job_id == "job"
    assert all(
        call.args[0] != "jobs.result"
        for call in browser.execute_core_query.call_args_list
    )


def test_cancel_resolves_receipt_before_cancelling_and_waits_for_terminal():
    browser, task = activity()
    task.cancel()
    browser.execute_core_query.side_effect = [
        {},
        {"job_id": "job"},
        {"job": {"execution": None}},
    ]
    task.poll()
    assert browser.execute_core_command.call_count == 1
    task.poll()
    browser.execute_core_command.assert_called_with(
        "jobs.cancel", payload={"job_id": "job"}
    )
    assert task.active
    browser.execute_core_query.side_effect = [
        {"job": {"execution": {"ok": False}}},
        {"execution": {"ok": False, "aborted": True}},
    ]
    task.poll()
    browser.execute_core_command.return_value = {}
    task.poll()
    assert not task.active
    assert task.stage == "Cancelled"


def test_apply_submits_durable_work_and_failure_never_replays_submission():
    browser, task = activity()
    task.receipt = {}
    task.phase = "apply"
    task.planned = {"report_path": "/tmp/test-plan.json"}
    browser.execute_core_command.return_value = {"command_id": "application"}
    task.poll()
    assert task.phase == "apply_wait"
    assert task.books_created == 0
    assert (
        browser.execute_core_command.call_args.args[0] == "ingest.metadata.apply.start"
    )
    task.phase = "apply"
    task.receipt = {}
    browser.execute_core_command.side_effect = RuntimeError("response lost")
    task.poll()
    count = browser.execute_core_command.call_count
    task.poll()
    assert browser.execute_core_command.call_count == count
    assert not task.active
    assert "Inspect reports" in task.error


def test_close_does_not_schedule_metadata_and_preserves_receipt():
    browser, task = activity()
    browser.execute_core_query.return_value = {"job_id": "job"}
    task.close()
    browser.execute_core_command.assert_called_with(
        "jobs.cancel", payload={"job_id": "job"}
    )
    task.poll()
    assert task.receipt == {"command_id": "accepted"}
    assert not task.active


def test_refresh_retries_only_refresh_after_committed_scan():
    browser, task = activity("none")
    task.receipt = {}
    task.scan = {"store_uuid": "store"}
    task.phase = "refresh"
    browser.execute_core_command.side_effect = [RuntimeError("busy"), {"store_id": 1}]
    task.poll()
    assert task.active
    task.poll()
    assert not task.active
    assert task.changed
    assert all(
        c.args[0] == "ingest.folder.refresh"
        for c in browser.execute_core_command.call_args_list[1:]
    )


def test_finished_batch_advances_folder_cursor_without_replaying_plan():
    browser, task = activity()
    task.receipt = {}
    task.phase = "apply"
    task.planned = {
        "report_path": "/tmp/plan.json",
        "last_folder": "folder-a",
        "summary": {"files_skipped": {"over_limit": 1}},
    }
    browser.execute_core_command.return_value = {"job_id": "application"}
    task.poll()
    browser.execute_core_query.side_effect = [
        {"job": {"execution": {"ok": True}}},
        {"execution": {"ok": True, "result": {"summary": {"works_created": 2}}}},
    ]
    task.poll()
    assert task.phase == "plan_submit"
    assert task.after_folder == "folder-a"
    browser.execute_core_command.return_value = {"command_id": "next-plan"}
    task.poll()
    assert task.phase == "plan"
    assert (
        browser.execute_core_command.call_args.kwargs["payload"]["after_folder"]
        == "folder-a"
    )


def test_preview_reports_counts_and_does_not_schedule_metadata():
    browser, task = activity("none")
    task.receipt = {"job_id": "preview"}
    browser.execute_core_query.side_effect = [
        {"job": {"execution": {"ok": True}}},
        {
            "execution": {
                "ok": True,
                "result": {
                    "preview_only": True,
                    "scanned_files": 9,
                    "ebook_candidates": 3,
                    "candidate_bytes": 42,
                },
            }
        },
    ]
    task.poll()
    browser.execute_core_command.return_value = {}
    task.poll()
    assert not task.active
    assert any("ebooks: 3; bytes: 42" in line for line in task.lines())
    assert task.batch == 0


def test_cancelled_review_plan_is_not_reported_as_ready():
    browser, task = activity("dry-run")
    task.phase = "plan"
    task.receipt = {"job_id": "plan"}
    task.cancel()
    browser.execute_core_query.side_effect = [
        {"job": {"execution": {"ok": True}}},
        {"execution": {"ok": True, "result": {"report_path": "/tmp/plan.json"}}},
    ]
    task.poll()
    assert task.stage == "Cancelled"
    assert not task.active


def test_batch_whose_books_all_failed_is_shown_and_later_folders_still_run():
    browser, task = activity()
    task.receipt = {"job_id": "application"}
    task.phase = "apply_wait"
    task.planned = {
        "last_folder": "folder-a",
        "summary": {"files_skipped": {"over_limit": 1}},
    }
    failed = {"index": 1, "title": "Bad", "outcome": "failed", "reason": "disk on fire"}
    browser.execute_core_query.side_effect = [
        {"job": {"execution": {"ok": False}}},
        {
            "execution": {
                "ok": False,
                "error": "No books were added",
                "result": {
                    "summary": {"works_created": 0, "outcomes": {"failed": 1}},
                    "books": [failed],
                    "report_path": "/tmp/report.json",
                },
            }
        },
    ]
    task.poll()
    assert task.active and task.phase == "plan_submit"
    assert task.after_folder == "folder-a"
    shown = "\n".join(task.lines())
    assert "No books were added" in shown
    assert "disk on fire" in shown and "/tmp/report.json" in shown


def test_application_which_failed_without_trying_books_still_stops_the_import():
    browser, task = activity()
    task.receipt = {"job_id": "application"}
    task.phase = "apply_wait"
    browser.execute_core_query.side_effect = [
        {"job": {"execution": {"ok": False}}},
        {"execution": {"ok": False, "error": "Reviewed plan changed"}},
    ]
    task.poll()
    browser.execute_core_command.return_value = {"store_id": 1}
    task.poll()
    assert not task.active
    assert task.stage == "Incomplete"

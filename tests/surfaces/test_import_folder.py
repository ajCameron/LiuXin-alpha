"""The folder wizard obtains choices and confirmation before mutating the catalogue."""

from unittest.mock import Mock

import pytest

from LiuXin_alpha.surfaces.terminal.commands.import_folder import ImportFolderCommand


def host(answers, *, confirm=True, report=None):
    browser = Mock()
    browser.prompt_text.side_effect = answers
    browser.prompt_yes_no.return_value = confirm
    browser.db.get_all_rows.return_value = []
    browser.execute_core_command.return_value = {"job_id": "import-1"}
    browser.execute_core_query.return_value = {
        "execution": {"ok": True, "result": report or {"store_uuid": "source"}}
    }
    return browser


@pytest.mark.parametrize("answers,confirm", [(["q"], True), (["1", "3"], False)])
def test_cancel_does_not_submit(tmp_path, answers, confirm):
    browser = host(answers, confirm=confirm)
    assert ImportFolderCommand().execute(browser, [str(tmp_path)])
    browser.execute_core_command.assert_not_called()


def test_preview_has_no_metadata_or_confirmation(tmp_path):
    browser = host(["3"], report={"preview_only": True})
    ImportFolderCommand().execute(browser, [str(tmp_path)])
    payload = browser.execute_core_command.call_args.kwargs["payload"]
    assert payload["folder_options"] == {"preview_only": True}
    browser.prompt_yes_no.assert_not_called()
    browser.db.search.assert_not_called()


def test_invalid_choice_reprompts_and_register_only(tmp_path):
    browser = host(["oops", "a", "3"])
    ImportFolderCommand().execute(browser, [str(tmp_path)])
    assert browser.prompt_text.call_count == 3
    assert all(
        call.kwargs["default"] is None for call in browser.prompt_text.call_args_list
    )
    assert browser.execute_core_command.call_count == 1
    browser.db.search.assert_not_called()


@pytest.mark.parametrize("choice,option", [("1", "--stream"), ("2", "--dry-run")])
def test_metadata_choice_handoff(tmp_path, monkeypatch, choice, option):
    browser = host(["1", choice])
    browser.db.search.return_value = [{"store_id": 7}]
    execute = Mock()
    monkeypatch.setattr(
        "LiuXin_alpha.surfaces.terminal.commands.import_folder.IngestMetadataCommand.execute",
        execute,
    )
    ImportFolderCommand().execute(browser, [str(tmp_path)])
    execute.assert_called_once_with(browser, ["7", option])


def test_scan_errors_skip_metadata(tmp_path, monkeypatch):
    browser = host(["1", "1"], report={"errors": ["unreadable file"]})
    execute = Mock()
    monkeypatch.setattr(
        "LiuXin_alpha.surfaces.terminal.commands.import_folder.IngestMetadataCommand.execute",
        execute,
    )
    ImportFolderCommand().execute(browser, [str(tmp_path)])
    execute.assert_not_called()
    assert any("unreadable file" in str(call) for call in browser.emit.call_args_list)


def test_new_store_is_only_requested_after_confirmation(tmp_path):
    browser = host(["2", "n", str(tmp_path / "store"), "Shelf", "3"], confirm=False)
    browser.execute_core_query.return_value = {"stores": []}
    ImportFolderCommand().execute(browser, [str(tmp_path)])
    browser.execute_core_command.assert_not_called()
    assert not (tmp_path / "store").exists()


def test_failure_includes_job_diagnostics(tmp_path):
    browser = host(["1", "3"])
    browser.execute_core_query.return_value = {
        "execution": {"ok": False, "traceback": "permission denied"}
    }
    with pytest.raises(RuntimeError, match="permission denied"):
        ImportFolderCommand().execute(browser, [str(tmp_path)])


def test_select_existing_writable_store(tmp_path):
    browser = host(["2", "1", "3"])
    writable = {
        "store_uuid": "00000000-0000-0000-0000-000000000123",
        "store_name": "Shelf",
        "store_root_uri": "/books",
        "store_kind": "filesystem",
        "store_is_read_only": 0,
        "store_online_status": "online",
    }
    readonly = {**writable, "store_is_read_only": 1}
    browser.db.get_all_rows.return_value = [readonly, writable]
    ImportFolderCommand().execute(browser, [str(tmp_path)])
    payload = browser.execute_core_command.call_args.kwargs["payload"]
    assert payload["folder_options"] == {
        "preview_only": False,
        "copy_store_uuid": writable["store_uuid"],
    }


def test_new_store_request_after_confirmation(tmp_path):
    destination = tmp_path.parent / "new-store"
    browser = host(["2", "n", str(destination), "Shelf", "3"])
    ImportFolderCommand().execute(browser, [str(tmp_path)])
    payload = browser.execute_core_command.call_args.kwargs["payload"]
    assert payload["folder_options"]["copy_root"] == str(destination)
    assert payload["folder_options"]["copy_name"] == "Shelf"


def test_bad_path_does_not_prompt_or_submit(tmp_path):
    browser = host([])
    with pytest.raises(FileNotFoundError):
        ImportFolderCommand().execute(browser, [str(tmp_path / "missing")])
    browser.prompt_text.assert_not_called()
    browser.execute_core_command.assert_not_called()

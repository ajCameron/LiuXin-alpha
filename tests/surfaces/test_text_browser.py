"""
Provide test text browser utility behavior.

The module keeps compatibility policy, normalization and resource ownership explicit
for callers.

Example:
    Exercise test text browser through a consuming regression::

        python -m pytest -q tests/surfaces/test_text_browser.py
"""
from __future__ import annotations

import builtins
import io
import signal
from contextlib import contextmanager
from pathlib import Path

import pytest

from LiuXin_alpha.core import workflow_jobs as core_workflow_jobs
from LiuXin_alpha.core.library_services import LibraryServices
from LiuXin_alpha.databases.database import Database
from LiuXin_alpha.databases.row import Row
from LiuXin_alpha.ingest.sources.wget_utils import WgetResult
from LiuXin_alpha.library.library import Library
from LiuXin_alpha.metadata.standardization import (
    make_tag_search_term,
    make_title_search_term,
    standardize_genre,
)
from LiuXin_alpha.storage.store_backend_plugins.native_html_readonly import (
    native_html_storage_backend as native_html_backend_module,
)
from LiuXin_alpha.storage.store_backend_plugins.rclone_http_readonly import (
    rclone_http_storage_backend as rclone_backend_module,
)
from LiuXin_alpha.storage.store_backend_plugins.wget_html_readonly import (
    wget_html_storage_backend as wget_backend_module,
)
from LiuXin_alpha.surfaces.terminal import app as terminal_app
from LiuXin_alpha.surfaces.terminal import browser as browser_module
from LiuXin_alpha.surfaces.terminal.app import main as browser_main
from LiuXin_alpha.surfaces.terminal.browser import TextDatabaseBrowser
from LiuXin_alpha.surfaces.terminal.browser_components import session as browser_session
from LiuXin_alpha.surfaces.terminal.commands import DEFAULT_COMMAND_CLASSES
from LiuXin_alpha.surfaces.terminal.commands import db as db_command_module
from LiuXin_alpha.surfaces.terminal.commands import off as off_commands
from LiuXin_alpha.surfaces.terminal.commands import on as on_commands
from LiuXin_alpha.surfaces.terminal.commands import sync as sync_command_module
from LiuXin_alpha.utils.jobs import JobRequest
from LiuXin_alpha.utils.jobs.manager import InMemoryJobManager
from tests.support._surface_storage_tables import ensure_surface_asset_tables
from LiuXin_alpha_plugins.terminal import TerminalLifecyclePluginBase


@contextmanager
def _open_database_with_storage(*, database_path: Path, db_type: str):
    """Yield a database while Core's owner manages its storage graph."""

    with LibraryServices.open(
        database_path=database_path,
        db_type=db_type,
        create=True,
        backup=False,
        storage_startup_on_add=False,
        enable_maintenance=False,
    ) as lifecycle:
        yield lifecycle.database


def _disable_rclone_streaming(*_args, **_kwargs):
    """
    Force tests with an injected JSON runner down the legacy runner seam.

    Example:
        Exercise  disable rclone streaming through a consuming regression::

            python -m pytest -q tests/surfaces/test_text_browser.py


    :param _args: Value supplied for args under the utility contract.
    :param _kwargs: Value supplied for kwargs under the utility contract.
    :return: None; the operation mutates state, writes output or performs cleanup in
        place.
    """

    raise RuntimeError("streaming process intentionally unavailable in this test")


def _preferred_tag_table(db: Database) -> str:
    """
    Perform the preferred tag table operation under explicit file-format and conversion rules.

    Example:
        Exercise  preferred tag table through a consuming regression::

            python -m pytest -q tests/surfaces/test_text_browser.py


    :param db: Value supplied for db under the utility contract.
    :return: The normalized value, metadata record, path, stream result or collection
        described above.
    """
    tables = set(db.get_tables())
    if "tags" in tables:
        return "tags"
    if "labels" in tables:
        return "labels"
    pytest.fail("Schema has neither labels nor tags table")


def _search_tag_rows(db: Database, tag_text: str):
    """
    Perform the search tag rows operation under explicit file-format and conversion rules.

    Example:
        Exercise  search tag rows through a consuming regression::

            python -m pytest -q tests/surfaces/test_text_browser.py


    :param db: Value supplied for db under the utility contract.
    :param tag_text: Value supplied for tag text under the utility contract.
    :return: The normalized value, metadata record, path, stream result or collection
        described above.
    """
    table = _preferred_tag_table(db)
    norm = db.derive_identity_value(table, "tag" if table == "tags" else "label_text", tag_text)
    if table == "tags":
        return "tags", db.search("tags", "tag_phash", norm)
    return "labels", db.search("labels", "label_text_norm", norm)


@contextmanager
def _durable_browser(
    db_path: Path, driver_spec, *, browser_class: type | None = None, **kwargs
):
    """
    Open an owned Core with its durable jobs ledger and a text browser over it.

    Store syncs and workflows are durable submissions, which need a Core that owns
    its catalogue connection; a borrowed open Database has no ledger. The caller's
    Database may stay open for setup and assertions. Jobs run on the ledger's
    worker thread, so module-level patches of ``core_workflow_jobs`` apply.

    :param db_path: SQLite catalogue already created by the test.
    :param driver_spec: Pytest database-driver specification for that catalogue.
    :param browser_class: TextDatabaseBrowser subclass to construct; the default is the base class.
    :param kwargs: Further TextDatabaseBrowser options, such as ``output``.
    :return: Context yielding ``(browser, core)``; Core shuts down on exit.
    """
    from LiuXin_alpha.core.factory import create_core

    browser_class = browser_class or TextDatabaseBrowser
    core = create_core(
        database_path=db_path,
        db_type=driver_spec.db_type,
        storage_startup_on_add=False,
    )
    try:
        yield browser_class(core, **kwargs), core
    finally:
        core.shutdown()


def _native_replica_keys(db_path: Path, driver_spec) -> set[str]:
    """
    Read native Replica location keys through a fresh Core over the catalogue.

    Disk scans record hashed Assets and Replica locations rather than legacy files
    rows, and run in the durable worker's own library graph, so a new Core reads
    the committed result. Close the browser's Core first: a catalogue has one owner.

    :param db_path: SQLite catalogue the scan wrote to.
    :param driver_spec: Pytest database-driver specification for that catalogue.
    :return: Store-relative keys of every Replica in the catalogue.
    """
    from LiuXin_alpha.core.factory import create_core

    with create_core(
        database_path=db_path,
        db_type=driver_spec.db_type,
        start_jobs=False,
        enable_maintenance=False,
    ) as check:
        return {
            replica.location.key
            for replica in check.library.storage.iter_replica_records()
        }


def _insert_file_rows(db: Database, store_id: int, keys: list[str]) -> None:
    """
    Record legacy files rows for a Store, as the store list/show/files commands read them.

    :param db: Open fixture database with the surface asset tables.
    :param store_id: Legacy Store row ID that owns the files.
    :param keys: Store-relative storage keys, one row each.
    """
    for key in keys:
        db.macros.insert_row(
            "files",
            {
                "file_store_id": int(store_id),
                "file_storage_key": key,
                "file_name": key.rsplit("/", 1)[-1],
            },
        )


def _insert_store_row(
    db: Database,
    *,
    name: str,
    kind: str,
    root_uri: str,
    access_protocol: str = "file",
    is_read_only: int = 0,
    online_status: str = "online",
) -> int:
    """
    Perform the insert store row operation under explicit file-format and conversion rules.

    Example:
        Exercise  insert store row through a consuming regression::

            python -m pytest -q tests/surfaces/test_text_browser.py


    :param db: Value supplied for db under the utility contract.
    :param name: Field, file, function or resource name addressed by the operation.
    :param kind: Value supplied for kind under the utility contract.
    :param root_uri: Value supplied for root uri under the utility contract.
    :param access_protocol: Value supplied for access protocol under the utility
        contract.
    :param is_read_only: Value supplied for is read only under the utility contract.
    :param online_status: Value supplied for online status under the utility contract.
    :return: The normalized value, metadata record, path, stream result or collection
        described above.
    """
    ensure_surface_asset_tables(db, include_file_store_links=True)
    row = Row.from_idless_row_dict(
        db,
        row_dict={
            "store_name": name,
            "store_kind": kind,
            "store_access_protocol": access_protocol,
            "store_root_uri": root_uri,
            "store_is_read_only": int(is_read_only),
            "store_online_status": online_status,
        },
        table="stores",
    )
    return int(row["store_id"])


def _insert_folder_row(
    db: Database,
    *,
    store_id: int,
    name: str = "root",
    relpath: str = "root",
) -> int:
    """
    Perform the insert folder row operation under explicit file-format and conversion rules.

    Example:
        Exercise  insert folder row through a consuming regression::

            python -m pytest -q tests/surfaces/test_text_browser.py


    :param db: Value supplied for db under the utility contract.
    :param store_id: Value supplied for store id under the utility contract.
    :param name: Field, file, function or resource name addressed by the operation.
    :param relpath: Value supplied for relpath under the utility contract.
    :return: The normalized value, metadata record, path, stream result or collection
        described above.
    """
    row = Row.from_idless_row_dict(
        db,
        row_dict={
            "folder_store_id": int(store_id),
            "folder_name": name,
            "folder_relpath": relpath,
        },
        table="folders",
    )
    return int(row["folder_id"])


class _PanelAwareBrowser(TextDatabaseBrowser):
    """
    Provide the panelawarebrowser contract for validated ebook processing.

    Example:
        Exercise  PanelAwareBrowser through a consuming regression::

            python -m pytest -q tests/surfaces/test_text_browser.py
    """
    def __init__(self, *args, **kwargs) -> None:
        """
        Initialize and validate the panelawarebrowser state.

        Example:
            Exercise  PanelAwareBrowser.  init   through a consuming regression::

                python -m pytest -q tests/surfaces/test_text_browser.py


        :param args: Positional values forwarded to the compatibility implementation.
        :param kwargs: Keyword values forwarded to the compatibility implementation.
        :return: None; validated state is stored on the receiving object.
        """
        super().__init__(*args, **kwargs)
        self.panel_job_id: str | None = None
        self.panel_attach_calls = 0
        self.panel_detach_calls = 0
        self.telemetry_tables: tuple[str, ...] | None = None
        self.telemetry_attach_calls = 0
        self.telemetry_detach_calls = 0

    def supports_job_output_panel(self) -> bool:
        """
        Perform the supports job output panel operation under explicit file-format and conversion rules.

        Example:
            Exercise  PanelAwareBrowser.supports job output panel through a consuming regression::

                python -m pytest -q tests/surfaces/test_text_browser.py


        :return: The normalized value, metadata record, path, stream result or collection
            described above.
        """
        return True

    def attach_job_output_panel(self, job_id: str) -> bool:
        """
        Perform the attach job output panel operation under explicit file-format and conversion rules.

        Example:
            Exercise  PanelAwareBrowser.attach job output panel through a consuming regression::

                python -m pytest -q tests/surfaces/test_text_browser.py


        :param job_id: Value supplied for job id under the utility contract.
        :return: The normalized value, metadata record, path, stream result or collection
            described above.
        """
        self.panel_attach_calls += 1
        self.panel_job_id = str(job_id).strip() or None
        return True

    def detach_job_output_panel(self) -> bool:
        """
        Perform the detach job output panel operation under explicit file-format and conversion rules.

        Example:
            Exercise  PanelAwareBrowser.detach job output panel through a consuming regression::

                python -m pytest -q tests/surfaces/test_text_browser.py


        :return: The normalized value, metadata record, path, stream result or collection
            described above.
        """
        self.panel_detach_calls += 1
        had = self.panel_job_id is not None
        self.panel_job_id = None
        return had

    def supports_telemetry_panel(self) -> bool:
        """
        Perform the supports telemetry panel operation under explicit file-format and conversion rules.

        Example:
            Exercise  PanelAwareBrowser.supports telemetry panel through a consuming regression::

                python -m pytest -q tests/surfaces/test_text_browser.py


        :return: The normalized value, metadata record, path, stream result or collection
            described above.
        """
        return True

    def attach_telemetry_panel(self, tables=None) -> bool:
        """
        Perform the attach telemetry panel operation under explicit file-format and conversion rules.

        Example:
            Exercise  PanelAwareBrowser.attach telemetry panel through a consuming regression::

                python -m pytest -q tests/surfaces/test_text_browser.py


        :param tables: Value supplied for tables under the utility contract.
        :return: The normalized value, metadata record, path, stream result or collection
            described above.
        """
        self.telemetry_attach_calls += 1
        self.telemetry_tables = tuple(str(one) for one in (tables or ()))
        return True

    def detach_telemetry_panel(self) -> bool:
        """
        Perform the detach telemetry panel operation under explicit file-format and conversion rules.

        Example:
            Exercise  PanelAwareBrowser.detach telemetry panel through a consuming regression::

                python -m pytest -q tests/surfaces/test_text_browser.py


        :return: The normalized value, metadata record, path, stream result or collection
            described above.
        """
        self.telemetry_detach_calls += 1
        had = self.telemetry_tables is not None
        self.telemetry_tables = None
        return had


def test_text_browser_session_basic_browsing(driver_spec, tmp_path: Path) -> None:
    """
    Perform the test text browser session basic browsing operation under explicit file-format and conversion rules.

    Example:
        Exercise test text browser session basic browsing through a consuming regression::

            python -m pytest -q tests/surfaces/test_text_browser.py


    :param driver_spec: Value supplied for driver spec under the utility contract.
    :param tmp_path: Value supplied for tmp path under the utility contract.
    :return: None; the operation mutates state, writes output or performs cleanup in
        place.
    """
    db_path = tmp_path / "browser_session.sqlite"
    output = io.StringIO()

    with Database(
        metadata={"database_path": str(db_path)},
        db_type=driver_spec.db_type,
        create=True,
        backup=False,
        storage_startup_on_add=False,
    ) as db:
        store_id = _insert_store_row(
            db,
            name="browser_store",
            kind="on_disk_existing_managed_drive",
            root_uri=str(tmp_path / "store_root"),
        )

        shell = TextDatabaseBrowser(db, page_size=5, output=output)
        assert shell.execute_line("tables")
        assert shell.execute_line("use stores")
        assert shell.execute_line("schema")
        assert shell.execute_line("count")
        assert shell.execute_line("browse 5 0")
        assert shell.execute_line("search stores store_name browser_store 5")
        assert shell.execute_line("search stores browser_store --limit 5")
        assert shell.execute_line("row stores {}".format(store_id))
        assert shell.execute_line("summary 3")
        assert shell.execute_line("pagesize 3")
        assert shell.page_size == 3

    rendered = output.getvalue()
    assert "stores" in rendered
    assert "Current table: stores" in rendered
    assert "Schema for stores" in rendered
    assert "store_name" in rendered
    assert "browser_store" in rendered
    assert "Search stores.store_name" in rendered
    assert "Search stores contains 'browser_store'" in rendered
    assert "Summary: matches_total=" in rendered
    assert "Summary: scanned_rows=" in rendered
    assert "Database summary" in rendered
    assert "Largest tables" in rendered


def test_text_browser_main_non_interactive(driver_spec, tmp_path: Path, capsys) -> None:
    """
    Perform the test text browser main non interactive operation under explicit file-format and conversion rules.

    Example:
        Exercise test text browser main non interactive through a consuming regression::

            python -m pytest -q tests/surfaces/test_text_browser.py


    :param driver_spec: Value supplied for driver spec under the utility contract.
    :param tmp_path: Value supplied for tmp path under the utility contract.
    :param capsys: Value supplied for capsys under the utility contract.
    :return: None; the operation mutates state, writes output or performs cleanup in
        place.
    """
    db_path = tmp_path / "browser_main.sqlite"

    with Database(
        metadata={"database_path": str(db_path)},
        db_type=driver_spec.db_type,
        create=True,
        backup=False,
        storage_startup_on_add=False,
    ) as db:
        _insert_store_row(
            db,
            name="main_store",
            kind="on_disk_existing_managed_drive",
            root_uri=str(tmp_path / "store_root"),
        )

    rc = browser_main(
        [
            "--database",
            str(db_path),
            "--db-type",
            driver_spec.db_type,
            "--command",
            "tables",
            "--command",
            "use stores",
            "--command",
            "browse 1 0",
            "--command",
            "summary 2",
        ]
    )
    assert rc == 0

    out = capsys.readouterr().out
    assert "stores" in out
    assert "Current table: stores" in out
    assert "Browsing stores rows" in out
    assert "Database summary" in out


def test_text_browser_parser_accepts_windowed_mode_options() -> None:
    """
    Perform the test text browser parser accepts windowed mode options operation under explicit file-format and conversion rules.

    Example:
        Exercise test text browser parser accepts windowed mode options through a consuming regression::

            python -m pytest -q tests/surfaces/test_text_browser.py


    :return: None; the operation mutates state, writes output or performs cleanup in
        place.
    """
    parser = terminal_app.build_parser()
    args = parser.parse_args(
        [
            "--database",
            "library.sqlite",
            "--ui-mode",
            "windowed",
            "--windowed-status-refresh-s",
            "2.5",
            "--windowed-status-height",
            "11",
            "--windowed-job-panel-height",
            "12",
            "--windowed-telemetry-panel-height",
            "13",
        ]
    )
    assert args.database == "library.sqlite"
    assert args.ui_mode == "windowed"
    assert args.windowed_status_refresh_s == pytest.approx(2.5)
    assert args.windowed_status_height == 11
    assert args.windowed_job_panel_height == 12
    assert args.windowed_telemetry_panel_height == 13


def test_text_browser_main_windowed_mode_dispatches(driver_spec, tmp_path: Path, monkeypatch) -> None:
    """
    Perform the test text browser main windowed mode dispatches operation under explicit file-format and conversion rules.

    Example:
        Exercise test text browser main windowed mode dispatches through a consuming regression::

            python -m pytest -q tests/surfaces/test_text_browser.py


    :param driver_spec: Value supplied for driver spec under the utility contract.
    :param tmp_path: Value supplied for tmp path under the utility contract.
    :param monkeypatch: Value supplied for monkeypatch under the utility contract.
    :return: The normalized value, metadata record, path, stream result or collection
        described above.
    """
    db_path = tmp_path / "windowed_mode.sqlite"
    history_path = tmp_path / "windowed_history.txt"
    observed: dict[str, object] = {}

    def _fake_run_windowed(core, **kwargs):
        """
        Perform the fake run windowed operation under explicit file-format and conversion rules.

        Example:
            Exercise test text browser main windowed mode dispatches. fake run windowed through a consuming regression::

                python -m pytest -q tests/surfaces/test_text_browser.py


        :param core: Value supplied for core under the utility contract.
        :param kwargs: Keyword values forwarded to the compatibility implementation.
        :return: The normalized value, metadata record, path, stream result or collection
            described above.
        """
        observed["database_path"] = str(
            core.query("database.info")
            .get("metadata", {})
            .get("database_path", "")
        )
        observed.update(kwargs)
        return 17

    monkeypatch.setattr(terminal_app, "run_windowed_text_browser", _fake_run_windowed)

    rc = browser_main(
        [
            "--database",
            str(db_path),
            "--db-type",
            driver_spec.db_type,
            "--ui-mode",
            "windowed",
            "--page-size",
            "33",
            "--windowed-status-refresh-s",
            "2.5",
            "--windowed-status-height",
            "11",
            "--windowed-job-panel-height",
            "12",
            "--windowed-telemetry-panel-height",
            "13",
            "--history-file",
            str(history_path),
        ]
    )
    assert rc == 17
    assert observed["database_path"] == str(db_path)
    assert observed["page_size"] == 33
    assert observed["history_file"] == str(history_path)
    assert observed["status_refresh_s"] == pytest.approx(2.5)
    assert observed["status_height"] == 11
    assert observed["job_panel_height"] == 12
    assert observed["telemetry_panel_height"] == 13


def test_text_browser_main_command_mode_overrides_windowed(driver_spec, tmp_path: Path, monkeypatch, capsys) -> None:
    """
    Perform the test text browser main command mode overrides windowed operation under explicit file-format and conversion rules.

    Example:
        Exercise test text browser main command mode overrides windowed through a consuming regression::

            python -m pytest -q tests/surfaces/test_text_browser.py


    :param driver_spec: Value supplied for driver spec under the utility contract.
    :param tmp_path: Value supplied for tmp path under the utility contract.
    :param monkeypatch: Value supplied for monkeypatch under the utility contract.
    :param capsys: Value supplied for capsys under the utility contract.
    :return: None; the operation mutates state, writes output or performs cleanup in
        place.
    """
    db_path = tmp_path / "windowed_ignored.sqlite"

    def _unexpected_windowed(*_args, **_kwargs):
        """
        Perform the unexpected windowed operation under explicit file-format and conversion rules.

        Example:
            Exercise test text browser main command mode overrides windowed. unexpected windowed through a consuming regression::

                python -m pytest -q tests/surfaces/test_text_browser.py


        :param _args: Value supplied for args under the utility contract.
        :param _kwargs: Value supplied for kwargs under the utility contract.
        :return: None; the operation mutates state, writes output or performs cleanup in
            place.
        """
        raise AssertionError("windowed UI should not run when --command is provided")

    monkeypatch.setattr(terminal_app, "run_windowed_text_browser", _unexpected_windowed)

    rc = browser_main(
        [
            "--database",
            str(db_path),
            "--db-type",
            driver_spec.db_type,
            "--ui-mode",
            "windowed",
            "--command",
            "tables",
        ]
    )
    assert rc == 0
    out = capsys.readouterr().out
    assert "stores" in out


def test_text_browser_help_command_shows_specific_direct_command(driver_spec, tmp_path: Path) -> None:
    """
    Perform the test text browser help command shows specific direct command operation under explicit file-format and conversion rules.

    Example:
        Exercise test text browser help command shows specific direct command through a consuming regression::

            python -m pytest -q tests/surfaces/test_text_browser.py


    :param driver_spec: Value supplied for driver spec under the utility contract.
    :param tmp_path: Value supplied for tmp path under the utility contract.
    :return: None; the operation mutates state, writes output or performs cleanup in
        place.
    """
    db_path = tmp_path / "browser_help_direct.sqlite"
    output = io.StringIO()

    with Database(
        metadata={"database_path": str(db_path)},
        db_type=driver_spec.db_type,
        create=True,
        backup=False,
        storage_startup_on_add=False,
    ) as db:
        shell = TextDatabaseBrowser(db, output=output)

        assert shell.execute_line("help clear")

    rendered = output.getvalue()
    assert "Command: clear" in rendered
    assert "Usage: clear" in rendered
    assert "Aliases: cls" in rendered


def test_text_browser_help_command_shows_group_details(driver_spec, tmp_path: Path) -> None:
    """
    Perform the test text browser help command shows group details operation under explicit file-format and conversion rules.

    Example:
        Exercise test text browser help command shows group details through a consuming regression::

            python -m pytest -q tests/surfaces/test_text_browser.py


    :param driver_spec: Value supplied for driver spec under the utility contract.
    :param tmp_path: Value supplied for tmp path under the utility contract.
    :return: None; the operation mutates state, writes output or performs cleanup in
        place.
    """
    db_path = tmp_path / "browser_help_group.sqlite"
    output = io.StringIO()

    with Database(
        metadata={"database_path": str(db_path)},
        db_type=driver_spec.db_type,
        create=True,
        backup=False,
        storage_startup_on_add=False,
    ) as db:
        shell = TextDatabaseBrowser(db, output=output)

        assert shell.execute_line("help add")

    rendered = output.getvalue()
    assert "Command group: add" in rendered
    assert "Aliases: new" in rendered
    assert "add store" in rendered
    assert "Use `help add <subcommand>` for details." in rendered


def test_text_browser_help_command_shows_group_subcommand_details(driver_spec, tmp_path: Path) -> None:
    """
    Perform the test text browser help command shows group subcommand details operation under explicit file-format and conversion rules.

    Example:
        Exercise test text browser help command shows group subcommand details through a consuming regression::

            python -m pytest -q tests/surfaces/test_text_browser.py


    :param driver_spec: Value supplied for driver spec under the utility contract.
    :param tmp_path: Value supplied for tmp path under the utility contract.
    :return: None; the operation mutates state, writes output or performs cleanup in
        place.
    """
    db_path = tmp_path / "browser_help_subcommand.sqlite"
    output = io.StringIO()

    with Database(
        metadata={"database_path": str(db_path)},
        db_type=driver_spec.db_type,
        create=True,
        backup=False,
        storage_startup_on_add=False,
    ) as db:
        shell = TextDatabaseBrowser(db, output=output)

        assert shell.execute_line("help add store")

    rendered = output.getvalue()
    assert "Command: add store" in rendered
    assert "Usage: add store" in rendered
    assert "Direct names: store, new-store, new_store, add-store, add_store" in rendered
    assert "Group aliases: new" in rendered


def test_text_browser_clear_command_truncates_seekable_output(driver_spec, tmp_path: Path) -> None:
    """
    Perform the test text browser clear command truncates seekable output operation under explicit file-format and conversion rules.

    Example:
        Exercise test text browser clear command truncates seekable output through a consuming regression::

            python -m pytest -q tests/surfaces/test_text_browser.py


    :param driver_spec: Value supplied for driver spec under the utility contract.
    :param tmp_path: Value supplied for tmp path under the utility contract.
    :return: None; the operation mutates state, writes output or performs cleanup in
        place.
    """
    db_path = tmp_path / "browser_clear.sqlite"
    output = io.StringIO()

    with Database(
        metadata={"database_path": str(db_path)},
        db_type=driver_spec.db_type,
        create=True,
        backup=False,
        storage_startup_on_add=False,
    ) as db:
        shell = TextDatabaseBrowser(db, output=output)
        output.write("stale output")

        assert shell.execute_line("clear")

    assert output.getvalue() == ""


def test_text_browser_initialization_propagates_core_bootstrap_failure(
    driver_spec, tmp_path: Path, monkeypatch
) -> None:
    """
    Perform the test text browser initialization propagates core bootstrap failure operation under explicit file-format and conversion rules.

    Example:
        Exercise test text browser initialization propagates core bootstrap failure through a consuming regression::

            python -m pytest -q tests/surfaces/test_text_browser.py


    :param driver_spec: Value supplied for driver spec under the utility contract.
    :param tmp_path: Value supplied for tmp path under the utility contract.
    :param monkeypatch: Value supplied for monkeypatch under the utility contract.
    :return: None; the operation mutates state, writes output or performs cleanup in
        place.
    """
    db_path = tmp_path / "browser_core_runtime_warn.sqlite"

    def _fail_core_runtime(*_args, **_kwargs):
        """
        Perform the fail core runtime operation under explicit file-format and conversion rules.

        Example:
            Exercise test text browser initialization propagates core bootstrap failure. fail core runtime through a consuming regression::

                python -m pytest -q tests/surfaces/test_text_browser.py


        :param _args: Value supplied for args under the utility contract.
        :param _kwargs: Value supplied for kwargs under the utility contract.
        :return: None; the operation mutates state, writes output or performs cleanup in
            place.
        """
        raise RuntimeError("boom")

    monkeypatch.setattr(browser_module, "coerce_surface_core", _fail_core_runtime)

    with Database(
        metadata={"database_path": str(db_path)},
        db_type=driver_spec.db_type,
        create=True,
        backup=False,
        storage_startup_on_add=False,
    ) as db:
        with pytest.raises(RuntimeError, match="boom"):
            TextDatabaseBrowser(db)


def test_sync_store_options_default_to_incremental_crawler_db_writes() -> None:
    """
    Perform the test sync store options default to incremental crawler db writes operation under explicit file-format and conversion rules.

    Example:
        Exercise test sync store options default to incremental crawler db writes through a consuming regression::

            python -m pytest -q tests/surfaces/test_text_browser.py


    :return: None; the operation mutates state, writes output or performs cleanup in
        place.
    """
    options = sync_command_module._parse_sync_store_options(["1"], usage="sync store <id>")
    assert options.crawler_incremental_db_writes is True


def test_sync_store_options_can_disable_incremental_crawler_db_writes() -> None:
    """
    Perform the test sync store options can disable incremental crawler db writes operation under explicit file-format and conversion rules.

    Example:
        Exercise test sync store options can disable incremental crawler db writes through a consuming regression::

            python -m pytest -q tests/surfaces/test_text_browser.py


    :return: None; the operation mutates state, writes output or performs cleanup in
        place.
    """
    options = sync_command_module._parse_sync_store_options(
        ["1", "--crawler-no-incremental-db-writes"],
        usage="sync store <id>",
    )
    assert options.crawler_incremental_db_writes is False


def test_text_browser_help_includes_registered_search_command(driver_spec, tmp_path: Path) -> None:
    """
    Perform the test text browser help includes registered search command operation under explicit file-format and conversion rules.

    Example:
        Exercise test text browser help includes registered search command through a consuming regression::

            python -m pytest -q tests/surfaces/test_text_browser.py


    :param driver_spec: Value supplied for driver spec under the utility contract.
    :param tmp_path: Value supplied for tmp path under the utility contract.
    :return: None; the operation mutates state, writes output or performs cleanup in
        place.
    """
    db_path = tmp_path / "browser_help_search.sqlite"
    output = io.StringIO()
    with Database(
        metadata={"database_path": str(db_path)},
        db_type=driver_spec.db_type,
        create=True,
        backup=False,
        storage_startup_on_add=False,
    ) as db:
        shell = TextDatabaseBrowser(db, output=output)
        assert shell.execute_line("help")

    rendered = output.getvalue()
    assert "search <table> <term> [--limit n]" in rendered
    assert "Search rows in a table." in rendered


def test_text_browser_core_command_aliases_are_registered(driver_spec, tmp_path: Path) -> None:
    """
    Perform the test text browser core command aliases are registered operation under explicit file-format and conversion rules.

    Example:
        Exercise test text browser core command aliases are registered through a consuming regression::

            python -m pytest -q tests/surfaces/test_text_browser.py


    :param driver_spec: Value supplied for driver spec under the utility contract.
    :param tmp_path: Value supplied for tmp path under the utility contract.
    :return: None; the operation mutates state, writes output or performs cleanup in
        place.
    """
    db_path = tmp_path / "browser_command_aliases.sqlite"
    output = io.StringIO()
    with Database(
        metadata={"database_path": str(db_path)},
        db_type=driver_spec.db_type,
        create=True,
        backup=False,
        storage_startup_on_add=False,
    ) as db:
        shell = TextDatabaseBrowser(db, output=output)
        assert shell.execute_line("h")
        assert shell.execute_line("?")
        assert shell.execute_line("columns stores")
        assert shell.execute_line("ls stores 1 0")

    rendered = output.getvalue()
    assert "Commands:" in rendered
    assert "Schema for stores" in rendered
    assert "Browsing stores rows" in rendered


def test_text_browser_jobs_group_lists_subcommands(driver_spec, tmp_path: Path) -> None:
    """
    Perform the test text browser jobs group lists subcommands operation under explicit file-format and conversion rules.

    Example:
        Exercise test text browser jobs group lists subcommands through a consuming regression::

            python -m pytest -q tests/surfaces/test_text_browser.py


    :param driver_spec: Value supplied for driver spec under the utility contract.
    :param tmp_path: Value supplied for tmp path under the utility contract.
    :return: None; the operation mutates state, writes output or performs cleanup in
        place.
    """
    db_path = tmp_path / "browser_jobs_group.sqlite"
    output = io.StringIO()
    manager = InMemoryJobManager(max_workers=1, default_backend="serial")
    try:
        with Database(
            metadata={"database_path": str(db_path)},
            db_type=driver_spec.db_type,
            create=True,
            backup=False,
            storage_startup_on_add=False,
        ) as db:
            shell = TextDatabaseBrowser(db, output=output, job_manager=manager)
            assert shell.execute_line("jobs")
    finally:
        manager.shutdown(wait=True, cancel_pending=True)

    rendered = output.getvalue()
    assert "Available `jobs` subcommands:" in rendered
    assert "jobs list" in rendered
    assert "jobs show" in rendered
    assert "jobs tail" in rendered
    assert "jobs cancel" in rendered
    assert "jobs panel" in rendered


def test_text_browser_db_group_lists_subcommands(driver_spec, tmp_path: Path) -> None:
    """
    Perform the test text browser db group lists subcommands operation under explicit file-format and conversion rules.

    Example:
        Exercise test text browser db group lists subcommands through a consuming regression::

            python -m pytest -q tests/surfaces/test_text_browser.py


    :param driver_spec: Value supplied for driver spec under the utility contract.
    :param tmp_path: Value supplied for tmp path under the utility contract.
    :return: None; the operation mutates state, writes output or performs cleanup in
        place.
    """
    db_path = tmp_path / "browser_db_group.sqlite"
    output = io.StringIO()
    with Database(
        metadata={"database_path": str(db_path)},
        db_type=driver_spec.db_type,
        create=True,
        backup=False,
        storage_startup_on_add=False,
    ) as db:
        shell = TextDatabaseBrowser(db, output=output)
        assert shell.execute_line("db")

    rendered = output.getvalue()
    assert "Available `db` subcommands:" in rendered
    assert "db unlock" in rendered


def test_text_browser_db_unlock_locked_without_kill_raises(driver_spec, tmp_path: Path, monkeypatch) -> None:
    """
    Perform the test text browser db unlock locked without kill raises operation under explicit file-format and conversion rules.

    Example:
        Exercise test text browser db unlock locked without kill raises through a consuming regression::

            python -m pytest -q tests/surfaces/test_text_browser.py


    :param driver_spec: Value supplied for driver spec under the utility contract.
    :param tmp_path: Value supplied for tmp path under the utility contract.
    :param monkeypatch: Value supplied for monkeypatch under the utility contract.
    :return: None; the operation mutates state, writes output or performs cleanup in
        place.
    """
    db_path = tmp_path / "browser_db_unlock_locked.sqlite"
    output = io.StringIO()

    holder = db_command_module._FileHolder(pid=4242, command="python", path=str(db_path))
    monkeypatch.setattr(
        db_command_module,
        "_probe_database_write_lock",
        lambda *args, **kwargs: (False, "database is locked"),
    )
    monkeypatch.setattr(
        db_command_module,
        "_list_file_holders",
        lambda *args, **kwargs: [holder],
    )

    with Database(
        metadata={"database_path": str(db_path)},
        db_type=driver_spec.db_type,
        create=True,
        backup=False,
        storage_startup_on_add=False,
    ) as db:
        shell = TextDatabaseBrowser(db, output=output)
        with pytest.raises(ValueError):
            shell.execute_line("db unlock")

    rendered = output.getvalue()
    assert "Write lock probe: LOCKED" in rendered
    assert "pid=4242" in rendered


def test_text_browser_db_unlock_can_kill_external_holder(driver_spec, tmp_path: Path, monkeypatch) -> None:
    """
    Perform the test text browser db unlock can kill external holder operation under explicit file-format and conversion rules.

    Example:
        Exercise test text browser db unlock can kill external holder through a consuming regression::

            python -m pytest -q tests/surfaces/test_text_browser.py


    :param driver_spec: Value supplied for driver spec under the utility contract.
    :param tmp_path: Value supplied for tmp path under the utility contract.
    :param monkeypatch: Value supplied for monkeypatch under the utility contract.
    :return: The normalized value, metadata record, path, stream result or collection
        described above.
    """
    db_path = tmp_path / "browser_db_unlock_kill.sqlite"
    output = io.StringIO()

    state = {"killed": False}
    holder = db_command_module._FileHolder(pid=7777, command="python", path=str(db_path))
    sent_signals: list[tuple[set[int], int]] = []

    def _fake_probe(*args, **kwargs):
        """
        Perform the fake probe operation under explicit file-format and conversion rules.

        Example:
            Exercise test text browser db unlock can kill external holder. fake probe through a consuming regression::

                python -m pytest -q tests/surfaces/test_text_browser.py


        :param args: Positional values forwarded to the compatibility implementation.
        :param kwargs: Keyword values forwarded to the compatibility implementation.
        :return: The normalized value, metadata record, path, stream result or collection
            described above.
        """
        if state["killed"]:
            return True, ""
        return False, "database is locked"

    def _fake_list(*args, **kwargs):
        """
        Perform the fake list operation under explicit file-format and conversion rules.

        Example:
            Exercise test text browser db unlock can kill external holder. fake list through a consuming regression::

                python -m pytest -q tests/surfaces/test_text_browser.py


        :param args: Positional values forwarded to the compatibility implementation.
        :param kwargs: Keyword values forwarded to the compatibility implementation.
        :return: The normalized value, metadata record, path, stream result or collection
            described above.
        """
        if state["killed"]:
            return []
        return [holder]

    def _fake_signal(pids: set[int], sig: int):
        """
        Perform the fake signal operation under explicit file-format and conversion rules.

        Example:
            Exercise test text browser db unlock can kill external holder. fake signal through a consuming regression::

                python -m pytest -q tests/surfaces/test_text_browser.py


        :param pids: Value supplied for pids under the utility contract.
        :param sig: Value supplied for sig under the utility contract.
        :return: The normalized value, metadata record, path, stream result or collection
            described above.
        """
        sent_signals.append((set(pids), int(sig)))
        state["killed"] = True
        return sorted(pids)

    monkeypatch.setattr(db_command_module, "_probe_database_write_lock", _fake_probe)
    monkeypatch.setattr(db_command_module, "_list_file_holders", _fake_list)
    monkeypatch.setattr(db_command_module, "_send_signal_to_pids", _fake_signal)
    monkeypatch.setattr(
        db_command_module,
        "_run_recovery_pragmas",
        lambda *args, **kwargs: {
            "checkpoint_busy": 0,
            "checkpoint_log_frames": 0,
            "checkpoint_frames_checkpointed": 0,
            "integrity_check": None,
        },
    )

    with Database(
        metadata={"database_path": str(db_path)},
        db_type=driver_spec.db_type,
        create=True,
        backup=False,
        storage_startup_on_add=False,
    ) as db:
        shell = TextDatabaseBrowser(db, output=output)
        assert shell.execute_line("db unlock --kill --no-check")

    assert sent_signals
    assert sent_signals[0][0] == {7777}
    assert sent_signals[0][1] == int(signal.SIGTERM)
    rendered = output.getvalue()
    assert "Sent SIGTERM" in rendered
    assert "DB unlock completed." in rendered


def test_text_browser_db_unlock_can_escalate_to_sudo(driver_spec, tmp_path: Path, monkeypatch) -> None:
    """
    Perform the test text browser db unlock can escalate to sudo operation under explicit file-format and conversion rules.

    Example:
        Exercise test text browser db unlock can escalate to sudo through a consuming regression::

            python -m pytest -q tests/surfaces/test_text_browser.py


    :param driver_spec: Value supplied for driver spec under the utility contract.
    :param tmp_path: Value supplied for tmp path under the utility contract.
    :param monkeypatch: Value supplied for monkeypatch under the utility contract.
    :return: The normalized value, metadata record, path, stream result or collection
        described above.
    """
    db_path = tmp_path / "browser_db_unlock_sudo.sqlite"
    output = io.StringIO()

    state = {"killed": False}
    holder = db_command_module._FileHolder(pid=9191, command="python", path=str(db_path))
    sent_local: list[tuple[set[int], int]] = []
    sent_sudo: list[tuple[set[int], int]] = []

    def _fake_probe(*args, **kwargs):
        """
        Perform the fake probe operation under explicit file-format and conversion rules.

        Example:
            Exercise test text browser db unlock can escalate to sudo. fake probe through a consuming regression::

                python -m pytest -q tests/surfaces/test_text_browser.py


        :param args: Positional values forwarded to the compatibility implementation.
        :param kwargs: Keyword values forwarded to the compatibility implementation.
        :return: The normalized value, metadata record, path, stream result or collection
            described above.
        """
        if state["killed"]:
            return True, ""
        return False, "database is locked"

    def _fake_list(*args, **kwargs):
        """
        Perform the fake list operation under explicit file-format and conversion rules.

        Example:
            Exercise test text browser db unlock can escalate to sudo. fake list through a consuming regression::

                python -m pytest -q tests/surfaces/test_text_browser.py


        :param args: Positional values forwarded to the compatibility implementation.
        :param kwargs: Keyword values forwarded to the compatibility implementation.
        :return: The normalized value, metadata record, path, stream result or collection
            described above.
        """
        if state["killed"]:
            return []
        return [holder]

    def _fake_local_signal(pids: set[int], sig: int):
        """
        Perform the fake local signal operation under explicit file-format and conversion rules.

        Example:
            Exercise test text browser db unlock can escalate to sudo. fake local signal through a consuming regression::

                python -m pytest -q tests/surfaces/test_text_browser.py


        :param pids: Value supplied for pids under the utility contract.
        :param sig: Value supplied for sig under the utility contract.
        :return: The normalized value, metadata record, path, stream result or collection
            described above.
        """
        sent_local.append((set(pids), int(sig)))
        # Simulate permission denied/no effect from local kill attempt.
        return []

    def _fake_sudo_signal(pids: set[int], sig: int):
        """
        Perform the fake sudo signal operation under explicit file-format and conversion rules.

        Example:
            Exercise test text browser db unlock can escalate to sudo. fake sudo signal through a consuming regression::

                python -m pytest -q tests/surfaces/test_text_browser.py


        :param pids: Value supplied for pids under the utility contract.
        :param sig: Value supplied for sig under the utility contract.
        :return: The normalized value, metadata record, path, stream result or collection
            described above.
        """
        sent_sudo.append((set(pids), int(sig)))
        state["killed"] = True
        return sorted(pids)

    monkeypatch.setattr(db_command_module, "_probe_database_write_lock", _fake_probe)
    monkeypatch.setattr(db_command_module, "_list_file_holders", _fake_list)
    monkeypatch.setattr(db_command_module, "_send_signal_to_pids", _fake_local_signal)
    monkeypatch.setattr(db_command_module, "_send_signal_to_pids_via_sudo", _fake_sudo_signal)
    monkeypatch.setattr(
        db_command_module,
        "_run_recovery_pragmas",
        lambda *args, **kwargs: {
            "checkpoint_busy": 0,
            "checkpoint_log_frames": 0,
            "checkpoint_frames_checkpointed": 0,
            "integrity_check": None,
        },
    )

    with Database(
        metadata={"database_path": str(db_path)},
        db_type=driver_spec.db_type,
        create=True,
        backup=False,
        storage_startup_on_add=False,
    ) as db:
        shell = TextDatabaseBrowser(db, output=output)
        assert shell.execute_line("db unlock --kill --sudo --no-check")

    assert sent_local
    assert sent_local[0][0] == {9191}
    assert sent_local[0][1] == int(signal.SIGTERM)
    assert sent_sudo
    assert sent_sudo[0][0] == {9191}
    assert sent_sudo[0][1] == int(signal.SIGTERM)
    rendered = output.getvalue()
    assert "Sent sudo SIGTERM" in rendered
    assert "DB unlock completed." in rendered


def test_text_browser_jobs_list_and_show(driver_spec, tmp_path: Path) -> None:
    """
    Perform the test text browser jobs list and show operation under explicit file-format and conversion rules.

    Example:
        Exercise test text browser jobs list and show through a consuming regression::

            python -m pytest -q tests/surfaces/test_text_browser.py


    :param driver_spec: Value supplied for driver spec under the utility contract.
    :param tmp_path: Value supplied for tmp path under the utility contract.
    :return: None; the operation mutates state, writes output or performs cleanup in
        place.
    """
    db_path = tmp_path / "browser_jobs_list_show.sqlite"
    output = io.StringIO()
    manager = InMemoryJobManager(max_workers=1, default_backend="serial")
    try:
        job_id = manager.submit(
            JobRequest(module_name="math", function_name="sqrt", args=(81,)),
            no_output=True,
            label="sqrt81",
        )
        manager.wait(job_id, timeout=2.0)

        with Database(
            metadata={"database_path": str(db_path)},
            db_type=driver_spec.db_type,
            create=True,
            backup=False,
            storage_startup_on_add=False,
        ) as db:
            shell = TextDatabaseBrowser(db, output=output, job_manager=manager)
            assert shell.execute_line("jobs list")
            assert shell.execute_line("jobs show {}".format(job_id))
    finally:
        manager.shutdown(wait=True, cancel_pending=True)

    rendered = output.getvalue()
    assert "Summary: total=" in rendered
    assert job_id in rendered
    assert "state" in rendered
    assert "succeeded" in rendered
    assert "result_preview" in rendered
    assert "9.0" in rendered


def test_text_browser_jobs_commands_route_via_core_when_available(driver_spec, tmp_path: Path, monkeypatch) -> None:
    """
    Perform the test text browser jobs commands route via core when available operation under explicit file-format and conversion rules.

    Example:
        Exercise test text browser jobs commands route via core when available through a consuming regression::

            python -m pytest -q tests/surfaces/test_text_browser.py


    :param driver_spec: Value supplied for driver spec under the utility contract.
    :param tmp_path: Value supplied for tmp path under the utility contract.
    :param monkeypatch: Value supplied for monkeypatch under the utility contract.
    :return: The normalized value, metadata record, path, stream result or collection
        described above.
    """
    db_path = tmp_path / "browser_jobs_core_route.sqlite"
    output = io.StringIO()
    manager = InMemoryJobManager(max_workers=1, default_backend="serial")
    try:
        job_id = manager.submit(
            JobRequest(module_name="math", function_name="sqrt", args=(81,)),
            no_output=True,
            label="sqrt81-core",
        )
        manager.wait(job_id, timeout=2.0)

        with Database(
            metadata={"database_path": str(db_path)},
            db_type=driver_spec.db_type,
            create=True,
            backup=False,
            storage_startup_on_add=False,
        ) as db:
            shell = TextDatabaseBrowser(db, output=output, job_manager=manager)
            query_calls: list[str] = []
            command_calls: list[str] = []

            original_query = shell.execute_core_query
            original_command = shell.execute_core_command

            def _record_query(name: str, *, payload=None):
                """
                Perform the record query operation under explicit file-format and conversion rules.

                Example:
                    Exercise test text browser jobs commands route via core when available. record query through a consuming regression::

                        python -m pytest -q tests/surfaces/test_text_browser.py


                :param name: Field, file, function or resource name addressed by the operation.
                :param payload: Value supplied for payload under the utility contract.
                :return: The normalized value, metadata record, path, stream result or collection
                    described above.
                """
                query_calls.append(str(name))
                return original_query(name, payload=payload)

            def _record_command(name: str, *, payload=None):
                """
                Perform the record command operation under explicit file-format and conversion rules.

                Example:
                    Exercise test text browser jobs commands route via core when available. record command through a consuming regression::

                        python -m pytest -q tests/surfaces/test_text_browser.py


                :param name: Field, file, function or resource name addressed by the operation.
                :param payload: Value supplied for payload under the utility contract.
                :return: The normalized value, metadata record, path, stream result or collection
                    described above.
                """
                command_calls.append(str(name))
                return original_command(name, payload=payload)

            monkeypatch.setattr(shell, "execute_core_query", _record_query)
            monkeypatch.setattr(shell, "execute_core_command", _record_command)

            assert shell.execute_line("jobs list")
            assert shell.execute_line("jobs show {}".format(job_id))
            assert shell.execute_line("jobs cancel {}".format(job_id))
    finally:
        manager.shutdown(wait=True, cancel_pending=True)

    assert "jobs.list" in query_calls
    assert "jobs.get" in query_calls
    assert "jobs.cancel" in command_calls


def test_text_browser_jobs_cancel_pending_job(driver_spec, tmp_path: Path) -> None:
    """
    Perform the test text browser jobs cancel pending job operation under explicit file-format and conversion rules.

    Example:
        Exercise test text browser jobs cancel pending job through a consuming regression::

            python -m pytest -q tests/surfaces/test_text_browser.py


    :param driver_spec: Value supplied for driver spec under the utility contract.
    :param tmp_path: Value supplied for tmp path under the utility contract.
    :return: None; the operation mutates state, writes output or performs cleanup in
        place.
    """
    db_path = tmp_path / "browser_jobs_cancel.sqlite"
    output = io.StringIO()
    manager = InMemoryJobManager(max_workers=1, default_backend="serial")
    try:
        source = """
import time

def run(seconds):
    time.sleep(seconds)
    return seconds
"""
        _first_job = manager.submit(
            JobRequest(module_name=source, function_name="run", args=(0.4,), module_is_source_code=True),
            no_output=True,
            label="blocker",
        )
        second_job = manager.submit(
            JobRequest(module_name=source, function_name="run", args=(0.01,), module_is_source_code=True),
            no_output=True,
            label="to-cancel",
        )

        with Database(
            metadata={"database_path": str(db_path)},
            db_type=driver_spec.db_type,
            create=True,
            backup=False,
            storage_startup_on_add=False,
        ) as db:
            shell = TextDatabaseBrowser(db, output=output, job_manager=manager)
            assert shell.execute_line("jobs cancel {}".format(second_job))
            assert shell.execute_line("jobs show {} --wait=1".format(second_job))
    finally:
        manager.shutdown(wait=True, cancel_pending=True)

    rendered = output.getvalue()
    assert (
        "Cancel requested for {}".format(second_job) in rendered
        or "No cancellable job found for {}".format(second_job) in rendered
    )
    assert "state" in rendered
    assert any(token in rendered for token in ("cancelled", "aborted", "succeeded"))


def test_text_browser_jobs_panel_command_attach_and_detach(driver_spec, tmp_path: Path) -> None:
    """
    Perform the test text browser jobs panel command attach and detach operation under explicit file-format and conversion rules.

    Example:
        Exercise test text browser jobs panel command attach and detach through a consuming regression::

            python -m pytest -q tests/surfaces/test_text_browser.py


    :param driver_spec: Value supplied for driver spec under the utility contract.
    :param tmp_path: Value supplied for tmp path under the utility contract.
    :return: None; the operation mutates state, writes output or performs cleanup in
        place.
    """
    db_path = tmp_path / "browser_jobs_panel.sqlite"
    output = io.StringIO()
    manager = InMemoryJobManager(max_workers=1, default_backend="process")
    try:
        source = """
import time

def run():
    print("panel hello")
    time.sleep(0.2)
    print("panel done")
    return 1
"""
        job_id = manager.submit(
            JobRequest(module_name=source, function_name="run", module_is_source_code=True),
            no_output=False,
            label="panel-test",
            timeout=5.0,
        )

        with Database(
            metadata={"database_path": str(db_path)},
            db_type=driver_spec.db_type,
            create=True,
            backup=False,
            storage_startup_on_add=False,
        ) as db:
            shell = _PanelAwareBrowser(db, output=output, job_manager=manager)
            assert shell.execute_line("jobs panel {}".format(job_id))
            assert shell.panel_job_id == job_id
            assert shell.execute_line("jobs panel off")
            assert shell.panel_job_id is None
    finally:
        manager.shutdown(wait=True, cancel_pending=True)

    rendered = output.getvalue()
    assert "Job output panel attached to {}".format(job_id) in rendered
    assert "Job output panel detached." in rendered


def test_text_browser_jobs_tail_shows_recent_log_lines(driver_spec, tmp_path: Path) -> None:
    """
    Perform the test text browser jobs tail shows recent log lines operation under explicit file-format and conversion rules.

    Example:
        Exercise test text browser jobs tail shows recent log lines through a consuming regression::

            python -m pytest -q tests/surfaces/test_text_browser.py


    :param driver_spec: Value supplied for driver spec under the utility contract.
    :param tmp_path: Value supplied for tmp path under the utility contract.
    :return: None; the operation mutates state, writes output or performs cleanup in
        place.
    """
    db_path = tmp_path / "browser_jobs_tail.sqlite"
    output = io.StringIO()
    manager = InMemoryJobManager(max_workers=1, default_backend="process")
    try:
        source = """
def run():
    print("tail first")
    print("tail second")
    print("tail third")
    return 1
"""
        job_id = manager.submit(
            JobRequest(module_name=source, function_name="run", module_is_source_code=True),
            no_output=False,
            label="tail-test",
            timeout=5.0,
        )
        manager.wait(job_id, timeout=5.0)

        with Database(
            metadata={"database_path": str(db_path)},
            db_type=driver_spec.db_type,
            create=True,
            backup=False,
            storage_startup_on_add=False,
        ) as db:
            shell = TextDatabaseBrowser(db, output=output, job_manager=manager)
            assert shell.execute_line("jobs tail {} 2".format(job_id))
    finally:
        manager.shutdown(wait=True, cancel_pending=True)

    rendered = output.getvalue()
    assert "Job tail {}".format(job_id) in rendered
    assert "tail second" in rendered
    assert "tail third" in rendered
    assert "tail first" not in rendered
    assert "Summary: total_lines=" in rendered


def test_text_browser_default_commands_and_aliases_registered(driver_spec, tmp_path: Path) -> None:
    """
    Perform the test text browser default commands and aliases registered operation under explicit file-format and conversion rules.

    Example:
        Exercise test text browser default commands and aliases registered through a consuming regression::

            python -m pytest -q tests/surfaces/test_text_browser.py


    :param driver_spec: Value supplied for driver spec under the utility contract.
    :param tmp_path: Value supplied for tmp path under the utility contract.
    :return: None; the operation mutates state, writes output or performs cleanup in
        place.
    """
    db_path = tmp_path / "browser_default_commands.sqlite"
    with Database(
        metadata={"database_path": str(db_path)},
        db_type=driver_spec.db_type,
        create=True,
        backup=False,
        storage_startup_on_add=False,
    ) as db:
        shell = TextDatabaseBrowser(db)
        for command_class in DEFAULT_COMMAND_CLASSES:
            expected = command_class()
            names = [expected.name] + list(expected.aliases)

            if bool(getattr(expected, "expose_direct", True)):
                for raw_name in names:
                    token = shell._normalize_command_token(raw_name)
                    if not token:
                        continue
                    resolved = shell._commands.get(token)
                    assert resolved is not None
                    assert isinstance(resolved, command_class)

            group_name = shell._normalize_command_token(getattr(expected, "group", None))
            if not group_name:
                continue

            assert shell._group_alias_to_group[group_name] == group_name
            for raw_alias in getattr(expected, "group_aliases", ()) or ():
                alias = shell._normalize_command_token(raw_alias)
                if alias:
                    assert shell._group_alias_to_group[alias] == group_name
            if group_name == "add":
                assert shell._group_alias_to_group["new"] == "add"

            group_map = shell._command_groups[group_name]
            for raw_name in names:
                token = shell._normalize_command_token(raw_name)
                if not token:
                    continue
                resolved = group_map.get(token)
                assert resolved is not None
                assert isinstance(resolved, command_class)


def test_text_browser_read_command_line_non_tty_streams(driver_spec, tmp_path: Path) -> None:
    """
    Perform the test text browser read command line non tty streams operation under explicit file-format and conversion rules.

    Example:
        Exercise test text browser read command line non tty streams through a consuming regression::

            python -m pytest -q tests/surfaces/test_text_browser.py


    :param driver_spec: Value supplied for driver spec under the utility contract.
    :param tmp_path: Value supplied for tmp path under the utility contract.
    :return: None; the operation mutates state, writes output or performs cleanup in
        place.
    """
    db_path = tmp_path / "browser_readline_non_tty.sqlite"
    output = io.StringIO()
    input_stream = io.StringIO("tables\n")
    with Database(
        metadata={"database_path": str(db_path)},
        db_type=driver_spec.db_type,
        create=True,
        backup=False,
        storage_startup_on_add=False,
    ) as db:
        shell = TextDatabaseBrowser(db, input=input_stream, output=output)
        line = shell._read_command_line()
    assert line == "tables\n"
    assert "liuxin-db> " in output.getvalue()


def test_text_browser_read_command_line_readline_mode_uses_input(monkeypatch, driver_spec, tmp_path: Path) -> None:
    """
    Perform the test text browser read command line readline mode uses input operation under explicit file-format and conversion rules.

    Example:
        Exercise test text browser read command line readline mode uses input through a consuming regression::

            python -m pytest -q tests/surfaces/test_text_browser.py


    :param monkeypatch: Value supplied for monkeypatch under the utility contract.
    :param driver_spec: Value supplied for driver spec under the utility contract.
    :param tmp_path: Value supplied for tmp path under the utility contract.
    :return: The normalized value, metadata record, path, stream result or collection
        described above.
    """
    db_path = tmp_path / "browser_readline_mode.sqlite"
    prompts: list[str] = []

    def _fake_input(prompt: str) -> str:
        """
        Perform the fake input operation under explicit file-format and conversion rules.

        Example:
            Exercise test text browser read command line readline mode uses input. fake input through a consuming regression::

                python -m pytest -q tests/surfaces/test_text_browser.py


        :param prompt: Value supplied for prompt under the utility contract.
        :return: The normalized value, metadata record, path, stream result or collection
            described above.
        """
        prompts.append(prompt)
        return "tables"

    monkeypatch.setattr(builtins, "input", _fake_input)
    with Database(
        metadata={"database_path": str(db_path)},
        db_type=driver_spec.db_type,
        create=True,
        backup=False,
        storage_startup_on_add=False,
    ) as db:
        shell = TextDatabaseBrowser(db)
        shell._can_use_readline_prompt = lambda: True  # type: ignore[method-assign]
        line = shell._read_command_line()
    assert line == "tables\n"
    assert prompts == ["liuxin-db> "]


def test_text_browser_command_completion_candidates_cover_help_and_groups(driver_spec, tmp_path: Path) -> None:
    """
    Perform the test text browser command completion candidates cover help and groups operation under explicit file-format and conversion rules.

    Example:
        Exercise test text browser command completion candidates cover help and groups through a consuming regression::

            python -m pytest -q tests/surfaces/test_text_browser.py


    :param driver_spec: Value supplied for driver spec under the utility contract.
    :param tmp_path: Value supplied for tmp path under the utility contract.
    :return: None; the operation mutates state, writes output or performs cleanup in
        place.
    """
    db_path = tmp_path / "browser_completion.sqlite"

    with Database(
        metadata={"database_path": str(db_path)},
        db_type=driver_spec.db_type,
        create=True,
        backup=False,
        storage_startup_on_add=False,
    ) as db:
        shell = TextDatabaseBrowser(db)

        root = shell.command_completion_candidates("he")
        help_root = shell.command_completion_candidates("help a")
        help_group = shell.command_completion_candidates("help add st")
        group_alias = shell.command_completion_candidates("new s")

    assert "help" in root.candidates
    assert "add" in help_root.candidates
    assert "add-store" in help_root.candidates
    assert help_group.candidates == ("store",)
    assert set(group_alias.candidates) >= {"series", "store", "subject"}


def test_text_browser_command_completion_candidates_cover_table_slots(driver_spec, tmp_path: Path) -> None:
    """
    Perform the test text browser command completion candidates cover table slots operation under explicit file-format and conversion rules.

    Example:
        Exercise test text browser command completion candidates cover table slots through a consuming regression::

            python -m pytest -q tests/surfaces/test_text_browser.py


    :param driver_spec: Value supplied for driver spec under the utility contract.
    :param tmp_path: Value supplied for tmp path under the utility contract.
    :return: None; the operation mutates state, writes output or performs cleanup in
        place.
    """
    db_path = tmp_path / "browser_table_completion.sqlite"

    with Database(
        metadata={"database_path": str(db_path)},
        db_type=driver_spec.db_type,
        create=True,
        backup=False,
        storage_startup_on_add=False,
    ) as db:
        shell = TextDatabaseBrowser(db)

        use_table = shell.command_completion_candidates("use st")
        row_table = shell.command_completion_candidates("row wo:")
        show_table = shell.command_completion_candidates("show tag st")
        on_table = shell.command_completion_candidates("on tag it")
        off_table = shell.command_completion_candidates("off note st")
        link_left = shell.command_completion_candidates("link wo")
        link_right = shell.command_completion_candidates("link works 1 st")
        link_right_compact = shell.command_completion_candidates("link works:1 st:")
        links_other = shell.command_completion_candidates("links works:1 st")
        set_column_short = shell.command_completion_candidates("set store:1 na")
        set_column_full = shell.command_completion_candidates("set store:1 store_n")
        edit_column = shell.command_completion_candidates("edit store:1 ro")
        delete_row_ref = shell.command_completion_candidates("delete wo:")
        delete_row_ids = shell.command_completion_candidates("delete works ")

    assert "stores" in use_table.candidates
    assert "works:" in row_table.candidates
    assert "stores" in show_table.candidates
    assert "items" in on_table.candidates
    assert "stores" in off_table.candidates
    assert "works" in link_left.candidates
    assert "stores" in link_right.candidates
    assert "stores:" in link_right_compact.candidates
    assert "stores" in links_other.candidates
    assert "name" in set_column_short.candidates
    assert "store_name" in set_column_full.candidates
    assert "root_uri" in edit_column.candidates
    assert "works:" in delete_row_ref.candidates
    assert delete_row_ids.candidates == ()


def test_text_browser_command_completion_candidates_cover_row_id_slots(driver_spec, tmp_path: Path) -> None:
    """
    Perform the test text browser command completion candidates cover row id slots operation under explicit file-format and conversion rules.

    Example:
        Exercise test text browser command completion candidates cover row id slots through a consuming regression::

            python -m pytest -q tests/surfaces/test_text_browser.py


    :param driver_spec: Value supplied for driver spec under the utility contract.
    :param tmp_path: Value supplied for tmp path under the utility contract.
    :return: None; the operation mutates state, writes output or performs cleanup in
        place.
    """
    db_path = tmp_path / "browser_row_id_completion.sqlite"

    with Database(
        metadata={"database_path": str(db_path)},
        db_type=driver_spec.db_type,
        create=True,
        backup=False,
        storage_startup_on_add=False,
    ) as db:
        work_rows = [
            Row.from_idless_row_dict(
                db,
                row_dict={
                    "work_title": "Completion Work {}".format(idx),
                    "work_canonical_title": "Completion Work {}".format(idx),
                    "work_sort_title": "Completion Work {}".format(idx),
                },
                table="works",
            )
            for idx in range(1, 4)
        ]
        store_ids = [
            _insert_store_row(
                db,
                name="completion_store_{}".format(idx),
                kind="on_disk_existing_managed_drive",
                root_uri=str(tmp_path / "store_{}".format(idx)),
            )
            for idx in range(1, 3)
        ]

        shell = TextDatabaseBrowser(db)
        shell.execute_line("browse works 2 1")

        browse_window_ids = [str(work_rows[1]["work_id"]), str(work_rows[2]["work_id"])]
        store_id_texts = [str(one) for one in store_ids]

        row_ids = shell.command_completion_candidates("row works ")
        row_ref_ids = shell.command_completion_candidates("row works:")
        show_ids = shell.command_completion_candidates("show tag works ")
        on_ids = shell.command_completion_candidates("on tag works ")
        link_right_ids = shell.command_completion_candidates(
            "link works {} stores ".format(work_rows[0]["work_id"])
        )
        link_right_compact_ids = shell.command_completion_candidates(
            "link works:{} stores:".format(work_rows[0]["work_id"])
        )
        links_source_ids = shell.command_completion_candidates("links works ")

    assert row_ids.candidates == tuple(browse_window_ids)
    assert row_ref_ids.candidates == tuple("works:{}".format(one) for one in browse_window_ids)
    assert show_ids.candidates == tuple(browse_window_ids)
    assert on_ids.candidates == tuple(browse_window_ids)
    assert tuple(link_right_ids.candidates) == tuple(store_id_texts)
    assert tuple(link_right_compact_ids.candidates) == tuple("stores:{}".format(one) for one in store_id_texts)
    assert links_source_ids.candidates == tuple(browse_window_ids)


def test_text_browser_readline_mode_configures_command_completion(monkeypatch, driver_spec, tmp_path: Path) -> None:
    """
    Perform the test text browser readline mode configures command completion operation under explicit file-format and conversion rules.

    Example:
        Exercise test text browser readline mode configures command completion through a consuming regression::

            python -m pytest -q tests/surfaces/test_text_browser.py


    :param monkeypatch: Value supplied for monkeypatch under the utility contract.
    :param driver_spec: Value supplied for driver spec under the utility contract.
    :param tmp_path: Value supplied for tmp path under the utility contract.
    :return: The normalized value, metadata record, path, stream result or collection
        described above.
    """
    db_path = tmp_path / "browser_readline_completion.sqlite"
    prompts: list[str] = []

    class _FakeReadline:
        """
        Provide the fakereadline contract for validated ebook processing.

        Example:
            Exercise test text browser readline mode configures command completion. FakeReadline through a consuming regression::

                python -m pytest -q tests/surfaces/test_text_browser.py
        """
        def __init__(self) -> None:
            """
            Initialize and validate the fakereadline state.

            Example:
                Exercise test text browser readline mode configures command completion. FakeReadline.  init   through a consuming regression::

                    python -m pytest -q tests/surfaces/test_text_browser.py


            :return: None; validated state is stored on the receiving object.
            """
            self.binds: list[str] = []
            self.delims: list[str] = []
            self.completer = None
            self.line_buffer = ""
            self.endidx = 0

        def parse_and_bind(self, spec: str) -> None:
            """
            Parse and bind under the format's safety and compatibility rules.

            Example:
                Exercise test text browser readline mode configures command completion. FakeReadline.parse and bind through a consuming regression::

                    python -m pytest -q tests/surfaces/test_text_browser.py


            :param spec: Value supplied for spec under the utility contract.
            :return: None; the operation mutates state, writes output or performs cleanup in
                place.
            """
            self.binds.append(spec)

        def set_completer_delims(self, delims: str) -> None:
            """
            Set completer delims under the format's safety and compatibility rules.

            Example:
                Exercise test text browser readline mode configures command completion. FakeReadline.set completer delims through a consuming regression::

                    python -m pytest -q tests/surfaces/test_text_browser.py


            :param delims: Value supplied for delims under the utility contract.
            :return: None; the operation mutates state, writes output or performs cleanup in
                place.
            """
            self.delims.append(delims)

        def set_completer(self, completer) -> None:
            """
            Set completer under the format's safety and compatibility rules.

            Example:
                Exercise test text browser readline mode configures command completion. FakeReadline.set completer through a consuming regression::

                    python -m pytest -q tests/surfaces/test_text_browser.py


            :param completer: Value supplied for completer under the utility contract.
            :return: None; the operation mutates state, writes output or performs cleanup in
                place.
            """
            self.completer = completer

        def get_line_buffer(self) -> str:
            """
            Return line buffer under the format's safety and compatibility rules.

            Example:
                Exercise test text browser readline mode configures command completion. FakeReadline.get line buffer through a consuming regression::

                    python -m pytest -q tests/surfaces/test_text_browser.py


            :return: The normalized value, metadata record, path, stream result or collection
                described above.
            """
            return self.line_buffer

        def get_endidx(self) -> int:
            """
            Return endidx under the format's safety and compatibility rules.

            Example:
                Exercise test text browser readline mode configures command completion. FakeReadline.get endidx through a consuming regression::

                    python -m pytest -q tests/surfaces/test_text_browser.py


            :return: The normalized value, metadata record, path, stream result or collection
                described above.
            """
            return self.endidx

        def add_history(self, _line: str) -> None:
            """
            Perform the add history operation under explicit file-format and conversion rules.

            Example:
                Exercise test text browser readline mode configures command completion. FakeReadline.add history through a consuming regression::

                    python -m pytest -q tests/surfaces/test_text_browser.py


            :param _line: Value supplied for line under the utility contract.
            :return: The normalized value, metadata record, path, stream result or collection
                described above.
            """
            return None

    fake_readline = _FakeReadline()
    monkeypatch.setattr(browser_session, "_readline", fake_readline, raising=False)

    def _fake_input(prompt: str) -> str:
        """
        Perform the fake input operation under explicit file-format and conversion rules.

        Example:
            Exercise test text browser readline mode configures command completion. fake input through a consuming regression::

                python -m pytest -q tests/surfaces/test_text_browser.py


        :param prompt: Value supplied for prompt under the utility contract.
        :return: The normalized value, metadata record, path, stream result or collection
            described above.
        """
        prompts.append(prompt)
        return "help add st"

    monkeypatch.setattr(builtins, "input", _fake_input)

    with Database(
        metadata={"database_path": str(db_path)},
        db_type=driver_spec.db_type,
        create=True,
        backup=False,
        storage_startup_on_add=False,
    ) as db:
        shell = TextDatabaseBrowser(db)
        shell._can_use_readline_prompt = lambda: True  # type: ignore[method-assign]
        line = shell._read_command_line()

    fake_readline.line_buffer = "help add st"
    fake_readline.endidx = len(fake_readline.line_buffer)

    assert line == "help add st\n"
    assert prompts == ["liuxin-db> "]
    assert fake_readline.binds == ["tab: complete"]
    assert fake_readline.delims == [""]
    assert fake_readline.completer is not None
    assert fake_readline.completer("st", 0) == "help add store"
    assert fake_readline.completer("st", 1) is None


def test_text_browser_history_loads_and_saves_for_interactive_readline(
    monkeypatch, driver_spec, tmp_path: Path
) -> None:
    """
    Perform the test text browser history loads and saves for interactive readline operation under explicit file-format and conversion rules.

    Example:
        Exercise test text browser history loads and saves for interactive readline through a consuming regression::

            python -m pytest -q tests/surfaces/test_text_browser.py


    :param monkeypatch: Value supplied for monkeypatch under the utility contract.
    :param driver_spec: Value supplied for driver spec under the utility contract.
    :param tmp_path: Value supplied for tmp path under the utility contract.
    :return: The normalized value, metadata record, path, stream result or collection
        described above.
    """
    db_path = tmp_path / "browser_history_interactive.sqlite"
    history_path = tmp_path / "history" / "liuxin_history.txt"
    history_path.parent.mkdir(parents=True, exist_ok=True)
    history_path.write_text("tables\n", encoding="utf-8")

    reads: list[str] = []
    writes: list[str] = []

    class _FakeReadline:
        """
        Provide the fakereadline contract for validated ebook processing.

        Example:
            Exercise test text browser history loads and saves for interactive readline. FakeReadline through a consuming regression::

                python -m pytest -q tests/surfaces/test_text_browser.py
        """
        def read_history_file(self, path: str) -> None:
            """
            Read history file under the format's safety and compatibility rules.

            Example:
                Exercise test text browser history loads and saves for interactive readline. FakeReadline.read history file through a consuming regression::

                    python -m pytest -q tests/surfaces/test_text_browser.py


            :param path: Filesystem path read, written, normalized or validated by the
                operation.
            :return: None; the operation mutates state, writes output or performs cleanup in
                place.
            """
            reads.append(path)

        def write_history_file(self, path: str) -> None:
            """
            Write history file under the format's safety and compatibility rules.

            Example:
                Exercise test text browser history loads and saves for interactive readline. FakeReadline.write history file through a consuming regression::

                    python -m pytest -q tests/surfaces/test_text_browser.py


            :param path: Filesystem path read, written, normalized or validated by the
                operation.
            :return: None; the operation mutates state, writes output or performs cleanup in
                place.
            """
            writes.append(path)

        def add_history(self, _line: str) -> None:
            """
            Perform the add history operation under explicit file-format and conversion rules.

            Example:
                Exercise test text browser history loads and saves for interactive readline. FakeReadline.add history through a consuming regression::

                    python -m pytest -q tests/surfaces/test_text_browser.py


            :param _line: Value supplied for line under the utility contract.
            :return: The normalized value, metadata record, path, stream result or collection
                described above.
            """
            return None

    monkeypatch.setattr(browser_session, "_readline", _FakeReadline(), raising=False)

    with Database(
        metadata={"database_path": str(db_path)},
        db_type=driver_spec.db_type,
        create=True,
        backup=False,
        storage_startup_on_add=False,
    ) as db:
        shell = TextDatabaseBrowser(db, history_file=history_path)
        shell._can_use_readline_prompt = lambda: True  # type: ignore[method-assign]
        shell.startup()
        shell.shutdown(reason="test")

    assert reads == [str(history_path)]
    assert writes == [str(history_path)]


def test_text_browser_history_not_used_without_interactive_readline(monkeypatch, driver_spec, tmp_path: Path) -> None:
    """
    Perform the test text browser history not used without interactive readline operation under explicit file-format and conversion rules.

    Example:
        Exercise test text browser history not used without interactive readline through a consuming regression::

            python -m pytest -q tests/surfaces/test_text_browser.py


    :param monkeypatch: Value supplied for monkeypatch under the utility contract.
    :param driver_spec: Value supplied for driver spec under the utility contract.
    :param tmp_path: Value supplied for tmp path under the utility contract.
    :return: The normalized value, metadata record, path, stream result or collection
        described above.
    """
    db_path = tmp_path / "browser_history_noninteractive.sqlite"
    history_path = tmp_path / "history" / "liuxin_history.txt"

    reads: list[str] = []
    writes: list[str] = []

    class _FakeReadline:
        """
        Provide the fakereadline contract for validated ebook processing.

        Example:
            Exercise test text browser history not used without interactive readline. FakeReadline through a consuming regression::

                python -m pytest -q tests/surfaces/test_text_browser.py
        """
        def read_history_file(self, path: str) -> None:
            """
            Read history file under the format's safety and compatibility rules.

            Example:
                Exercise test text browser history not used without interactive readline. FakeReadline.read history file through a consuming regression::

                    python -m pytest -q tests/surfaces/test_text_browser.py


            :param path: Filesystem path read, written, normalized or validated by the
                operation.
            :return: None; the operation mutates state, writes output or performs cleanup in
                place.
            """
            reads.append(path)

        def write_history_file(self, path: str) -> None:
            """
            Write history file under the format's safety and compatibility rules.

            Example:
                Exercise test text browser history not used without interactive readline. FakeReadline.write history file through a consuming regression::

                    python -m pytest -q tests/surfaces/test_text_browser.py


            :param path: Filesystem path read, written, normalized or validated by the
                operation.
            :return: None; the operation mutates state, writes output or performs cleanup in
                place.
            """
            writes.append(path)

        def add_history(self, _line: str) -> None:
            """
            Perform the add history operation under explicit file-format and conversion rules.

            Example:
                Exercise test text browser history not used without interactive readline. FakeReadline.add history through a consuming regression::

                    python -m pytest -q tests/surfaces/test_text_browser.py


            :param _line: Value supplied for line under the utility contract.
            :return: The normalized value, metadata record, path, stream result or collection
                described above.
            """
            return None

    monkeypatch.setattr(browser_session, "_readline", _FakeReadline(), raising=False)

    with Database(
        metadata={"database_path": str(db_path)},
        db_type=driver_spec.db_type,
        create=True,
        backup=False,
        storage_startup_on_add=False,
    ) as db:
        shell = TextDatabaseBrowser(db, input=io.StringIO(""), output=io.StringIO(), history_file=history_path)
        shell.startup()
        shell.shutdown(reason="test")

    assert reads == []
    assert writes == []


def test_text_browser_summary_invalid_args(driver_spec, tmp_path: Path) -> None:
    """
    Perform the test text browser summary invalid args operation under explicit file-format and conversion rules.

    Example:
        Exercise test text browser summary invalid args through a consuming regression::

            python -m pytest -q tests/surfaces/test_text_browser.py


    :param driver_spec: Value supplied for driver spec under the utility contract.
    :param tmp_path: Value supplied for tmp path under the utility contract.
    :return: None; the operation mutates state, writes output or performs cleanup in
        place.
    """
    db_path = tmp_path / "browser_summary_invalid.sqlite"
    output = io.StringIO()
    with Database(
        metadata={"database_path": str(db_path)},
        db_type=driver_spec.db_type,
        create=True,
        backup=False,
        storage_startup_on_add=False,
    ) as db:
        shell = TextDatabaseBrowser(db, page_size=5, output=output)
        with pytest.raises(ValueError):
            shell.execute_line("summary nope")


def test_text_browser_quit_command_aliases(driver_spec, tmp_path: Path) -> None:
    """
    Perform the test text browser quit command aliases operation under explicit file-format and conversion rules.

    Example:
        Exercise test text browser quit command aliases through a consuming regression::

            python -m pytest -q tests/surfaces/test_text_browser.py


    :param driver_spec: Value supplied for driver spec under the utility contract.
    :param tmp_path: Value supplied for tmp path under the utility contract.
    :return: None; the operation mutates state, writes output or performs cleanup in
        place.
    """
    db_path = tmp_path / "browser_quit.sqlite"
    output = io.StringIO()
    with Database(
        metadata={"database_path": str(db_path)},
        db_type=driver_spec.db_type,
        create=True,
        backup=False,
        storage_startup_on_add=False,
    ) as db:
        shell = TextDatabaseBrowser(db, output=output)
        assert shell.execute_line("quit") is False
        assert shell.execute_line("exit") is False
        assert shell.execute_line("q") is False


def test_text_browser_quit_command_rejects_args(driver_spec, tmp_path: Path) -> None:
    """
    Perform the test text browser quit command rejects args operation under explicit file-format and conversion rules.

    Example:
        Exercise test text browser quit command rejects args through a consuming regression::

            python -m pytest -q tests/surfaces/test_text_browser.py


    :param driver_spec: Value supplied for driver spec under the utility contract.
    :param tmp_path: Value supplied for tmp path under the utility contract.
    :return: None; the operation mutates state, writes output or performs cleanup in
        place.
    """
    db_path = tmp_path / "browser_quit_args.sqlite"
    output = io.StringIO()
    with Database(
        metadata={"database_path": str(db_path)},
        db_type=driver_spec.db_type,
        create=True,
        backup=False,
        storage_startup_on_add=False,
    ) as db:
        shell = TextDatabaseBrowser(db, output=output)
        with pytest.raises(ValueError):
            shell.execute_line("quit now")


class _RecorderLifecyclePlugin(TerminalLifecyclePluginBase):
    """
    Provide the recorderlifecycleplugin contract for validated ebook processing.

    Example:
        Exercise  RecorderLifecyclePlugin through a consuming regression::

            python -m pytest -q tests/surfaces/test_text_browser.py
    """
    name = "recorder"

    def __init__(self) -> None:
        """
        Initialize and validate the recorderlifecycleplugin state.

        Example:
            Exercise  RecorderLifecyclePlugin.  init   through a consuming regression::

                python -m pytest -q tests/surfaces/test_text_browser.py


        :return: None; validated state is stored on the receiving object.
        """
        self.started = 0
        self.stopped = 0
        self.shutdown_reasons: list[str] = []

    def on_startup(self, browser: TextDatabaseBrowser) -> None:
        """
        Perform the on startup operation under explicit file-format and conversion rules.

        Example:
            Exercise  RecorderLifecyclePlugin.on startup through a consuming regression::

                python -m pytest -q tests/surfaces/test_text_browser.py


        :param browser: Value supplied for browser under the utility contract.
        :return: None; the operation mutates state, writes output or performs cleanup in
            place.
        """
        self.started += 1

    def on_shutdown(self, browser: TextDatabaseBrowser, *, reason: str) -> None:
        """
        Perform the on shutdown operation under explicit file-format and conversion rules.

        Example:
            Exercise  RecorderLifecyclePlugin.on shutdown through a consuming regression::

                python -m pytest -q tests/surfaces/test_text_browser.py


        :param browser: Value supplied for browser under the utility contract.
        :param reason: Value supplied for reason under the utility contract.
        :return: None; the operation mutates state, writes output or performs cleanup in
            place.
        """
        self.stopped += 1
        self.shutdown_reasons.append(reason)


class _FailingShutdownPlugin(TerminalLifecyclePluginBase):
    """
    Provide the failingshutdownplugin contract for validated ebook processing.

    Example:
        Exercise  FailingShutdownPlugin through a consuming regression::

            python -m pytest -q tests/surfaces/test_text_browser.py
    """
    name = "failing_shutdown"

    def __init__(self) -> None:
        """
        Initialize and validate the failingshutdownplugin state.

        Example:
            Exercise  FailingShutdownPlugin.  init   through a consuming regression::

                python -m pytest -q tests/surfaces/test_text_browser.py


        :return: None; validated state is stored on the receiving object.
        """
        self.started = 0
        self.stopped = 0

    def on_startup(self, browser: TextDatabaseBrowser) -> None:
        """
        Perform the on startup operation under explicit file-format and conversion rules.

        Example:
            Exercise  FailingShutdownPlugin.on startup through a consuming regression::

                python -m pytest -q tests/surfaces/test_text_browser.py


        :param browser: Value supplied for browser under the utility contract.
        :return: None; the operation mutates state, writes output or performs cleanup in
            place.
        """
        self.started += 1

    def on_shutdown(self, browser: TextDatabaseBrowser, *, reason: str) -> None:
        """
        Perform the on shutdown operation under explicit file-format and conversion rules.

        Example:
            Exercise  FailingShutdownPlugin.on shutdown through a consuming regression::

                python -m pytest -q tests/surfaces/test_text_browser.py


        :param browser: Value supplied for browser under the utility contract.
        :param reason: Value supplied for reason under the utility contract.
        :return: None; the operation mutates state, writes output or performs cleanup in
            place.
        """
        self.stopped += 1
        raise RuntimeError("boom")


def test_text_browser_lifecycle_plugins_run_on_quit(driver_spec, tmp_path: Path) -> None:
    """
    Perform the test text browser lifecycle plugins run on quit operation under explicit file-format and conversion rules.

    Example:
        Exercise test text browser lifecycle plugins run on quit through a consuming regression::

            python -m pytest -q tests/surfaces/test_text_browser.py


    :param driver_spec: Value supplied for driver spec under the utility contract.
    :param tmp_path: Value supplied for tmp path under the utility contract.
    :return: None; the operation mutates state, writes output or performs cleanup in
        place.
    """
    db_path = tmp_path / "browser_lifecycle.sqlite"
    output = io.StringIO()
    plugin = _RecorderLifecyclePlugin()
    with Database(
        metadata={"database_path": str(db_path)},
        db_type=driver_spec.db_type,
        create=True,
        backup=False,
        storage_startup_on_add=False,
    ) as db:
        shell = TextDatabaseBrowser(db, output=output, lifecycle_plugins=[plugin])
        rc = shell.run_commands(["summary 1", "quit"])
        assert rc == 0

    assert plugin.started == 1
    assert plugin.stopped == 1
    assert plugin.shutdown_reasons == ["command:quit"]


def test_text_browser_lifecycle_shutdown_runs_all_plugins(driver_spec, tmp_path: Path) -> None:
    """
    Perform the test text browser lifecycle shutdown runs all plugins operation under explicit file-format and conversion rules.

    Example:
        Exercise test text browser lifecycle shutdown runs all plugins through a consuming regression::

            python -m pytest -q tests/surfaces/test_text_browser.py


    :param driver_spec: Value supplied for driver spec under the utility contract.
    :param tmp_path: Value supplied for tmp path under the utility contract.
    :return: None; the operation mutates state, writes output or performs cleanup in
        place.
    """
    db_path = tmp_path / "browser_lifecycle_shutdown.sqlite"
    output = io.StringIO()
    recorder = _RecorderLifecyclePlugin()
    failing = _FailingShutdownPlugin()
    with Database(
        metadata={"database_path": str(db_path)},
        db_type=driver_spec.db_type,
        create=True,
        backup=False,
        storage_startup_on_add=False,
    ) as db:
        shell = TextDatabaseBrowser(
            db,
            output=output,
            lifecycle_plugins=[recorder, failing],
        )
        rc = shell.run_commands(["quit"])
        assert rc == 0

    # startup called for both
    assert recorder.started == 1
    assert failing.started == 1
    # shutdown still called for both even when one fails
    assert recorder.stopped == 1
    assert failing.stopped == 1
    rendered = output.getvalue()
    assert "WARNING: lifecycle shutdown errors:" in rendered
    assert "failing_shutdown" in rendered


def test_text_browser_new_store_wizard_creates_row(driver_spec, tmp_path: Path) -> None:
    """
    Perform the test text browser new store wizard creates row operation under explicit file-format and conversion rules.

    Example:
        Exercise test text browser new store wizard creates row through a consuming regression::

            python -m pytest -q tests/surfaces/test_text_browser.py


    :param driver_spec: Value supplied for driver spec under the utility contract.
    :param tmp_path: Value supplied for tmp path under the utility contract.
    :return: None; the operation mutates state, writes output or performs cleanup in
        place.
    """
    db_path = tmp_path / "browser_new_store.sqlite"
    output = io.StringIO()
    store_dir = tmp_path / "managed_store"
    assert not store_dir.exists()

    # kind, root path, create dir yes, name default, read-only default(no),
    # online default(yes), refresh storage manager no
    input_stream = io.StringIO(
        "\n".join(
            [
                "on_disk_existing_managed_drive",
                str(store_dir),
                "y",
                "",
                "",
                "",
                "n",
            ]
        )
        + "\n"
    )

    with _open_database_with_storage(
        database_path=db_path,
        db_type=driver_spec.db_type,
    ) as db:
        shell = TextDatabaseBrowser(db, input=input_stream, output=output)
        rc = shell.run_commands(["add store"])
        assert rc == 0

        rows = db.search("stores", "store_root_uri", str(store_dir.resolve()))
        assert len(rows) == 1
        row = rows[0]
        assert row["store_kind"] == "on_disk_existing_managed_drive"
        assert int(row["store_is_read_only"]) == 0
        assert row["store_online_status"] == "online"

    rendered = output.getvalue()
    assert "New store wizard" in rendered
    assert "wget_html_readonly" in rendered
    assert "Store saved:" in rendered


def test_text_browser_new_store_wizard_updates_existing_row(driver_spec, tmp_path: Path) -> None:
    """
    Perform the test text browser new store wizard updates existing row operation under explicit file-format and conversion rules.

    Example:
        Exercise test text browser new store wizard updates existing row through a consuming regression::

            python -m pytest -q tests/surfaces/test_text_browser.py


    :param driver_spec: Value supplied for driver spec under the utility contract.
    :param tmp_path: Value supplied for tmp path under the utility contract.
    :return: None; the operation mutates state, writes output or performs cleanup in
        place.
    """
    db_path = tmp_path / "browser_new_store_update.sqlite"
    output = io.StringIO()
    store_dir = tmp_path / "existing_store"
    store_dir.mkdir(parents=True, exist_ok=True)

    with _open_database_with_storage(
        database_path=db_path,
        db_type=driver_spec.db_type,
    ) as db:
        _insert_store_row(
            db,
            name="existing-store",
            kind="on_disk_existing_managed_drive",
            root_uri=str(store_dir.resolve()),
            is_read_only=0,
        )

        # unmanaged kind, root path, name default, read-only default(yes), online default(yes),
        # update existing yes (default), refresh no
        input_stream = io.StringIO(
            "\n".join(
                [
                    "on_disk_existing_unmanaged_drive",
                    str(store_dir),
                    "",
                    "",
                    "",
                    "",
                    "n",
                ]
            )
            + "\n"
        )

        shell = TextDatabaseBrowser(db, input=input_stream, output=output)
        rc = shell.run_commands(["add store"])
        assert rc == 0

        rows = db.search("stores", "store_root_uri", str(store_dir.resolve()))
        assert len(rows) == 1
        row = rows[0]
        assert row["store_kind"] == "on_disk_existing_unmanaged_drive"
        assert int(row["store_is_read_only"]) == 1


def test_text_browser_new_store_wizard_refresh_routes_via_core_operations(
    driver_spec,
    tmp_path: Path,
    monkeypatch,
) -> None:
    """
    Perform the test text browser new store wizard refresh routes via core operations operation under explicit file-format and conversion rules.

    Example:
        Exercise test text browser new store wizard refresh routes via core operations through a consuming regression::

            python -m pytest -q tests/surfaces/test_text_browser.py


    :param driver_spec: Value supplied for driver spec under the utility contract.
    :param tmp_path: Value supplied for tmp path under the utility contract.
    :param monkeypatch: Value supplied for monkeypatch under the utility contract.
    :return: The normalized value, metadata record, path, stream result or collection
        described above.
    """
    db_path = tmp_path / "browser_new_store_core_refresh.sqlite"
    output = io.StringIO()
    store_dir = tmp_path / "core_refresh_store"
    command_calls: list[tuple[str, dict[str, object] | None]] = []

    input_stream = io.StringIO(
        "\n".join(
            [
                "on_disk_existing_managed_drive",
                str(store_dir),
                "y",
                "",
                "",
                "",
                "",
            ]
        )
        + "\n"
    )

    def _unexpected_local_bootstrap(*args, **kwargs):
        """
        Perform the unexpected local bootstrap operation under explicit file-format and conversion rules.

        Example:
            Exercise test text browser new store wizard refresh routes via core operations. unexpected local bootstrap through a consuming regression::

                python -m pytest -q tests/surfaces/test_text_browser.py


        :param args: Positional values forwarded to the compatibility implementation.
        :param kwargs: Keyword values forwarded to the compatibility implementation.
        :return: None; the operation mutates state, writes output or performs cleanup in
            place.
        """
        del args, kwargs
        raise AssertionError("terminal should route store refresh via core when available")

    with Database(
        metadata={"database_path": str(db_path)},
        db_type=driver_spec.db_type,
        create=True,
        backup=False,
        storage_startup_on_add=False,
    ) as db:
        monkeypatch.setattr(type(db), "bootstrap_storage_manager", _unexpected_local_bootstrap)

        shell = TextDatabaseBrowser(db, input=input_stream, output=output)
        def _record_command(name: str, *, payload=None):
            """
            Perform the record command operation under explicit file-format and conversion rules.

            Example:
                Exercise test text browser new store wizard refresh routes via core operations. record command through a consuming regression::

                    python -m pytest -q tests/surfaces/test_text_browser.py


            :param name: Field, file, function or resource name addressed by the operation.
            :param payload: Value supplied for payload under the utility contract.
            :return: The normalized value, metadata record, path, stream result or collection
                described above.
            """
            payload_dict = dict(payload or {})
            command_calls.append((str(name), payload_dict))
            if name == "storage.store.save":
                from LiuXin_alpha.library.library import Library

                row = Library(
                    database=db,
                ).save_store_row(store_payload=payload_dict["store"])
                return {"store": row}
            if name == "storage.refresh":
                return {
                    "report": {
                        "discovered_configurations": 1,
                        "loaded_stores": 1,
                        "skipped_configurations": 0,
                        "failed_configurations": 0,
                    }
                }
            raise AssertionError(f"unexpected Core command: {name}")

        monkeypatch.setattr(shell, "execute_core_command", _record_command)

        rc = shell.run_commands(["add store"])
        assert rc == 0

        rows = db.search("stores", "store_root_uri", str(store_dir.resolve()))
        assert len(rows) == 1

    assert len(command_calls) == 2
    assert command_calls[0][0] == "storage.store.save"
    assert command_calls[0][1]["store"]["store_root_uri"] == str(
        store_dir.resolve()
    )
    assert command_calls[1] == (
        "storage.refresh",
        {"clear_existing": True},
    )
    rendered = output.getvalue()
    assert "Store saved:" in rendered
    assert "Storage bootstrap: discovered=1 loaded=1 skipped=0 failed=0" in rendered


def test_text_browser_new_store_wizard_refresh_works_with_default_core_runtime(driver_spec, tmp_path: Path) -> None:
    """
    Perform the test text browser new store wizard refresh works with default core runtime operation under explicit file-format and conversion rules.

    Example:
        Exercise test text browser new store wizard refresh works with default core runtime through a consuming regression::

            python -m pytest -q tests/surfaces/test_text_browser.py


    :param driver_spec: Value supplied for driver spec under the utility contract.
    :param tmp_path: Value supplied for tmp path under the utility contract.
    :return: None; the operation mutates state, writes output or performs cleanup in
        place.
    """
    db_path = tmp_path / "browser_new_store_default_core_refresh.sqlite"
    output = io.StringIO()
    store_dir = tmp_path / "default_core_refresh_store"

    input_stream = io.StringIO(
        "\n".join(
            [
                "on_disk_existing_managed_drive",
                str(store_dir),
                "y",
                "",
                "",
                "",
                "",
            ]
        )
        + "\n"
    )

    with _open_database_with_storage(
        database_path=db_path,
        db_type=driver_spec.db_type,
    ) as db:
        shell = TextDatabaseBrowser(db, input=input_stream, output=output)
        rc = shell.run_commands(["add store"])
        assert rc == 0

        rows = db.search("stores", "store_root_uri", str(store_dir.resolve()))
        assert len(rows) == 1
        report = getattr(db, "storage_bootstrap_report", None)
        assert report is not None
        assert report.discovered_configurations >= 1
        assert report.loaded_stores >= 1

    rendered = output.getvalue()
    assert "Storage bootstrap: discovered=1" in rendered


def test_text_browser_new_store_wizard_rejects_args(driver_spec, tmp_path: Path) -> None:
    """
    Perform the test text browser new store wizard rejects args operation under explicit file-format and conversion rules.

    Example:
        Exercise test text browser new store wizard rejects args through a consuming regression::

            python -m pytest -q tests/surfaces/test_text_browser.py


    :param driver_spec: Value supplied for driver spec under the utility contract.
    :param tmp_path: Value supplied for tmp path under the utility contract.
    :return: None; the operation mutates state, writes output or performs cleanup in
        place.
    """
    db_path = tmp_path / "browser_new_store_args.sqlite"
    output = io.StringIO()
    with Database(
        metadata={"database_path": str(db_path)},
        db_type=driver_spec.db_type,
        create=True,
        backup=False,
        storage_startup_on_add=False,
    ) as db:
        shell = TextDatabaseBrowser(db, output=output)
        with pytest.raises(ValueError):
            shell.execute_line("add store now")


def test_text_browser_add_group_lists_subcommands(driver_spec, tmp_path: Path) -> None:
    """
    Perform the test text browser add group lists subcommands operation under explicit file-format and conversion rules.

    Example:
        Exercise test text browser add group lists subcommands through a consuming regression::

            python -m pytest -q tests/surfaces/test_text_browser.py


    :param driver_spec: Value supplied for driver spec under the utility contract.
    :param tmp_path: Value supplied for tmp path under the utility contract.
    :return: None; the operation mutates state, writes output or performs cleanup in
        place.
    """
    db_path = tmp_path / "browser_add_group.sqlite"
    output = io.StringIO()
    with Database(
        metadata={"database_path": str(db_path)},
        db_type=driver_spec.db_type,
        create=True,
        backup=False,
        storage_startup_on_add=False,
    ) as db:
        shell = TextDatabaseBrowser(db, output=output)
        assert shell.execute_line("add")
    rendered = output.getvalue()
    assert "Available `add` subcommands:" in rendered
    assert "add store" in rendered
    assert "add creator" in rendered
    assert "add expression" in rendered
    assert "add genre" in rendered
    assert "add item" in rendered
    assert "add note" in rendered
    assert "add organisation" in rendered
    assert "add publisher" in rendered
    assert "add series" in rendered
    assert "add subject" in rendered
    assert "add tag" in rendered
    assert "add title" in rendered
    assert "add work" in rendered
    assert "add manifestation" in rendered


def test_text_browser_new_group_alias_lists_add_subcommands(driver_spec, tmp_path: Path) -> None:
    """
    Perform the test text browser new group alias lists add subcommands operation under explicit file-format and conversion rules.

    Example:
        Exercise test text browser new group alias lists add subcommands through a consuming regression::

            python -m pytest -q tests/surfaces/test_text_browser.py


    :param driver_spec: Value supplied for driver spec under the utility contract.
    :param tmp_path: Value supplied for tmp path under the utility contract.
    :return: None; the operation mutates state, writes output or performs cleanup in
        place.
    """
    db_path = tmp_path / "browser_new_group_alias.sqlite"
    output = io.StringIO()
    with Database(
        metadata={"database_path": str(db_path)},
        db_type=driver_spec.db_type,
        create=True,
        backup=False,
        storage_startup_on_add=False,
    ) as db:
        shell = TextDatabaseBrowser(db, output=output)
        assert shell.execute_line("new")
    rendered = output.getvalue()
    assert "Available `add` subcommands:" in rendered
    assert "add series" in rendered
    assert "add work" in rendered


def test_text_browser_on_group_lists_subcommands(driver_spec, tmp_path: Path) -> None:
    """
    Perform the test text browser on group lists subcommands operation under explicit file-format and conversion rules.

    Example:
        Exercise test text browser on group lists subcommands through a consuming regression::

            python -m pytest -q tests/surfaces/test_text_browser.py


    :param driver_spec: Value supplied for driver spec under the utility contract.
    :param tmp_path: Value supplied for tmp path under the utility contract.
    :return: None; the operation mutates state, writes output or performs cleanup in
        place.
    """
    db_path = tmp_path / "browser_on_group.sqlite"
    output = io.StringIO()
    with Database(
        metadata={"database_path": str(db_path)},
        db_type=driver_spec.db_type,
        create=True,
        backup=False,
        storage_startup_on_add=False,
    ) as db:
        shell = TextDatabaseBrowser(db, output=output)
        assert shell.execute_line("on")
    rendered = output.getvalue()
    assert "Available `on` subcommands:" in rendered
    assert "on note" in rendered
    assert "on tag" in rendered
    assert "on genre" in rendered
    assert "on subject" in rendered
    assert "on language" in rendered
    assert "on series" in rendered


def test_text_browser_off_group_lists_subcommands(driver_spec, tmp_path: Path) -> None:
    """
    Perform the test text browser off group lists subcommands operation under explicit file-format and conversion rules.

    Example:
        Exercise test text browser off group lists subcommands through a consuming regression::

            python -m pytest -q tests/surfaces/test_text_browser.py


    :param driver_spec: Value supplied for driver spec under the utility contract.
    :param tmp_path: Value supplied for tmp path under the utility contract.
    :return: None; the operation mutates state, writes output or performs cleanup in
        place.
    """
    db_path = tmp_path / "browser_off_group.sqlite"
    output = io.StringIO()
    with Database(
        metadata={"database_path": str(db_path)},
        db_type=driver_spec.db_type,
        create=True,
        backup=False,
        storage_startup_on_add=False,
    ) as db:
        shell = TextDatabaseBrowser(db, output=output)
        assert shell.execute_line("off")
    rendered = output.getvalue()
    assert "Available `off` subcommands:" in rendered
    assert "off note" in rendered
    assert "off tag" in rendered
    assert "off genre" in rendered
    assert "off subject" in rendered
    assert "off language" in rendered
    assert "off series" in rendered


def test_text_browser_show_group_lists_subcommands(driver_spec, tmp_path: Path) -> None:
    """
    Perform the test text browser show group lists subcommands operation under explicit file-format and conversion rules.

    Example:
        Exercise test text browser show group lists subcommands through a consuming regression::

            python -m pytest -q tests/surfaces/test_text_browser.py


    :param driver_spec: Value supplied for driver spec under the utility contract.
    :param tmp_path: Value supplied for tmp path under the utility contract.
    :return: None; the operation mutates state, writes output or performs cleanup in
        place.
    """
    db_path = tmp_path / "browser_show_group.sqlite"
    output = io.StringIO()
    with Database(
        metadata={"database_path": str(db_path)},
        db_type=driver_spec.db_type,
        create=True,
        backup=False,
        storage_startup_on_add=False,
    ) as db:
        shell = TextDatabaseBrowser(db, output=output)
        assert shell.execute_line("show")
    rendered = output.getvalue()
    assert "Available `show` subcommands:" in rendered
    assert "show tags" in rendered
    assert "show notes" in rendered
    assert "show genres" in rendered
    assert "show subjects" in rendered
    assert "show language" in rendered
    assert "show series" in rendered
    assert "show all" in rendered


def test_text_browser_ingest_group_lists_subcommands(driver_spec, tmp_path: Path) -> None:
    """
    Perform the test text browser ingest group lists subcommands operation under explicit file-format and conversion rules.

    Example:
        Exercise test text browser ingest group lists subcommands through a consuming regression::

            python -m pytest -q tests/surfaces/test_text_browser.py


    :param driver_spec: Value supplied for driver spec under the utility contract.
    :param tmp_path: Value supplied for tmp path under the utility contract.
    :return: None; the operation mutates state, writes output or performs cleanup in
        place.
    """
    db_path = tmp_path / "browser_ingest_group.sqlite"
    output = io.StringIO()
    with Database(
        metadata={"database_path": str(db_path)},
        db_type=driver_spec.db_type,
        create=True,
        backup=False,
        storage_startup_on_add=False,
    ) as db:
        shell = TextDatabaseBrowser(db, output=output)
        assert shell.execute_line("ingest")
    rendered = output.getvalue()
    assert "Available `ingest` subcommands:" in rendered
    assert "ingest disk <path>" in rendered


def test_text_browser_ingest_disk_registers_ebook_files(driver_spec, tmp_path: Path) -> None:
    """
    Perform the test text browser ingest disk registers ebook files operation under explicit file-format and conversion rules.

    Example:
        Exercise test text browser ingest disk registers ebook files through a consuming regression::

            python -m pytest -q tests/surfaces/test_text_browser.py


    :param driver_spec: Value supplied for driver spec under the utility contract.
    :param tmp_path: Value supplied for tmp path under the utility contract.
    :return: None; the operation mutates state, writes output or performs cleanup in
        place.
    """
    db_path = tmp_path / "browser_ingest_disk.sqlite"
    output = io.StringIO()
    ingest_root = tmp_path / "ingest_root"
    (ingest_root / "nested").mkdir(parents=True, exist_ok=True)
    (ingest_root / "book1.epub").write_bytes(b"epub-one")
    (ingest_root / "nested" / "book2.mobi").write_bytes(b"mobi-two")
    (ingest_root / "ignore.bin").write_bytes(b"not-an-ebook")

    with Database(
        metadata={"database_path": str(db_path)},
        db_type=driver_spec.db_type,
        create=True,
        backup=False,
        storage_startup_on_add=False,
    ) as db:
        ensure_surface_asset_tables(db, include_file_store_links=True)
        with _durable_browser(db_path, driver_spec, output=output) as (shell, core):
            assert shell.run_commands(
                [
                    'ingest disk "{}" --no-refresh'.format(str(ingest_root)),
                ]
            ) == 0

        # The scan records native Replicas, not legacy files rows.
        keys = _native_replica_keys(db_path, driver_spec)
        assert keys == {"book1.epub", "nested/book2.mobi"}

    rendered = output.getvalue()
    assert "Ingest completed:" in rendered
    assert "Results" in rendered
    assert "inserted_assets" in rendered


def test_text_browser_ingest_disk_respects_extensions_filter(driver_spec, tmp_path: Path) -> None:
    """
    Perform the test text browser ingest disk respects extensions filter operation under explicit file-format and conversion rules.

    Example:
        Exercise test text browser ingest disk respects extensions filter through a consuming regression::

            python -m pytest -q tests/surfaces/test_text_browser.py


    :param driver_spec: Value supplied for driver spec under the utility contract.
    :param tmp_path: Value supplied for tmp path under the utility contract.
    :return: None; the operation mutates state, writes output or performs cleanup in
        place.
    """
    db_path = tmp_path / "browser_ingest_disk_extensions.sqlite"
    output = io.StringIO()
    ingest_root = tmp_path / "ingest_extensions_root"
    ingest_root.mkdir(parents=True, exist_ok=True)
    (ingest_root / "only.epub").write_bytes(b"epub")
    (ingest_root / "this.pdf").write_bytes(b"pdf")
    (ingest_root / "and.fb2").write_bytes(b"fb2")

    with Database(
        metadata={"database_path": str(db_path)},
        db_type=driver_spec.db_type,
        create=True,
        backup=False,
        storage_startup_on_add=False,
    ) as db:
        ensure_surface_asset_tables(db, include_file_store_links=True)
        with _durable_browser(db_path, driver_spec, output=output) as (shell, core):
            assert shell.run_commands(
                [
                    'ingest disk "{}" --extensions pdf --no-refresh'.format(str(ingest_root)),
                ]
            ) == 0

        # The scan records native Replicas, not legacy files rows.
        assert _native_replica_keys(db_path, driver_spec) == {"this.pdf"}


def test_text_browser_sync_group_lists_subcommands(driver_spec, tmp_path: Path) -> None:
    """
    Perform the test text browser sync group lists subcommands operation under explicit file-format and conversion rules.

    Example:
        Exercise test text browser sync group lists subcommands through a consuming regression::

            python -m pytest -q tests/surfaces/test_text_browser.py


    :param driver_spec: Value supplied for driver spec under the utility contract.
    :param tmp_path: Value supplied for tmp path under the utility contract.
    :return: None; the operation mutates state, writes output or performs cleanup in
        place.
    """
    db_path = tmp_path / "browser_sync_group.sqlite"
    output = io.StringIO()
    with Database(
        metadata={"database_path": str(db_path)},
        db_type=driver_spec.db_type,
        create=True,
        backup=False,
        storage_startup_on_add=False,
    ) as db:
        shell = TextDatabaseBrowser(db, output=output)
        assert shell.execute_line("sync")
    rendered = output.getvalue()
    assert "Available `sync` subcommands:" in rendered
    assert "sync store <store_id|store_name> [to-db]" in rendered


def test_text_browser_sync_store_by_id_registers_ebook_files(driver_spec, tmp_path: Path) -> None:
    """
    Perform the test text browser sync store by id registers ebook files operation under explicit file-format and conversion rules.

    Example:
        Exercise test text browser sync store by id registers ebook files through a consuming regression::

            python -m pytest -q tests/surfaces/test_text_browser.py


    :param driver_spec: Value supplied for driver spec under the utility contract.
    :param tmp_path: Value supplied for tmp path under the utility contract.
    :return: None; the operation mutates state, writes output or performs cleanup in
        place.
    """
    db_path = tmp_path / "browser_sync_store_by_id.sqlite"
    output = io.StringIO()
    sync_root = tmp_path / "sync_root"
    (sync_root / "nested").mkdir(parents=True, exist_ok=True)
    (sync_root / "book1.epub").write_bytes(b"epub-one")
    (sync_root / "nested" / "book2.mobi").write_bytes(b"mobi-two")
    (sync_root / "ignore.bin").write_bytes(b"not-an-ebook")

    with Database(
        metadata={"database_path": str(db_path)},
        db_type=driver_spec.db_type,
        create=True,
        backup=False,
        storage_startup_on_add=False,
    ) as db:
        store_id = _insert_store_row(
            db,
            name="sync-by-id-store",
            kind="on_disk_existing_unmanaged_drive",
            root_uri=str(sync_root.resolve()),
            is_read_only=1,
        )

        with _durable_browser(db_path, driver_spec, output=output) as (shell, core):
            assert shell.run_commands(
                [
                    "sync store {} to-db --no-refresh".format(store_id),
                ]
            ) == 0

        # The scan records native Replicas, not legacy files rows.
        keys = _native_replica_keys(db_path, driver_spec)
        assert keys == {"book1.epub", "nested/book2.mobi"}

    rendered = output.getvalue()
    assert "Sync completed:" in rendered
    assert "Results" in rendered
    assert "inserted_files" in rendered


def test_text_browser_sync_store_compact_subcommand_ref(driver_spec, tmp_path: Path) -> None:
    """
    Perform the test text browser sync store compact subcommand ref operation under explicit file-format and conversion rules.

    Example:
        Exercise test text browser sync store compact subcommand ref through a consuming regression::

            python -m pytest -q tests/surfaces/test_text_browser.py


    :param driver_spec: Value supplied for driver spec under the utility contract.
    :param tmp_path: Value supplied for tmp path under the utility contract.
    :return: None; the operation mutates state, writes output or performs cleanup in
        place.
    """
    db_path = tmp_path / "browser_sync_store_compact_subcommand_ref.sqlite"
    output = io.StringIO()
    sync_root = tmp_path / "sync_compact_ref_root"
    sync_root.mkdir(parents=True, exist_ok=True)
    (sync_root / "book.epub").write_bytes(b"epub")

    with Database(
        metadata={"database_path": str(db_path)},
        db_type=driver_spec.db_type,
        create=True,
        backup=False,
        storage_startup_on_add=False,
    ) as db:
        store_id = _insert_store_row(
            db,
            name="sync-compact-store",
            kind="on_disk_existing_unmanaged_drive",
            root_uri=str(sync_root.resolve()),
            is_read_only=1,
        )

        with _durable_browser(db_path, driver_spec, output=output) as (shell, core):
            assert shell.run_commands(
                [
                    "sync store:{} --no-refresh".format(store_id),
                ]
            ) == 0

        assert _native_replica_keys(db_path, driver_spec) == {"book.epub"}

    rendered = output.getvalue()
    assert "Sync completed:" in rendered


def test_text_browser_sync_store_by_name_respects_extensions_filter(driver_spec, tmp_path: Path) -> None:
    """
    Perform the test text browser sync store by name respects extensions filter operation under explicit file-format and conversion rules.

    Example:
        Exercise test text browser sync store by name respects extensions filter through a consuming regression::

            python -m pytest -q tests/surfaces/test_text_browser.py


    :param driver_spec: Value supplied for driver spec under the utility contract.
    :param tmp_path: Value supplied for tmp path under the utility contract.
    :return: None; the operation mutates state, writes output or performs cleanup in
        place.
    """
    db_path = tmp_path / "browser_sync_store_by_name.sqlite"
    output = io.StringIO()
    sync_root = tmp_path / "sync_by_name_root"
    sync_root.mkdir(parents=True, exist_ok=True)
    (sync_root / "first.epub").write_bytes(b"epub")
    (sync_root / "second.pdf").write_bytes(b"pdf")
    (sync_root / "third.fb2").write_bytes(b"fb2")

    with Database(
        metadata={"database_path": str(db_path)},
        db_type=driver_spec.db_type,
        create=True,
        backup=False,
        storage_startup_on_add=False,
    ) as db:
        _insert_store_row(
            db,
            name="sync-by-name-store",
            kind="on_disk_existing_unmanaged_drive",
            root_uri=str(sync_root.resolve()),
            is_read_only=1,
        )

        with _durable_browser(db_path, driver_spec, output=output) as (shell, core):
            assert shell.run_commands(
                [
                    'sync store "sync-by-name-store" to-db --extensions pdf --no-refresh',
                ]
            ) == 0

        assert _native_replica_keys(db_path, driver_spec) == {"second.pdf"}


def test_text_browser_sync_store_no_progress_suppresses_progress_lines(driver_spec, tmp_path: Path) -> None:
    """
    Perform the test text browser sync store no progress suppresses progress lines operation under explicit file-format and conversion rules.

    Example:
        Exercise test text browser sync store no progress suppresses progress lines through a consuming regression::

            python -m pytest -q tests/surfaces/test_text_browser.py


    :param driver_spec: Value supplied for driver spec under the utility contract.
    :param tmp_path: Value supplied for tmp path under the utility contract.
    :return: None; the operation mutates state, writes output or performs cleanup in
        place.
    """
    db_path = tmp_path / "browser_sync_store_no_progress.sqlite"
    output = io.StringIO()
    sync_root = tmp_path / "sync_no_progress_root"
    sync_root.mkdir(parents=True, exist_ok=True)
    (sync_root / "first.epub").write_bytes(b"epub")

    with Database(
        metadata={"database_path": str(db_path)},
        db_type=driver_spec.db_type,
        create=True,
        backup=False,
        storage_startup_on_add=False,
    ) as db:
        store_id = _insert_store_row(
            db,
            name="sync-no-progress-store",
            kind="on_disk_existing_unmanaged_drive",
            root_uri=str(sync_root.resolve()),
            is_read_only=1,
        )

        with _durable_browser(db_path, driver_spec, output=output) as (shell, core):
            assert shell.run_commands(
                [
                    "sync store {} --no-refresh --no-progress".format(store_id),
                ]
            ) == 0

    rendered = output.getvalue()
    assert "Sync completed:" in rendered
    assert "Sync started:" not in rendered
    assert "Sync progress:" not in rendered


def test_text_browser_sync_store_json_output_disables_progress_lines(driver_spec, tmp_path: Path) -> None:
    """
    Perform the test text browser sync store json output disables progress lines operation under explicit file-format and conversion rules.

    Example:
        Exercise test text browser sync store json output disables progress lines through a consuming regression::

            python -m pytest -q tests/surfaces/test_text_browser.py


    :param driver_spec: Value supplied for driver spec under the utility contract.
    :param tmp_path: Value supplied for tmp path under the utility contract.
    :return: None; the operation mutates state, writes output or performs cleanup in
        place.
    """
    db_path = tmp_path / "browser_sync_store_json_output.sqlite"
    output = io.StringIO()
    sync_root = tmp_path / "sync_json_root"
    sync_root.mkdir(parents=True, exist_ok=True)
    (sync_root / "first.epub").write_bytes(b"epub")

    with Database(
        metadata={"database_path": str(db_path)},
        db_type=driver_spec.db_type,
        create=True,
        backup=False,
        storage_startup_on_add=False,
    ) as db:
        store_id = _insert_store_row(
            db,
            name="sync-json-store",
            kind="on_disk_existing_unmanaged_drive",
            root_uri=str(sync_root.resolve()),
            is_read_only=1,
        )

        with _durable_browser(db_path, driver_spec, output=output) as (shell, core):
            assert shell.run_commands(
                [
                    "sync store {} --no-refresh --json".format(store_id),
                ]
            ) == 0

    rendered = output.getvalue().strip()
    assert rendered.startswith("{")
    # A local scan reports its native Store UUID.
    assert '"store_uuid"' in rendered
    assert "Sync started:" not in rendered
    assert "Sync progress:" not in rendered


def test_text_browser_sync_store_background_submits_job(driver_spec, tmp_path: Path, monkeypatch) -> None:
    """
    Perform the test text browser sync store background submits job operation under explicit file-format and conversion rules.

    Example:
        Exercise test text browser sync store background submits job through a consuming regression::

            python -m pytest -q tests/surfaces/test_text_browser.py


    :param driver_spec: Value supplied for driver spec under the utility contract.
    :param tmp_path: Value supplied for tmp path under the utility contract.
    :param monkeypatch: Value supplied for monkeypatch under the utility contract.
    :return: The normalized value, metadata record, path, stream result or collection
        described above.
    """
    db_path = tmp_path / "browser_sync_store_background.sqlite"
    output = io.StringIO()
    sync_root = tmp_path / "sync_background_root"
    sync_root.mkdir(parents=True, exist_ok=True)
    (sync_root / "first.epub").write_bytes(b"epub")

    captured_kwargs: dict[str, object] = {}

    def _fake_run_sync_store_job(**kwargs):
        """
        Perform the fake run sync store job operation under explicit file-format and conversion rules.

        Example:
            Exercise test text browser sync store background submits job. fake run sync store job through a consuming regression::

                python -m pytest -q tests/surfaces/test_text_browser.py


        :param kwargs: Keyword values forwarded to the compatibility implementation.
        :return: The normalized value, metadata record, path, stream result or collection
            described above.
        """
        captured_kwargs.update(kwargs)
        return {"store_row_id": 1, "inserted_files": 1, "errors": []}

    monkeypatch.setattr(core_workflow_jobs, "run_sync_store_job", _fake_run_sync_store_job)

    with Database(
        metadata={"database_path": str(db_path)},
        db_type=driver_spec.db_type,
        create=True,
        backup=False,
        storage_startup_on_add=False,
    ) as db:
        store_id = _insert_store_row(
            db,
            name="sync-background-store",
            kind="on_disk_existing_unmanaged_drive",
            root_uri=str(sync_root.resolve()),
            is_read_only=1,
        )

        with _durable_browser(db_path, driver_spec, output=output) as (shell, core):
            assert shell.execute_line(
                "sync store {} --background --job-timeout-s 5 --job-no-output".format(store_id)
            )

            jobs = core.durable_jobs.list()
            assert len(jobs) == 1
            info = core.durable_jobs.wait(jobs[0].job_id, timeout=10.0)
            assert info.state == "succeeded"

    rendered = output.getvalue()
    assert "Sync job submitted:" in rendered
    assert "Use `jobs show " in rendered
    assert captured_kwargs.get("mode") == "local"
    assert captured_kwargs.get("database_path") == str(db_path)
    assert captured_kwargs.get("db_type") == driver_spec.db_type
    assert captured_kwargs.get("crawler_incremental_db_writes") is True


def test_text_browser_sync_store_background_job_panel_attaches(driver_spec, tmp_path: Path, monkeypatch) -> None:
    """
    Perform the test text browser sync store background job panel attaches operation under explicit file-format and conversion rules.

    Example:
        Exercise test text browser sync store background job panel attaches through a consuming regression::

            python -m pytest -q tests/surfaces/test_text_browser.py


    :param driver_spec: Value supplied for driver spec under the utility contract.
    :param tmp_path: Value supplied for tmp path under the utility contract.
    :param monkeypatch: Value supplied for monkeypatch under the utility contract.
    :return: The normalized value, metadata record, path, stream result or collection
        described above.
    """
    db_path = tmp_path / "browser_sync_store_background_panel.sqlite"
    output = io.StringIO()
    sync_root = tmp_path / "sync_background_panel_root"
    sync_root.mkdir(parents=True, exist_ok=True)
    (sync_root / "first.epub").write_bytes(b"epub")

    captured_kwargs: dict[str, object] = {}

    def _fake_run_sync_store_job(**kwargs):
        """
        Perform the fake run sync store job operation under explicit file-format and conversion rules.

        Example:
            Exercise test text browser sync store background job panel attaches. fake run sync store job through a consuming regression::

                python -m pytest -q tests/surfaces/test_text_browser.py


        :param kwargs: Keyword values forwarded to the compatibility implementation.
        :return: The normalized value, metadata record, path, stream result or collection
            described above.
        """
        captured_kwargs.update(kwargs)
        return {"store_row_id": 1, "inserted_files": 1, "errors": []}

    monkeypatch.setattr(core_workflow_jobs, "run_sync_store_job", _fake_run_sync_store_job)

    with Database(
        metadata={"database_path": str(db_path)},
        db_type=driver_spec.db_type,
        create=True,
        backup=False,
        storage_startup_on_add=False,
    ) as db:
        store_id = _insert_store_row(
            db,
            name="sync-background-panel-store",
            kind="on_disk_existing_unmanaged_drive",
            root_uri=str(sync_root.resolve()),
            is_read_only=1,
        )

        with _durable_browser(db_path, driver_spec, output=output, browser_class=_PanelAwareBrowser) as (shell, core):
            assert shell.execute_line(
                "sync store {} --background --job-timeout-s 5 --job-panel".format(store_id)
            )

            jobs = core.durable_jobs.list()
            assert len(jobs) == 1
            info = core.durable_jobs.wait(jobs[0].job_id, timeout=10.0)
            assert info.state == "succeeded"
            assert shell.panel_job_id == jobs[0].job_id

    rendered = output.getvalue()
    assert "output_panel" in rendered
    assert "attached to job" in rendered
    assert captured_kwargs.get("mode") == "local"


def test_text_browser_telemetry_panel_attaches_and_detaches(driver_spec, tmp_path: Path) -> None:
    """
    Perform the test text browser telemetry panel attaches and detaches operation under explicit file-format and conversion rules.

    Example:
        Exercise test text browser telemetry panel attaches and detaches through a consuming regression::

            python -m pytest -q tests/surfaces/test_text_browser.py


    :param driver_spec: Value supplied for driver spec under the utility contract.
    :param tmp_path: Value supplied for tmp path under the utility contract.
    :return: None; the operation mutates state, writes output or performs cleanup in
        place.
    """
    db_path = tmp_path / "browser_telemetry_panel.sqlite"
    output = io.StringIO()

    with Database(
        metadata={"database_path": str(db_path)},
        db_type=driver_spec.db_type,
        create=True,
        backup=False,
        storage_startup_on_add=False,
    ) as db:
        _insert_store_row(
            db,
            name="telemetry-store",
            kind="on_disk_existing_unmanaged_drive",
            root_uri=str(tmp_path / "telemetry-root"),
            is_read_only=1,
        )

        shell = _PanelAwareBrowser(db, output=output)
        assert shell.execute_line("telemetry panel on files folders")
        assert shell.telemetry_tables == ("files", "folders")
        assert shell.execute_line("telemetry panel off")
        assert shell.telemetry_tables is None

    rendered = output.getvalue()
    assert "Telemetry panel attached." in rendered
    assert "files,folders" in rendered or "files, folders" in rendered
    assert "Telemetry panel detached." in rendered


def test_text_browser_sync_store_background_forwards_wget_incremental_flag(driver_spec, tmp_path: Path, monkeypatch) -> None:
    """
    Perform the test text browser sync store background forwards wget incremental flag operation under explicit file-format and conversion rules.

    Example:
        Exercise test text browser sync store background forwards wget incremental flag through a consuming regression::

            python -m pytest -q tests/surfaces/test_text_browser.py


    :param driver_spec: Value supplied for driver spec under the utility contract.
    :param tmp_path: Value supplied for tmp path under the utility contract.
    :param monkeypatch: Value supplied for monkeypatch under the utility contract.
    :return: The normalized value, metadata record, path, stream result or collection
        described above.
    """
    db_path = tmp_path / "browser_sync_store_background_wget_incremental_flag.sqlite"
    output = io.StringIO()
    sync_root = tmp_path / "sync_background_wget_incremental_flag_root"
    sync_root.mkdir(parents=True, exist_ok=True)
    (sync_root / "first.epub").write_bytes(b"epub")

    captured_kwargs: dict[str, object] = {}

    def _fake_run_sync_store_job(**kwargs):
        """
        Perform the fake run sync store job operation under explicit file-format and conversion rules.

        Example:
            Exercise test text browser sync store background forwards wget incremental flag. fake run sync store job through a consuming regression::

                python -m pytest -q tests/surfaces/test_text_browser.py


        :param kwargs: Keyword values forwarded to the compatibility implementation.
        :return: The normalized value, metadata record, path, stream result or collection
            described above.
        """
        captured_kwargs.update(kwargs)
        return {"store_row_id": 1, "inserted_files": 1, "errors": []}

    monkeypatch.setattr(core_workflow_jobs, "run_sync_store_job", _fake_run_sync_store_job)

    with Database(
        metadata={"database_path": str(db_path)},
        db_type=driver_spec.db_type,
        create=True,
        backup=False,
        storage_startup_on_add=False,
    ) as db:
        store_id = _insert_store_row(
            db,
            name="sync-background-wget-incremental-flag-store",
            kind="on_disk_existing_unmanaged_drive",
            root_uri=str(sync_root.resolve()),
            is_read_only=1,
        )

        with _durable_browser(db_path, driver_spec, output=output) as (shell, core):
            assert shell.execute_line(
                "sync store {} --background --crawler-no-incremental-db-writes".format(
                    store_id
                )
            )
            jobs = core.durable_jobs.list()
            assert len(jobs) == 1
            info = core.durable_jobs.wait(jobs[0].job_id, timeout=10.0)
            assert info.state == "succeeded"

    assert captured_kwargs.get("crawler_incremental_db_writes") is False


def test_sync_store_parser_preserves_separate_dash_prefixed_wget_arg() -> None:
    """
    Perform the test sync store parser preserves separate dash prefixed wget arg operation under explicit file-format and conversion rules.

    Example:
        Exercise test sync store parser preserves separate dash prefixed wget arg through a consuming regression::

            python -m pytest -q tests/surfaces/test_text_browser.py


    :return: None; the operation mutates state, writes output or performs cleanup in
        place.
    """
    options = sync_command_module._parse_sync_store_options(
        ["4", "--wget-arg", "--timeout=5"],
        usage=sync_command_module.SyncStoreCommand.usage,
    )

    assert options.store_ref == "4"
    assert options.wget_args == ("--timeout=5",)


def test_text_browser_sync_store_background_rejects_json_mode(driver_spec, tmp_path: Path) -> None:
    """
    Perform the test text browser sync store background rejects json mode operation under explicit file-format and conversion rules.

    Example:
        Exercise test text browser sync store background rejects json mode through a consuming regression::

            python -m pytest -q tests/surfaces/test_text_browser.py


    :param driver_spec: Value supplied for driver spec under the utility contract.
    :param tmp_path: Value supplied for tmp path under the utility contract.
    :return: None; the operation mutates state, writes output or performs cleanup in
        place.
    """
    db_path = tmp_path / "browser_sync_store_background_json.sqlite"
    output = io.StringIO()
    sync_root = tmp_path / "sync_background_json_root"
    sync_root.mkdir(parents=True, exist_ok=True)

    manager = InMemoryJobManager(max_workers=1, default_backend="serial")
    try:
        with Database(
            metadata={"database_path": str(db_path)},
            db_type=driver_spec.db_type,
            create=True,
            backup=False,
            storage_startup_on_add=False,
        ) as db:
            store_id = _insert_store_row(
                db,
                name="sync-background-json-store",
                kind="on_disk_existing_unmanaged_drive",
                root_uri=str(sync_root.resolve()),
                is_read_only=1,
            )

            shell = TextDatabaseBrowser(db, output=output, job_manager=manager)
            with pytest.raises(ValueError):
                shell.execute_line("sync store {} --background --json".format(store_id))
    finally:
        manager.shutdown(wait=True, cancel_pending=True)


def test_text_browser_sync_store_job_panel_requires_background(driver_spec, tmp_path: Path) -> None:
    """
    Perform the test text browser sync store job panel requires background operation under explicit file-format and conversion rules.

    Example:
        Exercise test text browser sync store job panel requires background through a consuming regression::

            python -m pytest -q tests/surfaces/test_text_browser.py


    :param driver_spec: Value supplied for driver spec under the utility contract.
    :param tmp_path: Value supplied for tmp path under the utility contract.
    :return: None; the operation mutates state, writes output or performs cleanup in
        place.
    """
    db_path = tmp_path / "browser_sync_store_job_panel_requires_background.sqlite"
    output = io.StringIO()
    sync_root = tmp_path / "sync_job_panel_requires_background_root"
    sync_root.mkdir(parents=True, exist_ok=True)
    (sync_root / "first.epub").write_bytes(b"epub")

    with Database(
        metadata={"database_path": str(db_path)},
        db_type=driver_spec.db_type,
        create=True,
        backup=False,
        storage_startup_on_add=False,
    ) as db:
        store_id = _insert_store_row(
            db,
            name="sync-job-panel-store",
            kind="on_disk_existing_unmanaged_drive",
            root_uri=str(sync_root.resolve()),
            is_read_only=1,
        )
        shell = TextDatabaseBrowser(db, output=output)
        with pytest.raises(ValueError):
            shell.execute_line("sync store {} --job-panel --no-refresh".format(store_id))


def test_text_browser_sync_store_background_core_requires_job_id(driver_spec, tmp_path: Path, monkeypatch) -> None:
    """
    Perform the test text browser sync store background core requires job id operation under explicit file-format and conversion rules.

    Example:
        Exercise test text browser sync store background core requires job id through a consuming regression::

            python -m pytest -q tests/surfaces/test_text_browser.py


    :param driver_spec: Value supplied for driver spec under the utility contract.
    :param tmp_path: Value supplied for tmp path under the utility contract.
    :param monkeypatch: Value supplied for monkeypatch under the utility contract.
    :return: None; the operation mutates state, writes output or performs cleanup in
        place.
    """
    db_path = tmp_path / "browser_sync_store_background_core_job_id.sqlite"
    output = io.StringIO()
    sync_root = tmp_path / "sync_background_core_job_id_root"
    sync_root.mkdir(parents=True, exist_ok=True)
    (sync_root / "first.epub").write_bytes(b"epub")

    manager = InMemoryJobManager(max_workers=1, default_backend="serial")
    try:
        with Database(
            metadata={"database_path": str(db_path)},
            db_type=driver_spec.db_type,
            create=True,
            backup=False,
            storage_startup_on_add=False,
        ) as db:
            store_id = _insert_store_row(
                db,
                name="sync-background-core-job-id-store",
                kind="on_disk_existing_unmanaged_drive",
                root_uri=str(sync_root.resolve()),
                is_read_only=1,
            )

            shell = TextDatabaseBrowser(db, output=output, job_manager=manager)
            monkeypatch.setattr(shell, "supports_core_commands", lambda: True)
            monkeypatch.setattr(shell, "execute_core_command", lambda name, payload=None: {})

            with pytest.raises(RuntimeError, match="did not return a job id"):
                shell.execute_line("sync store {} --background --job-backend serial".format(store_id))

            assert manager.list() == []
    finally:
        manager.shutdown(wait=True, cancel_pending=True)


def test_text_browser_sync_store_rclone_uses_rate_limit_option(driver_spec, tmp_path: Path, monkeypatch) -> None:
    """
    Perform the test text browser sync store rclone uses rate limit option operation under explicit file-format and conversion rules.

    Example:
        Exercise test text browser sync store rclone uses rate limit option through a consuming regression::

            python -m pytest -q tests/surfaces/test_text_browser.py


    :param driver_spec: Value supplied for driver spec under the utility contract.
    :param tmp_path: Value supplied for tmp path under the utility contract.
    :param monkeypatch: Value supplied for monkeypatch under the utility contract.
    :return: The normalized value, metadata record, path, stream result or collection
        described above.
    """
    db_path = tmp_path / "browser_sync_store_rclone.sqlite"
    output = io.StringIO()
    captured_extra_args: list[tuple[str, ...]] = []

    def _fake_run_rclone_json(args, **kwargs):
        """
        Perform the fake run rclone json operation under explicit file-format and conversion rules.

        Example:
            Exercise test text browser sync store rclone uses rate limit option. fake run rclone json through a consuming regression::

                python -m pytest -q tests/surfaces/test_text_browser.py


        :param args: Positional values forwarded to the compatibility implementation.
        :param kwargs: Keyword values forwarded to the compatibility implementation.
        :return: The normalized value, metadata record, path, stream result or collection
            described above.
        """
        captured_extra_args.append(tuple(kwargs.get("extra_args", ())))
        if list(args[:3]) == ["lsjson", "-R", "--files-only"]:
            return [{"Path": "books/one.epub", "Name": "one.epub", "Size": 11, "ModTime": "2025-01-02T03:04:05Z"}]
        return []

    monkeypatch.setattr(rclone_backend_module, "run_rclone_json", _fake_run_rclone_json)
    monkeypatch.setattr(
        rclone_backend_module.RcloneHttpReadOnlyStorageBackend,
        "spawn_rclone_process",
        _disable_rclone_streaming,
    )

    with Database(
        metadata={"database_path": str(db_path)},
        db_type=driver_spec.db_type,
        create=True,
        backup=False,
        storage_startup_on_add=False,
    ) as db:
        store_id = _insert_store_row(
            db,
            name="sync-rclone-store",
            kind="rclone_http_readonly",
            root_uri="remote:",
            access_protocol="rclone",
            is_read_only=1,
        )

        with _durable_browser(db_path, driver_spec, output=output) as (shell, core):
            assert shell.run_commands(
                [
                    "sync store {} to-db --max-http-requests-per-hour 10 "
                    "--no-refresh".format(store_id),
                ]
            ) == 0

            file_rows = db.search("files", "file_store_id", store_id)
            assert len(file_rows) == 1
            assert str(file_rows[0]["file_storage_key"]) == "books/one.epub"
            store_row = db.get_row_from_id("stores", store_id)
            assert store_row is not None
            assert int(store_row["store_supports_checksums"]) == 1

    assert captured_extra_args
    tps_args = [arg for arg in captured_extra_args[0] if arg.startswith("--tpslimit=")]
    assert tps_args
    assert "0.00277778" in tps_args[0]


def test_text_browser_sync_store_rclone_listing_flags_are_forwarded(driver_spec, tmp_path: Path, monkeypatch) -> None:
    """
    Perform the test text browser sync store rclone listing flags are forwarded operation under explicit file-format and conversion rules.

    Example:
        Exercise test text browser sync store rclone listing flags are forwarded through a consuming regression::

            python -m pytest -q tests/surfaces/test_text_browser.py


    :param driver_spec: Value supplied for driver spec under the utility contract.
    :param tmp_path: Value supplied for tmp path under the utility contract.
    :param monkeypatch: Value supplied for monkeypatch under the utility contract.
    :return: The normalized value, metadata record, path, stream result or collection
        described above.
    """
    db_path = tmp_path / "browser_sync_store_rclone_listing_flags.sqlite"
    output = io.StringIO()
    captured_extra_args: list[tuple[str, ...]] = []

    def _fake_run_rclone_json(args, **kwargs):
        """
        Perform the fake run rclone json operation under explicit file-format and conversion rules.

        Example:
            Exercise test text browser sync store rclone listing flags are forwarded. fake run rclone json through a consuming regression::

                python -m pytest -q tests/surfaces/test_text_browser.py


        :param args: Positional values forwarded to the compatibility implementation.
        :param kwargs: Keyword values forwarded to the compatibility implementation.
        :return: The normalized value, metadata record, path, stream result or collection
            described above.
        """
        captured_extra_args.append(tuple(kwargs.get("extra_args", ())))
        if list(args[:3]) == ["lsjson", "-R", "--files-only"]:
            return [{"Path": "books/two.epub", "Name": "two.epub", "Size": 12, "ModTime": "2025-01-02T03:04:05Z"}]
        return []

    monkeypatch.setattr(rclone_backend_module, "run_rclone_json", _fake_run_rclone_json)
    monkeypatch.setattr(
        rclone_backend_module.RcloneHttpReadOnlyStorageBackend,
        "spawn_rclone_process",
        _disable_rclone_streaming,
    )

    with Database(
        metadata={"database_path": str(db_path)},
        db_type=driver_spec.db_type,
        create=True,
        backup=False,
        storage_startup_on_add=False,
    ) as db:
        store_id = _insert_store_row(
            db,
            name="sync-rclone-flags-store",
            kind="rclone_http_readonly",
            root_uri="remote:",
            access_protocol="rclone",
            is_read_only=1,
        )

        with _durable_browser(db_path, driver_spec, output=output) as (shell, core):
            assert shell.run_commands(
                [
                    "sync store {} --rclone-http-no-slash --rclone-http-no-head "
                    "--no-refresh".format(store_id),
                ]
            ) == 0

    assert captured_extra_args
    extra_args = captured_extra_args[0]
    assert "--http-no-slash" in extra_args
    assert "--http-no-head" in extra_args


def test_text_browser_sync_store_rclone_plain_https_root_is_supported(driver_spec, tmp_path: Path, monkeypatch) -> None:
    """
    Perform the test text browser sync store rclone plain https root is supported operation under explicit file-format and conversion rules.

    Example:
        Exercise test text browser sync store rclone plain https root is supported through a consuming regression::

            python -m pytest -q tests/surfaces/test_text_browser.py


    :param driver_spec: Value supplied for driver spec under the utility contract.
    :param tmp_path: Value supplied for tmp path under the utility contract.
    :param monkeypatch: Value supplied for monkeypatch under the utility contract.
    :return: The normalized value, metadata record, path, stream result or collection
        described above.
    """
    db_path = tmp_path / "browser_sync_store_rclone_https.sqlite"
    output = io.StringIO()
    captured_roots: list[str] = []

    def _fake_run_rclone_json(args, **kwargs):
        """
        Perform the fake run rclone json operation under explicit file-format and conversion rules.

        Example:
            Exercise test text browser sync store rclone plain https root is supported. fake run rclone json through a consuming regression::

                python -m pytest -q tests/surfaces/test_text_browser.py


        :param args: Positional values forwarded to the compatibility implementation.
        :param kwargs: Keyword values forwarded to the compatibility implementation.
        :return: The normalized value, metadata record, path, stream result or collection
            described above.
        """
        if len(args) >= 4 and list(args[:3]) == ["lsjson", "-R", "--files-only"]:
            captured_roots.append(str(args[-1]))
            return [{"Path": "books/plain.epub", "Name": "plain.epub", "Size": 7, "ModTime": "2025-01-02T03:04:05Z"}]
        return []

    monkeypatch.setattr(rclone_backend_module, "run_rclone_json", _fake_run_rclone_json)
    monkeypatch.setattr(
        rclone_backend_module.RcloneHttpReadOnlyStorageBackend,
        "spawn_rclone_process",
        _disable_rclone_streaming,
    )

    with Database(
        metadata={"database_path": str(db_path)},
        db_type=driver_spec.db_type,
        create=True,
        backup=False,
        storage_startup_on_add=False,
    ) as db:
        store_id = _insert_store_row(
            db,
            name="sync-rclone-https-store",
            kind="rclone_http_readonly",
            root_uri="https://www.fadedpage.com/",
            access_protocol="https",
            is_read_only=1,
        )

        with _durable_browser(db_path, driver_spec, output=output) as (shell, core):
            assert shell.run_commands(
                [
                    "sync store:{} --no-refresh".format(store_id),
                ]
            ) == 0

            file_rows = db.search("files", "file_store_id", store_id)
            assert len(file_rows) == 1
            assert str(file_rows[0]["file_storage_key"]) == "books/plain.epub"

    assert captured_roots
    assert captured_roots[0] == ':http,url="https://www.fadedpage.com":'


def test_text_browser_sync_store_wget_uses_rate_limit_option(driver_spec, tmp_path: Path, monkeypatch) -> None:
    """
    Perform the test text browser sync store wget uses rate limit option operation under explicit file-format and conversion rules.

    Example:
        Exercise test text browser sync store wget uses rate limit option through a consuming regression::

            python -m pytest -q tests/surfaces/test_text_browser.py


    :param driver_spec: Value supplied for driver spec under the utility contract.
    :param tmp_path: Value supplied for tmp path under the utility contract.
    :param monkeypatch: Value supplied for monkeypatch under the utility contract.
    :return: The normalized value, metadata record, path, stream result or collection
        described above.
    """
    db_path = tmp_path / "browser_sync_store_wget.sqlite"
    output = io.StringIO()
    captured_wget_args: list[list[str]] = []
    captured_timeout_s: list[object] = []

    def _fake_run_wget(args, **kwargs):
        """
        Perform the fake run wget operation under explicit file-format and conversion rules.

        Example:
            Exercise test text browser sync store wget uses rate limit option. fake run wget through a consuming regression::

                python -m pytest -q tests/surfaces/test_text_browser.py


        :param args: Positional values forwarded to the compatibility implementation.
        :param kwargs: Keyword values forwarded to the compatibility implementation.
        :return: The normalized value, metadata record, path, stream result or collection
            described above.
        """
        captured_wget_args.append(list(args))
        captured_timeout_s.append(kwargs.get("timeout_s"))
        callback = kwargs.get("line_callback")
        if callable(callback):
            callback("Spider mode enabled")
        listing = "https://www.fadedpage.com/books/one.epub\n"
        return WgetResult(args=list(args), returncode=0, stdout=listing, stderr="")

    monkeypatch.setattr(wget_backend_module, "run_wget", _fake_run_wget)

    with Database(
        metadata={"database_path": str(db_path)},
        db_type=driver_spec.db_type,
        create=True,
        backup=False,
        storage_startup_on_add=False,
    ) as db:
        store_id = _insert_store_row(
            db,
            name="sync-wget-store",
            kind="wget_html_readonly",
            root_uri="https://www.fadedpage.com/",
            access_protocol="wget",
            is_read_only=1,
        )

        with _durable_browser(db_path, driver_spec, output=output) as (shell, core):
            assert shell.run_commands(
                [
                    "sync store {} to-db --max-http-requests-per-hour 30 "
                    "--no-refresh".format(store_id),
                ]
            ) == 0

            file_rows = db.search("files", "file_store_id", store_id)
            assert len(file_rows) == 1
            assert str(file_rows[0]["file_storage_key"]) == "books/one.epub"

    assert captured_wget_args
    assert "--wait=120.000" in captured_wget_args[0]
    assert "--no-verbose" not in captured_wget_args[0]
    assert captured_timeout_s and captured_timeout_s[0] is None
    # Durable workflows keep no job log, so crawler progress lines are not
    # replayed into the terminal after the job.
    rendered = output.getvalue()
    assert "Sync completed:" in rendered


def test_text_browser_sync_store_wget_kind_takes_precedence_over_https_protocol(
    driver_spec, tmp_path: Path, monkeypatch
) -> None:
    """
    Perform the test text browser sync store wget kind takes precedence over https protocol operation under explicit file-format and conversion rules.

    Example:
        Exercise test text browser sync store wget kind takes precedence over https protocol through a consuming regression::

            python -m pytest -q tests/surfaces/test_text_browser.py


    :param driver_spec: Value supplied for driver spec under the utility contract.
    :param tmp_path: Value supplied for tmp path under the utility contract.
    :param monkeypatch: Value supplied for monkeypatch under the utility contract.
    :return: The normalized value, metadata record, path, stream result or collection
        described above.
    """
    db_path = tmp_path / "browser_sync_store_wget_kind_precedence.sqlite"
    output = io.StringIO()
    captured_wget_calls = {"count": 0}

    def _fake_run_wget(args, **kwargs):
        """
        Perform the fake run wget operation under explicit file-format and conversion rules.

        Example:
            Exercise test text browser sync store wget kind takes precedence over https protocol. fake run wget through a consuming regression::

                python -m pytest -q tests/surfaces/test_text_browser.py


        :param args: Positional values forwarded to the compatibility implementation.
        :param kwargs: Keyword values forwarded to the compatibility implementation.
        :return: The normalized value, metadata record, path, stream result or collection
            described above.
        """
        captured_wget_calls["count"] += 1
        listing = "https://example.com/books/one.epub\n"
        return WgetResult(args=list(args), returncode=0, stdout=listing, stderr="")

    def _fail_run_rclone_json(args, **kwargs):
        """
        Perform the fail run rclone json operation under explicit file-format and conversion rules.

        Example:
            Exercise test text browser sync store wget kind takes precedence over https protocol. fail run rclone json through a consuming regression::

                python -m pytest -q tests/surfaces/test_text_browser.py


        :param args: Positional values forwarded to the compatibility implementation.
        :param kwargs: Keyword values forwarded to the compatibility implementation.
        :return: None; the operation mutates state, writes output or performs cleanup in
            place.
        """
        raise AssertionError("rclone should not be used for wget_html_readonly store kind")

    monkeypatch.setattr(wget_backend_module, "run_wget", _fake_run_wget)
    monkeypatch.setattr(rclone_backend_module, "run_rclone_json", _fail_run_rclone_json)

    with Database(
        metadata={"database_path": str(db_path)},
        db_type=driver_spec.db_type,
        create=True,
        backup=False,
        storage_startup_on_add=False,
    ) as db:
        store_id = _insert_store_row(
            db,
            name="sync-wget-kind-wins",
            kind="wget_html_readonly",
            root_uri="https://example.com/",
            access_protocol="https",
            is_read_only=1,
        )

        with _durable_browser(db_path, driver_spec, output=output) as (shell, core):
            assert shell.run_commands(
                ["sync store:{} --no-refresh".format(store_id)]
            ) == 0

    assert captured_wget_calls["count"] >= 1


def test_text_browser_sync_store_wget_listing_flags_are_forwarded(driver_spec, tmp_path: Path, monkeypatch) -> None:
    """
    Perform the test text browser sync store wget listing flags are forwarded operation under explicit file-format and conversion rules.

    Example:
        Exercise test text browser sync store wget listing flags are forwarded through a consuming regression::

            python -m pytest -q tests/surfaces/test_text_browser.py


    :param driver_spec: Value supplied for driver spec under the utility contract.
    :param tmp_path: Value supplied for tmp path under the utility contract.
    :param monkeypatch: Value supplied for monkeypatch under the utility contract.
    :return: The normalized value, metadata record, path, stream result or collection
        described above.
    """
    db_path = tmp_path / "browser_sync_store_wget_listing_flags.sqlite"
    output = io.StringIO()
    captured_args: list[list[str]] = []
    captured_extra_args: list[tuple[str, ...]] = []

    def _fake_run_wget(args, **kwargs):
        """
        Perform the fake run wget operation under explicit file-format and conversion rules.

        Example:
            Exercise test text browser sync store wget listing flags are forwarded. fake run wget through a consuming regression::

                python -m pytest -q tests/surfaces/test_text_browser.py


        :param args: Positional values forwarded to the compatibility implementation.
        :param kwargs: Keyword values forwarded to the compatibility implementation.
        :return: The normalized value, metadata record, path, stream result or collection
            described above.
        """
        captured_args.append(list(args))
        captured_extra_args.append(tuple(kwargs.get("extra_args", ())))
        listing = "https://example.com/books/two.epub\n"
        return WgetResult(args=list(args), returncode=0, stdout=listing, stderr="")

    monkeypatch.setattr(wget_backend_module, "run_wget", _fake_run_wget)

    with Database(
        metadata={"database_path": str(db_path)},
        db_type=driver_spec.db_type,
        create=True,
        backup=False,
        storage_startup_on_add=False,
    ) as db:
        store_id = _insert_store_row(
            db,
            name="sync-wget-flags-store",
            kind="wget_html_readonly",
            root_uri="https://example.com/base/",
            access_protocol="wget",
            is_read_only=1,
        )

        with _durable_browser(db_path, driver_spec, output=output) as (shell, core):
            assert shell.run_commands(
                [
                    "sync store {} --crawler-max-depth 2 --crawler-parent --crawler-span-hosts "
                    "--crawler-ignore-robots --crawler-user-agent 'LiuXinTest/1.0' --wget-verbose "
                    "--wget-arg=--timeout=5 --no-refresh".format(
                        store_id
                    ),
                ]
            ) == 0

    assert captured_args
    sync_call = captured_args[0]
    assert "--recursive" in sync_call
    assert "--level=2" in sync_call
    assert "--span-hosts" in sync_call
    assert "--execute=robots=off" in sync_call
    assert "--user-agent=LiuXinTest/1.0" in sync_call
    assert "--no-parent" not in sync_call
    assert "--no-verbose" not in sync_call

    assert captured_extra_args
    assert "--timeout=5" in captured_extra_args[0]


def test_text_browser_sync_store_wget_no_verbose_flag_is_forwarded(driver_spec, tmp_path: Path, monkeypatch) -> None:
    """
    Perform the test text browser sync store wget no verbose flag is forwarded operation under explicit file-format and conversion rules.

    Example:
        Exercise test text browser sync store wget no verbose flag is forwarded through a consuming regression::

            python -m pytest -q tests/surfaces/test_text_browser.py


    :param driver_spec: Value supplied for driver spec under the utility contract.
    :param tmp_path: Value supplied for tmp path under the utility contract.
    :param monkeypatch: Value supplied for monkeypatch under the utility contract.
    :return: The normalized value, metadata record, path, stream result or collection
        described above.
    """
    db_path = tmp_path / "browser_sync_store_wget_no_verbose.sqlite"
    output = io.StringIO()
    captured_args: list[list[str]] = []

    def _fake_run_wget(args, **kwargs):
        """
        Perform the fake run wget operation under explicit file-format and conversion rules.

        Example:
            Exercise test text browser sync store wget no verbose flag is forwarded. fake run wget through a consuming regression::

                python -m pytest -q tests/surfaces/test_text_browser.py


        :param args: Positional values forwarded to the compatibility implementation.
        :param kwargs: Keyword values forwarded to the compatibility implementation.
        :return: The normalized value, metadata record, path, stream result or collection
            described above.
        """
        captured_args.append(list(args))
        listing = "https://example.com/books/noisy.epub\n"
        return WgetResult(args=list(args), returncode=0, stdout=listing, stderr="")

    monkeypatch.setattr(wget_backend_module, "run_wget", _fake_run_wget)

    with Database(
        metadata={"database_path": str(db_path)},
        db_type=driver_spec.db_type,
        create=True,
        backup=False,
        storage_startup_on_add=False,
    ) as db:
        store_id = _insert_store_row(
            db,
            name="sync-wget-no-verbose-store",
            kind="wget_html_readonly",
            root_uri="https://example.com/",
            access_protocol="wget",
            is_read_only=1,
        )

        with _durable_browser(db_path, driver_spec, output=output) as (shell, core):
            assert shell.run_commands(
                [
                    "sync store {} --wget-no-verbose "
                    "--no-refresh".format(store_id)
                ]
            ) == 0

    assert captured_args
    assert "--no-verbose" in captured_args[0]


def test_text_browser_sync_store_wget_timeout_option_is_forwarded(driver_spec, tmp_path: Path, monkeypatch) -> None:
    """
    Perform the test text browser sync store wget timeout option is forwarded operation under explicit file-format and conversion rules.

    Example:
        Exercise test text browser sync store wget timeout option is forwarded through a consuming regression::

            python -m pytest -q tests/surfaces/test_text_browser.py


    :param driver_spec: Value supplied for driver spec under the utility contract.
    :param tmp_path: Value supplied for tmp path under the utility contract.
    :param monkeypatch: Value supplied for monkeypatch under the utility contract.
    :return: The normalized value, metadata record, path, stream result or collection
        described above.
    """
    db_path = tmp_path / "browser_sync_store_wget_timeout.sqlite"
    output = io.StringIO()
    captured_timeout_s: list[object] = []

    def _fake_run_wget(args, **kwargs):
        """
        Perform the fake run wget operation under explicit file-format and conversion rules.

        Example:
            Exercise test text browser sync store wget timeout option is forwarded. fake run wget through a consuming regression::

                python -m pytest -q tests/surfaces/test_text_browser.py


        :param args: Positional values forwarded to the compatibility implementation.
        :param kwargs: Keyword values forwarded to the compatibility implementation.
        :return: The normalized value, metadata record, path, stream result or collection
            described above.
        """
        captured_timeout_s.append(kwargs.get("timeout_s"))
        listing = "https://example.com/books/slow.epub\n"
        return WgetResult(args=list(args), returncode=0, stdout=listing, stderr="")

    monkeypatch.setattr(wget_backend_module, "run_wget", _fake_run_wget)

    with Database(
        metadata={"database_path": str(db_path)},
        db_type=driver_spec.db_type,
        create=True,
        backup=False,
        storage_startup_on_add=False,
    ) as db:
        store_id = _insert_store_row(
            db,
            name="sync-wget-timeout-store",
            kind="wget_html_readonly",
            root_uri="https://example.com/",
            access_protocol="wget",
            is_read_only=1,
        )

        with _durable_browser(db_path, driver_spec, output=output) as (shell, core):
            assert shell.run_commands(
                [
                    "sync store {} --crawler-timeout-s 1200 "
                    "--no-refresh".format(store_id)
                ]
            ) == 0

    assert captured_timeout_s
    assert captured_timeout_s[0] == 1200.0


def test_text_browser_sync_store_native_html_routes_via_native_backend(driver_spec, tmp_path: Path, monkeypatch) -> None:
    """
    Perform the test text browser sync store native html routes via native backend operation under explicit file-format and conversion rules.

    Example:
        Exercise test text browser sync store native html routes via native backend through a consuming regression::

            python -m pytest -q tests/surfaces/test_text_browser.py


    :param driver_spec: Value supplied for driver spec under the utility contract.
    :param tmp_path: Value supplied for tmp path under the utility contract.
    :param monkeypatch: Value supplied for monkeypatch under the utility contract.
    :return: The normalized value, metadata record, path, stream result or collection
        described above.
    """
    db_path = tmp_path / "browser_sync_store_native_html.sqlite"
    output = io.StringIO()

    def _html_result(url: str, body: str) -> object:
        """
        Perform the html result operation under explicit file-format and conversion rules.

        Example:
            Exercise test text browser sync store native html routes via native backend. html result through a consuming regression::

                python -m pytest -q tests/surfaces/test_text_browser.py


        :param url: Value supplied for url under the utility contract.
        :param body: Value supplied for body under the utility contract.
        :return: The normalized value, metadata record, path, stream result or collection
            described above.
        """
        return native_html_backend_module._FetchResult(
            requested_url=url,
            final_url=url,
            status=200,
            content_type="text/html; charset=utf-8",
            body=body.encode("utf-8"),
            charset="utf-8",
        )

    responses = {
        "https://example.com/library/": _html_result(
            "https://example.com/library/",
            "<html><body><a href=\"files/one.epub\">One</a><a href=\"catalog/next\">Next</a></body></html>",
        ),
        "https://example.com/library/catalog/next": _html_result(
            "https://example.com/library/catalog/next",
            "<html><body><a href=\"../files/two.mobi\">Two</a></body></html>",
        ),
    }

    def _fake_fetch(self, url: str):
        """
        Perform the fake fetch operation under explicit file-format and conversion rules.

        Example:
            Exercise test text browser sync store native html routes via native backend. fake fetch through a consuming regression::

                python -m pytest -q tests/surfaces/test_text_browser.py


        :param self: Value supplied for self under the utility contract.
        :param url: Value supplied for url under the utility contract.
        :return: The normalized value, metadata record, path, stream result or collection
            described above.
        """
        return responses[url]

    monkeypatch.setattr(native_html_backend_module.NativeHtmlReadOnlyStorageBackend, "_fetch_url", _fake_fetch)

    with Database(
        metadata={"database_path": str(db_path)},
        db_type=driver_spec.db_type,
        create=True,
        backup=False,
        storage_startup_on_add=False,
    ) as db:
        store_id = _insert_store_row(
            db,
            name="sync-native-store",
            kind="native_html_readonly",
            root_uri="https://example.com/library/",
            access_protocol="native_html",
            is_read_only=1,
        )

        with _durable_browser(db_path, driver_spec, output=output) as (shell, core):
            assert shell.run_commands(
                ["sync store {} --no-refresh".format(store_id)]
            ) == 0

            file_rows = db.search("files", "file_store_id", store_id)
            assert len(file_rows) == 2
            keys = {str(row["file_storage_key"]) for row in file_rows}
            assert "files/one.epub" in keys
            assert "files/two.mobi" in keys

    # Durable workflows keep no job log, so crawler progress lines are not
    # replayed into the terminal after the job.
    rendered = output.getvalue()
    assert "crawler_urls_observed" in rendered


def test_text_browser_sync_store_background_native_submits_job(driver_spec, tmp_path: Path, monkeypatch) -> None:
    """
    Perform the test text browser sync store background native submits job operation under explicit file-format and conversion rules.

    Example:
        Exercise test text browser sync store background native submits job through a consuming regression::

            python -m pytest -q tests/surfaces/test_text_browser.py


    :param driver_spec: Value supplied for driver spec under the utility contract.
    :param tmp_path: Value supplied for tmp path under the utility contract.
    :param monkeypatch: Value supplied for monkeypatch under the utility contract.
    :return: The normalized value, metadata record, path, stream result or collection
        described above.
    """
    db_path = tmp_path / "browser_sync_store_background_native.sqlite"
    output = io.StringIO()

    captured_kwargs: dict[str, object] = {}

    def _fake_run_sync_store_job(**kwargs):
        """
        Perform the fake run sync store job operation under explicit file-format and conversion rules.

        Example:
            Exercise test text browser sync store background native submits job. fake run sync store job through a consuming regression::

                python -m pytest -q tests/surfaces/test_text_browser.py


        :param kwargs: Keyword values forwarded to the compatibility implementation.
        :return: The normalized value, metadata record, path, stream result or collection
            described above.
        """
        captured_kwargs.update(kwargs)
        return {"store_row_id": 1, "inserted_files": 1, "errors": []}

    monkeypatch.setattr(core_workflow_jobs, "run_sync_store_job", _fake_run_sync_store_job)

    with Database(
        metadata={"database_path": str(db_path)},
        db_type=driver_spec.db_type,
        create=True,
        backup=False,
        storage_startup_on_add=False,
    ) as db:
        store_id = _insert_store_row(
            db,
            name="sync-background-native-store",
            kind="native_html_readonly",
            root_uri="https://example.com/library/",
            access_protocol="native_html",
            is_read_only=1,
        )

        with _durable_browser(db_path, driver_spec, output=output) as (shell, core):
            assert shell.execute_line(
                "sync store {} --background --job-timeout-s 5 --job-no-output".format(store_id)
            )

            jobs = core.durable_jobs.list()
            assert len(jobs) == 1
            info = core.durable_jobs.wait(jobs[0].job_id, timeout=10.0)
            assert info.state == "succeeded"

    assert captured_kwargs.get("mode") == "native"


def test_text_browser_sync_store_wget_surfaces_crawler_observation_summary(
    driver_spec, tmp_path: Path, monkeypatch
) -> None:
    """
    Perform the test text browser sync store wget surfaces crawler observation summary operation under explicit file-format and conversion rules.

    Example:
        Exercise test text browser sync store wget surfaces crawler observation summary through a consuming regression::

            python -m pytest -q tests/surfaces/test_text_browser.py


    :param driver_spec: Value supplied for driver spec under the utility contract.
    :param tmp_path: Value supplied for tmp path under the utility contract.
    :param monkeypatch: Value supplied for monkeypatch under the utility contract.
    :return: The normalized value, metadata record, path, stream result or collection
        described above.
    """
    db_path = tmp_path / "browser_sync_store_wget_crawler_summary.sqlite"
    output = io.StringIO()

    def _fake_run_wget(args, **kwargs):
        """
        Perform the fake run wget operation under explicit file-format and conversion rules.

        Example:
            Exercise test text browser sync store wget surfaces crawler observation summary. fake run wget through a consuming regression::

                python -m pytest -q tests/surfaces/test_text_browser.py


        :param args: Positional values forwarded to the compatibility implementation.
        :param kwargs: Keyword values forwarded to the compatibility implementation.
        :return: The normalized value, metadata record, path, stream result or collection
            described above.
        """
        callback = kwargs.get("line_callback")
        if callable(callback):
            callback("https://example.com/books/index")
            callback("https://example.com/books/one.epub")
            callback("https://example.com/books/guide.html")
            callback("https://other.example.com/books/author.html")
        return WgetResult(args=list(args), returncode=0, stdout="", stderr="")

    monkeypatch.setattr(wget_backend_module, "run_wget", _fake_run_wget)

    with Database(
        metadata={"database_path": str(db_path)},
        db_type=driver_spec.db_type,
        create=True,
        backup=False,
        storage_startup_on_add=False,
    ) as db:
        store_id = _insert_store_row(
            db,
            name="sync-wget-crawler-summary-store",
            kind="wget_html_readonly",
            root_uri="https://example.com/books/",
            access_protocol="wget",
            is_read_only=1,
        )

        with _durable_browser(db_path, driver_spec, output=output) as (shell, core):
            assert shell.run_commands(
                ["sync store {} --no-refresh".format(store_id)]
            ) == 0

    rendered = output.getvalue()
    assert "Crawler" in rendered
    assert "crawler_urls_observed" in rendered
    assert "crawler_html_seen" in rendered
    assert "crawler_book_like_found" in rendered
    assert "crawler_html_rejected" in rendered
    assert "crawler_rejections" in rendered


def test_text_browser_store_group_lists_subcommands(driver_spec, tmp_path: Path) -> None:
    """
    Perform the test text browser store group lists subcommands operation under explicit file-format and conversion rules.

    Example:
        Exercise test text browser store group lists subcommands through a consuming regression::

            python -m pytest -q tests/surfaces/test_text_browser.py


    :param driver_spec: Value supplied for driver spec under the utility contract.
    :param tmp_path: Value supplied for tmp path under the utility contract.
    :return: None; the operation mutates state, writes output or performs cleanup in
        place.
    """
    db_path = tmp_path / "browser_store_group.sqlite"
    output = io.StringIO()
    with Database(
        metadata={"database_path": str(db_path)},
        db_type=driver_spec.db_type,
        create=True,
        backup=False,
        storage_startup_on_add=False,
    ) as db:
        shell = TextDatabaseBrowser(db, output=output)
        assert shell.execute_line("store")
    rendered = output.getvalue()
    assert "Available `store` subcommands:" in rendered
    assert "store list" in rendered
    assert "store show" in rendered
    assert "store files" in rendered


def test_text_browser_store_view_commands(driver_spec, tmp_path: Path) -> None:
    """
    Perform the test text browser store view commands operation under explicit file-format and conversion rules.

    Example:
        Exercise test text browser store view commands through a consuming regression::

            python -m pytest -q tests/surfaces/test_text_browser.py


    :param driver_spec: Value supplied for driver spec under the utility contract.
    :param tmp_path: Value supplied for tmp path under the utility contract.
    :return: None; the operation mutates state, writes output or performs cleanup in
        place.
    """
    db_path = tmp_path / "browser_store_view.sqlite"
    output = io.StringIO()
    store_root = tmp_path / "store_view_root"
    (store_root / "nested").mkdir(parents=True, exist_ok=True)
    (store_root / "alpha.epub").write_bytes(b"alpha")
    (store_root / "nested" / "beta.mobi").write_bytes(b"beta")

    with Database(
        metadata={"database_path": str(db_path)},
        db_type=driver_spec.db_type,
        create=True,
        backup=False,
        storage_startup_on_add=False,
    ) as db:
        store_id = _insert_store_row(
            db,
            name="store-view",
            kind="on_disk_existing_unmanaged_drive",
            root_uri=str(store_root.resolve()),
            is_read_only=1,
        )

        # Store commands read legacy files rows, which native scans no longer
        # write, so record them directly instead of syncing.
        _insert_file_rows(db, store_id, ["alpha.epub", "nested/beta.mobi"])
        shell = TextDatabaseBrowser(db, output=output)
        assert shell.run_commands(
            [
                "store list",
                'store show "store-view"',
                "store files {} 20 0".format(store_id),
            ]
        ) == 0

    rendered = output.getvalue()
    assert "Stores rows" in rendered
    assert "store-view" in rendered
    assert "Store details" in rendered
    assert "Inventory" in rendered
    assert "files_total" in rendered
    assert "Store {} files rows".format(store_id) in rendered
    assert "alpha.epub" in rendered
    assert "nested/beta.mobi" in rendered


def test_text_browser_store_list_filters_and_sort(driver_spec, tmp_path: Path) -> None:
    """
    Perform the test text browser store list filters and sort operation under explicit file-format and conversion rules.

    Example:
        Exercise test text browser store list filters and sort through a consuming regression::

            python -m pytest -q tests/surfaces/test_text_browser.py


    :param driver_spec: Value supplied for driver spec under the utility contract.
    :param tmp_path: Value supplied for tmp path under the utility contract.
    :return: None; the operation mutates state, writes output or performs cleanup in
        place.
    """
    db_path = tmp_path / "browser_store_list_filters.sqlite"
    output = io.StringIO()

    managed_root = tmp_path / "managed_root"
    unmanaged_root = tmp_path / "unmanaged_root"
    offline_root = tmp_path / "offline_root"
    managed_root.mkdir(parents=True, exist_ok=True)
    unmanaged_root.mkdir(parents=True, exist_ok=True)
    offline_root.mkdir(parents=True, exist_ok=True)

    (managed_root / "a.epub").write_bytes(b"a")
    (managed_root / "b.mobi").write_bytes(b"b")
    (unmanaged_root / "c.epub").write_bytes(b"c")

    with Database(
        metadata={"database_path": str(db_path)},
        db_type=driver_spec.db_type,
        create=True,
        backup=False,
        storage_startup_on_add=False,
    ) as db:
        managed_id = _insert_store_row(
            db,
            name="managed-two",
            kind="on_disk_existing_managed_drive",
            root_uri=str(managed_root.resolve()),
            is_read_only=0,
            online_status="online",
        )
        unmanaged_id = _insert_store_row(
            db,
            name="unmanaged-one",
            kind="on_disk_existing_unmanaged_drive",
            root_uri=str(unmanaged_root.resolve()),
            is_read_only=1,
            online_status="online",
        )
        _insert_store_row(
            db,
            name="offline-empty",
            kind="on_disk_existing_unmanaged_drive",
            root_uri=str(offline_root.resolve()),
            is_read_only=1,
            online_status="offline",
        )

        # Store commands read legacy files rows, which native scans no longer
        # write, so record them directly instead of syncing.
        _insert_file_rows(db, managed_id, ["a.epub", "b.mobi"])
        _insert_file_rows(db, unmanaged_id, ["c.epub"])
        shell = TextDatabaseBrowser(db, output=output)
        shell.get_terminal_width = lambda: 240  # type: ignore[method-assign]
        assert shell.run_commands(
            [
                "store list --status online --sort files --desc",
                "store list --kind on_disk_existing_unmanaged_drive --read-only --min-files 1",
            ]
        ) == 0

    rendered = output.getvalue()
    sections = rendered.split("Stores rows ")
    assert len(sections) >= 3
    first_list_section = "Stores rows " + sections[1]
    second_list_section = "Stores rows " + sections[2]

    managed_first = first_list_section.find("managed-two")
    unmanaged_first = first_list_section.find("unmanaged-one")
    assert managed_first != -1 and unmanaged_first != -1 and managed_first < unmanaged_first
    assert "offline-empty" not in first_list_section
    assert "filtered from" in first_list_section

    assert "managed-two" not in second_list_section
    assert "unmanaged-one" in second_list_section
    assert "offline-empty" not in second_list_section
    assert "filtered from" in second_list_section


def test_text_browser_new_store_legacy_alias_still_works(driver_spec, tmp_path: Path) -> None:
    """
    Perform the test text browser new store legacy alias still works operation under explicit file-format and conversion rules.

    Example:
        Exercise test text browser new store legacy alias still works through a consuming regression::

            python -m pytest -q tests/surfaces/test_text_browser.py


    :param driver_spec: Value supplied for driver spec under the utility contract.
    :param tmp_path: Value supplied for tmp path under the utility contract.
    :return: None; the operation mutates state, writes output or performs cleanup in
        place.
    """
    db_path = tmp_path / "browser_new_store_legacy.sqlite"
    output = io.StringIO()
    store_dir = tmp_path / "legacy_store"
    input_stream = io.StringIO(
        "\n".join(
            [
                "",
                str(store_dir),
                "y",
                "",
                "",
                "",
                "n",
            ]
        )
        + "\n"
    )

    with Database(
        metadata={"database_path": str(db_path)},
        db_type=driver_spec.db_type,
        create=True,
        backup=False,
        storage_startup_on_add=False,
    ) as db:
        shell = TextDatabaseBrowser(db, input=input_stream, output=output)
        assert shell.run_commands(["new-store"]) == 0
        rows = db.search("stores", "store_root_uri", str(store_dir.resolve()))
        assert len(rows) == 1


def test_text_browser_top_command_shows_rows(driver_spec, tmp_path: Path) -> None:
    """
    Perform the test text browser top command shows rows operation under explicit file-format and conversion rules.

    Example:
        Exercise test text browser top command shows rows through a consuming regression::

            python -m pytest -q tests/surfaces/test_text_browser.py


    :param driver_spec: Value supplied for driver spec under the utility contract.
    :param tmp_path: Value supplied for tmp path under the utility contract.
    :return: None; the operation mutates state, writes output or performs cleanup in
        place.
    """
    db_path = tmp_path / "browser_top.sqlite"
    output = io.StringIO()
    with Database(
        metadata={"database_path": str(db_path)},
        db_type=driver_spec.db_type,
        create=True,
        backup=False,
        storage_startup_on_add=False,
    ) as db:
        _insert_store_row(
            db,
            name="top-store",
            kind="on_disk_existing_managed_drive",
            root_uri=str(tmp_path / "store_root"),
        )
        shell = TextDatabaseBrowser(db, output=output)
        assert shell.execute_line("top stores 1")

    rendered = output.getvalue()
    assert "Top stores rows" in rendered
    assert "| name " in rendered
    assert "+-" in rendered
    assert "top-store" in rendered


def test_text_browser_list_alias_shows_rows(driver_spec, tmp_path: Path) -> None:
    """
    Perform the test text browser list alias shows rows operation under explicit file-format and conversion rules.

    Example:
        Exercise test text browser list alias shows rows through a consuming regression::

            python -m pytest -q tests/surfaces/test_text_browser.py


    :param driver_spec: Value supplied for driver spec under the utility contract.
    :param tmp_path: Value supplied for tmp path under the utility contract.
    :return: None; the operation mutates state, writes output or performs cleanup in
        place.
    """
    db_path = tmp_path / "browser_list_alias.sqlite"
    output = io.StringIO()
    with Database(
        metadata={"database_path": str(db_path)},
        db_type=driver_spec.db_type,
        create=True,
        backup=False,
        storage_startup_on_add=False,
    ) as db:
        _insert_store_row(
            db,
            name="list-store",
            kind="on_disk_existing_managed_drive",
            root_uri=str(tmp_path / "store_root"),
        )
        shell = TextDatabaseBrowser(db, output=output)
        assert shell.execute_line("list stores 1")

    rendered = output.getvalue()
    assert "List stores: rows 1..1 of 1" in rendered
    assert "list-store" in rendered


def test_text_browser_top_command_respects_terminal_width(driver_spec, tmp_path: Path) -> None:
    """
    Perform the test text browser top command respects terminal width operation under explicit file-format and conversion rules.

    Example:
        Exercise test text browser top command respects terminal width through a consuming regression::

            python -m pytest -q tests/surfaces/test_text_browser.py


    :param driver_spec: Value supplied for driver spec under the utility contract.
    :param tmp_path: Value supplied for tmp path under the utility contract.
    :return: None; the operation mutates state, writes output or performs cleanup in
        place.
    """
    db_path = tmp_path / "browser_top_width.sqlite"
    output = io.StringIO()
    with Database(
        metadata={"database_path": str(db_path)},
        db_type=driver_spec.db_type,
        create=True,
        backup=False,
        storage_startup_on_add=False,
    ) as db:
        _insert_store_row(
            db,
            name="width-store",
            kind="on_disk_existing_managed_drive",
            root_uri=str(tmp_path / "store_root"),
        )
        shell = TextDatabaseBrowser(db, output=output)
        # Force a narrow terminal width to exercise width-aware truncation and column pruning.
        shell.get_terminal_width = lambda: 72  # type: ignore[method-assign]
        assert shell.execute_line("top stores 1")

    rendered = output.getvalue()
    lines = [line for line in rendered.splitlines() if line.strip()]
    assert lines
    assert max(len(line) for line in lines) <= 72


def test_text_browser_top_command_invalid_args(driver_spec, tmp_path: Path) -> None:
    """
    Perform the test text browser top command invalid args operation under explicit file-format and conversion rules.

    Example:
        Exercise test text browser top command invalid args through a consuming regression::

            python -m pytest -q tests/surfaces/test_text_browser.py


    :param driver_spec: Value supplied for driver spec under the utility contract.
    :param tmp_path: Value supplied for tmp path under the utility contract.
    :return: None; the operation mutates state, writes output or performs cleanup in
        place.
    """
    db_path = tmp_path / "browser_top_invalid.sqlite"
    output = io.StringIO()
    with Database(
        metadata={"database_path": str(db_path)},
        db_type=driver_spec.db_type,
        create=True,
        backup=False,
        storage_startup_on_add=False,
    ) as db:
        shell = TextDatabaseBrowser(db, output=output)
        with pytest.raises(ValueError):
            shell.execute_line("top stores nope")
        with pytest.raises(ValueError):
            shell.execute_line("top")


def test_text_browser_show_tags_for_work(driver_spec, tmp_path: Path) -> None:
    """
    Perform the test text browser show tags for work operation under explicit file-format and conversion rules.

    Example:
        Exercise test text browser show tags for work through a consuming regression::

            python -m pytest -q tests/surfaces/test_text_browser.py


    :param driver_spec: Value supplied for driver spec under the utility contract.
    :param tmp_path: Value supplied for tmp path under the utility contract.
    :return: None; the operation mutates state, writes output or performs cleanup in
        place.
    """
    db_path = tmp_path / "browser_show_tags.sqlite"
    output = io.StringIO()

    with Database(
        metadata={"database_path": str(db_path)},
        db_type=driver_spec.db_type,
        create=True,
        backup=False,
        storage_startup_on_add=False,
    ) as db:
        work_row = Row.from_idless_row_dict(
            db,
            row_dict={
                "work_title": "Show Tags Work",
                "work_canonical_title": "Show Tags Work",
                "work_sort_title": "Show Tags Work",
            },
            table="works",
        )

        if _preferred_tag_table(db) == "tags":
            tag_row = Row.from_idless_row_dict(
                db,
                row_dict={
                    "tag": "Fish",
                    "tag_phash": make_tag_search_term("Fish"),
                },
                table="tags",
            )
        else:
            tag_row = Row.from_idless_row_dict(
                db,
                row_dict={
                    "label_text": "Fish",
                    "label_text_norm": make_tag_search_term("Fish"),
                },
                table="labels",
            )

        db.interlink_rows(primary_row=tag_row, secondary_row=work_row, priority=0)

        shell = TextDatabaseBrowser(db, output=output)
        assert shell.execute_line("show tags work:{}".format(work_row["work_id"]))

    rendered = output.getvalue()
    assert "Tags for works:{} (1)".format(work_row["work_id"]) in rendered
    assert "  - Fish" in rendered


def test_text_browser_show_language_and_series_for_work(driver_spec, tmp_path: Path) -> None:
    """
    Perform the test text browser show language and series for work operation under explicit file-format and conversion rules.

    Example:
        Exercise test text browser show language and series for work through a consuming regression::

            python -m pytest -q tests/surfaces/test_text_browser.py


    :param driver_spec: Value supplied for driver spec under the utility contract.
    :param tmp_path: Value supplied for tmp path under the utility contract.
    :return: None; the operation mutates state, writes output or performs cleanup in
        place.
    """
    db_path = tmp_path / "browser_show_language_series.sqlite"
    output = io.StringIO()

    with Database(
        metadata={"database_path": str(db_path)},
        db_type=driver_spec.db_type,
        create=True,
        backup=False,
        storage_startup_on_add=False,
    ) as db:
        work_row = Row.from_idless_row_dict(
            db,
            row_dict={
                "work_title": "Show Language Series Work",
                "work_canonical_title": "Show Language Series Work",
                "work_sort_title": "Show Language Series Work",
            },
            table="works",
        )

        language_rows = db.search("languages", "language_code", "eng")
        assert language_rows
        language_row = language_rows[0]
        db.interlink_rows(primary_row=language_row, secondary_row=work_row, priority=0)

        series_rows = db.search("series", "series", "Culture")
        if series_rows:
            series_row = series_rows[0]
        else:
            series_row = Row.from_idless_row_dict(
                db,
                row_dict={
                    "series": "Culture",
                    "series_sort": "Culture",
                    "series_name_norm": make_title_search_term("Culture"),
                    "series_phash": "_culture",
                },
                table="series",
            )
        db.interlink_rows(primary_row=series_row, secondary_row=work_row, priority=0)

        shell = TextDatabaseBrowser(db, output=output)
        assert shell.execute_line("show language work:{}".format(work_row["work_id"]))
        assert shell.execute_line("show series work:{}".format(work_row["work_id"]))

    rendered = output.getvalue()
    assert "Linked languages" in rendered
    assert "Linked series" in rendered


def test_text_browser_show_all_for_work(driver_spec, tmp_path: Path) -> None:
    """
    Perform the test text browser show all for work operation under explicit file-format and conversion rules.

    Example:
        Exercise test text browser show all for work through a consuming regression::

            python -m pytest -q tests/surfaces/test_text_browser.py


    :param driver_spec: Value supplied for driver spec under the utility contract.
    :param tmp_path: Value supplied for tmp path under the utility contract.
    :return: None; the operation mutates state, writes output or performs cleanup in
        place.
    """
    db_path = tmp_path / "browser_show_all.sqlite"
    output = io.StringIO()

    with Database(
        metadata={"database_path": str(db_path)},
        db_type=driver_spec.db_type,
        create=True,
        backup=False,
        storage_startup_on_add=False,
    ) as db:
        work_row = Row.from_idless_row_dict(
            db,
            row_dict={
                "work_title": "Show All Work",
                "work_canonical_title": "Show All Work",
                "work_sort_title": "Show All Work",
            },
            table="works",
        )
        note_row = Row.from_idless_row_dict(
            db,
            row_dict={"note": "Show all note"},
            table="notes",
        )
        db.interlink_rows(primary_row=note_row, secondary_row=work_row, priority=0)

        shell = TextDatabaseBrowser(db, output=output)
        assert shell.execute_line("on tag work:{} fish,chips".format(work_row["work_id"]))
        assert shell.execute_line("show all work:{}".format(work_row["work_id"]))

    rendered = output.getvalue()
    assert "Linked notes" in rendered
    assert ("Linked labels" in rendered) or ("Linked tags" in rendered)
    assert "#{} | Show all note".format(note_row["note_id"]) in rendered


def test_text_browser_show_defaults_to_all_for_work_target(driver_spec, tmp_path: Path) -> None:
    """
    Perform the test text browser show defaults to all for work target operation under explicit file-format and conversion rules.

    Example:
        Exercise test text browser show defaults to all for work target through a consuming regression::

            python -m pytest -q tests/surfaces/test_text_browser.py


    :param driver_spec: Value supplied for driver spec under the utility contract.
    :param tmp_path: Value supplied for tmp path under the utility contract.
    :return: None; the operation mutates state, writes output or performs cleanup in
        place.
    """
    db_path = tmp_path / "browser_show_default_all.sqlite"
    output = io.StringIO()

    with Database(
        metadata={"database_path": str(db_path)},
        db_type=driver_spec.db_type,
        create=True,
        backup=False,
        storage_startup_on_add=False,
    ) as db:
        work_row = Row.from_idless_row_dict(
            db,
            row_dict={
                "work_title": "Show Default Work",
                "work_canonical_title": "Show Default Work",
                "work_sort_title": "Show Default Work",
            },
            table="works",
        )
        note_row = Row.from_idless_row_dict(
            db,
            row_dict={"note": "Default show note"},
            table="notes",
        )
        db.interlink_rows(primary_row=note_row, secondary_row=work_row, priority=0)

        shell = TextDatabaseBrowser(db, output=output)
        assert shell.execute_line("show work:{}".format(work_row["work_id"]))
        assert shell.execute_line("show work {}".format(work_row["work_id"]))

    rendered = output.getvalue()
    assert rendered.count("Linked notes") >= 2


def test_text_browser_show_rejects_selector_targets(driver_spec, tmp_path: Path) -> None:
    """
    Perform the test text browser show rejects selector targets operation under explicit file-format and conversion rules.

    Example:
        Exercise test text browser show rejects selector targets through a consuming regression::

            python -m pytest -q tests/surfaces/test_text_browser.py


    :param driver_spec: Value supplied for driver spec under the utility contract.
    :param tmp_path: Value supplied for tmp path under the utility contract.
    :return: None; the operation mutates state, writes output or performs cleanup in
        place.
    """
    db_path = tmp_path / "browser_show_selector_targets.sqlite"
    output = io.StringIO()

    with Database(
        metadata={"database_path": str(db_path)},
        db_type=driver_spec.db_type,
        create=True,
        backup=False,
        storage_startup_on_add=False,
    ) as db:
        shell = TextDatabaseBrowser(db, output=output)
        with pytest.raises(ValueError, match="single row id"):
            shell.execute_line("show work:1-3")
        with pytest.raises(ValueError, match="single row id"):
            shell.execute_line("show tags work:1-3")
        with pytest.raises(ValueError, match="single row id"):
            shell.execute_line("show work:1-3 tags")


def test_text_browser_show_rejects_unknown_kind(driver_spec, tmp_path: Path) -> None:
    """
    Perform the test text browser show rejects unknown kind operation under explicit file-format and conversion rules.

    Example:
        Exercise test text browser show rejects unknown kind through a consuming regression::

            python -m pytest -q tests/surfaces/test_text_browser.py


    :param driver_spec: Value supplied for driver spec under the utility contract.
    :param tmp_path: Value supplied for tmp path under the utility contract.
    :return: None; the operation mutates state, writes output or performs cleanup in
        place.
    """
    db_path = tmp_path / "browser_show_unknown_kind.sqlite"
    output = io.StringIO()

    with Database(
        metadata={"database_path": str(db_path)},
        db_type=driver_spec.db_type,
        create=True,
        backup=False,
        storage_startup_on_add=False,
    ) as db:
        work_row = Row.from_idless_row_dict(
            db,
            row_dict={
                "work_title": "Show Unknown Kind Work",
                "work_canonical_title": "Show Unknown Kind Work",
                "work_sort_title": "Show Unknown Kind Work",
            },
            table="works",
        )
        shell = TextDatabaseBrowser(db, output=output)
        with pytest.raises(ValueError, match="Unknown linked kind/table"):
            shell.execute_line("show work:{} bananas".format(work_row["work_id"]))


def test_text_browser_row_command_accepts_compact_table_id(driver_spec, tmp_path: Path) -> None:
    """
    Perform the test text browser row command accepts compact table id operation under explicit file-format and conversion rules.

    Example:
        Exercise test text browser row command accepts compact table id through a consuming regression::

            python -m pytest -q tests/surfaces/test_text_browser.py


    :param driver_spec: Value supplied for driver spec under the utility contract.
    :param tmp_path: Value supplied for tmp path under the utility contract.
    :return: None; the operation mutates state, writes output or performs cleanup in
        place.
    """
    db_path = tmp_path / "browser_row_compact.sqlite"
    output = io.StringIO()
    with Database(
        metadata={"database_path": str(db_path)},
        db_type=driver_spec.db_type,
        create=True,
        backup=False,
        storage_startup_on_add=False,
    ) as db:
        store_id = _insert_store_row(
            db,
            name="row-compact-store",
            kind="on_disk_existing_managed_drive",
            root_uri=str(tmp_path / "store_root"),
        )
        shell = TextDatabaseBrowser(db, output=output)
        assert shell.execute_line("row store:{}".format(store_id))

    rendered = output.getvalue()
    assert "Identity" in rendered
    assert "Access" in rendered
    assert "| column " in rendered
    assert "| value " in rendered
    assert "| id " in rendered
    assert "| name " in rendered
    assert str(store_id) in rendered
    assert "row-compact-store" in rendered
    assert "\n\nAccess\n" in rendered


def test_text_browser_set_command_updates_row_with_display_column_token(driver_spec, tmp_path: Path) -> None:
    """
    Perform the test text browser set command updates row with display column token operation under explicit file-format and conversion rules.

    Example:
        Exercise test text browser set command updates row with display column token through a consuming regression::

            python -m pytest -q tests/surfaces/test_text_browser.py


    :param driver_spec: Value supplied for driver spec under the utility contract.
    :param tmp_path: Value supplied for tmp path under the utility contract.
    :return: None; the operation mutates state, writes output or performs cleanup in
        place.
    """
    db_path = tmp_path / "browser_set_command.sqlite"
    output = io.StringIO()
    with Database(
        metadata={"database_path": str(db_path)},
        db_type=driver_spec.db_type,
        create=True,
        backup=False,
        storage_startup_on_add=False,
    ) as db:
        store_id = _insert_store_row(
            db,
            name="set-store",
            kind="on_disk_existing_managed_drive",
            root_uri=str(tmp_path / "store_root"),
        )
        shell = TextDatabaseBrowser(db, output=output)
        assert shell.execute_line("set store:{} name Set Store Updated".format(store_id))

        row = db.get_row_from_id("stores", store_id)
        assert row is not None
        assert row["store_name"] == "Set Store Updated"

    rendered = output.getvalue()
    assert "Updated stores:{} store_name='Set Store Updated'".format(store_id) in rendered


def test_text_browser_mutating_commands_refresh_attached_metadata_read_source(driver_spec, tmp_path: Path) -> None:
    """
    Perform the test text browser mutating commands refresh attached metadata read source operation under explicit file-format and conversion rules.

    Example:
        Exercise test text browser mutating commands refresh attached metadata read source through a consuming regression::

            python -m pytest -q tests/surfaces/test_text_browser.py


    :param driver_spec: Value supplied for driver spec under the utility contract.
    :param tmp_path: Value supplied for tmp path under the utility contract.
    :return: The normalized value, metadata record, path, stream result or collection
        described above.
    """
    class _RefreshableReadSource:
        """
        Provide the refreshablereadsource contract for validated ebook processing.

        Example:
            Exercise test text browser mutating commands refresh attached metadata read source. RefreshableReadSource through a consuming regression::

                python -m pytest -q tests/surfaces/test_text_browser.py
        """
        def __init__(self, database) -> None:
            """
            Initialize and validate the refreshablereadsource state.

            Example:
                Exercise test text browser mutating commands refresh attached metadata read source. RefreshableReadSource.  init   through a consuming regression::

                    python -m pytest -q tests/surfaces/test_text_browser.py


            :param database: Value supplied for database under the utility contract.
            :return: None; validated state is stored on the receiving object.
            """
            self.database = database
            self.refresh_count = 0

        def refresh(self) -> bool:
            """
            Perform the refresh operation under explicit file-format and conversion rules.

            Example:
                Exercise test text browser mutating commands refresh attached metadata read source. RefreshableReadSource.refresh through a consuming regression::

                    python -m pytest -q tests/surfaces/test_text_browser.py


            :return: The normalized value, metadata record, path, stream result or collection
                described above.
            """
            self.refresh_count += 1
            return True

        def __getattr__(self, name: str):
            """
            Perform the getattr operation under explicit file-format and conversion rules.

            Example:
                Exercise test text browser mutating commands refresh attached metadata read source. RefreshableReadSource.  getattr   through a consuming regression::

                    python -m pytest -q tests/surfaces/test_text_browser.py


            :param name: Field, file, function or resource name addressed by the operation.
            :return: The normalized value, metadata record, path, stream result or collection
                described above.
            """
            return getattr(self.database, name)

    db_path = tmp_path / "browser_mutation_refreshes_read_source.sqlite"
    output = io.StringIO()
    with Database(
        metadata={"database_path": str(db_path)},
        db_type=driver_spec.db_type,
        create=True,
        backup=False,
        storage_startup_on_add=False,
    ) as db:
        read_source = _RefreshableReadSource(db)
        store_id = _insert_store_row(
            db,
            name="refresh-store",
            kind="on_disk_existing_managed_drive",
            root_uri=str(tmp_path / "store_root"),
        )
        shell = TextDatabaseBrowser(db, output=output, metadata_read_source=read_source)

        assert shell.execute_line("row store:{}".format(store_id))
        assert read_source.refresh_count == 0

        assert shell.execute_line("set store:{} name Refreshed Store".format(store_id))
        assert read_source.refresh_count == 1


def test_text_browser_set_command_routes_via_core(driver_spec, tmp_path: Path, monkeypatch) -> None:
    """
    Perform the test text browser set command routes via core operation under explicit file-format and conversion rules.

    Example:
        Exercise test text browser set command routes via core through a consuming regression::

            python -m pytest -q tests/surfaces/test_text_browser.py


    :param driver_spec: Value supplied for driver spec under the utility contract.
    :param tmp_path: Value supplied for tmp path under the utility contract.
    :param monkeypatch: Value supplied for monkeypatch under the utility contract.
    :return: The normalized value, metadata record, path, stream result or collection
        described above.
    """
    db_path = tmp_path / "browser_set_command_core.sqlite"
    output = io.StringIO()
    query_calls: list[tuple[str, dict[str, object]]] = []
    command_calls: list[tuple[str, dict[str, object]]] = []

    with Database(
        metadata={"database_path": str(db_path)},
        db_type=driver_spec.db_type,
        create=True,
        backup=False,
        storage_startup_on_add=False,
    ) as db:
        store_id = _insert_store_row(
            db,
            name="set-core-store",
            kind="on_disk_existing_managed_drive",
            root_uri=str(tmp_path / "store_root"),
        )
        shell = TextDatabaseBrowser(db, output=output)
        monkeypatch.setattr(shell, "supports_core_queries", lambda: True)
        monkeypatch.setattr(shell, "supports_core_commands", lambda: True)

        def _record_query(name: str, *, payload=None):
            """
            Perform the record query operation under explicit file-format and conversion rules.

            Example:
                Exercise test text browser set command routes via core. record query through a consuming regression::

                    python -m pytest -q tests/surfaces/test_text_browser.py


            :param name: Field, file, function or resource name addressed by the operation.
            :param payload: Value supplied for payload under the utility contract.
            :return: The normalized value, metadata record, path, stream result or collection
                described above.
            """
            payload_dict = dict(payload or {})
            query_calls.append((str(name), payload_dict))
            assert name == "rows.get"
            row = Library(
                database=db,
            ).get_row(**payload_dict)
            return {
                "record": {
                    "table": payload_dict["table"],
                    "row_id": payload_dict["row_id"],
                    "values": row,
                }
            }

        def _record_command(name: str, *, payload=None):
            """
            Perform the record command operation under explicit file-format and conversion rules.

            Example:
                Exercise test text browser set command routes via core. record command through a consuming regression::

                    python -m pytest -q tests/surfaces/test_text_browser.py


            :param name: Field, file, function or resource name addressed by the operation.
            :param payload: Value supplied for payload under the utility contract.
            :return: The normalized value, metadata record, path, stream result or collection
                described above.
            """
            payload_dict = dict(payload or {})
            command_calls.append((str(name), payload_dict))
            assert name == "admin.row.update"
            row = Library(
                database=db,
            ).update_row_fields(
                table=payload_dict["table"],
                row_id=payload_dict["row_id"],
                updates=payload_dict["updates"],
            )
            return {"record": {"values": row}}

        monkeypatch.setattr(shell, "execute_core_query", _record_query)
        monkeypatch.setattr(shell, "execute_core_command", _record_command)

        assert shell.execute_line("set store:{} online_status offline".format(store_id))

        row = db.get_row_from_id("stores", store_id)
        assert row is not None
        assert row["store_online_status"] == "offline"

    assert query_calls == [
        (
            "rows.get",
            {
                "table": "stores",
                "row_id": store_id,
            },
        )
    ]
    assert command_calls == [
        (
            "admin.row.update",
            {
                "table": "stores",
                "row_id": store_id,
                "updates": {"store_online_status": "offline"},
            },
        )
    ]


def test_text_browser_edit_command_updates_selected_columns(driver_spec, tmp_path: Path) -> None:
    """
    Perform the test text browser edit command updates selected columns operation under explicit file-format and conversion rules.

    Example:
        Exercise test text browser edit command updates selected columns through a consuming regression::

            python -m pytest -q tests/surfaces/test_text_browser.py


    :param driver_spec: Value supplied for driver spec under the utility contract.
    :param tmp_path: Value supplied for tmp path under the utility contract.
    :return: None; the operation mutates state, writes output or performs cleanup in
        place.
    """
    db_path = tmp_path / "browser_edit_command.sqlite"
    output = io.StringIO()
    input_stream = io.StringIO("Edited Store\noffline\n")
    with Database(
        metadata={"database_path": str(db_path)},
        db_type=driver_spec.db_type,
        create=True,
        backup=False,
        storage_startup_on_add=False,
    ) as db:
        store_id = _insert_store_row(
            db,
            name="edit-store",
            kind="on_disk_existing_managed_drive",
            root_uri=str(tmp_path / "store_root"),
        )
        shell = TextDatabaseBrowser(db, input=input_stream, output=output)
        assert shell.execute_line("edit store:{} name online_status".format(store_id))

        row = db.get_row_from_id("stores", store_id)
        assert row is not None
        assert row["store_name"] == "Edited Store"
        assert row["store_online_status"] == "offline"

    rendered = output.getvalue()
    assert "Editing stores:{} | Enter keeps current value | type `null` to clear".format(store_id) in rendered
    assert "Identity" in rendered
    assert "Access" in rendered
    assert "Updated stores:{} (2 fields): store_name, store_online_status".format(store_id) in rendered


def test_text_browser_delete_command_with_force_removes_row(driver_spec, tmp_path: Path) -> None:
    """
    Perform the test text browser delete command with force removes row operation under explicit file-format and conversion rules.

    Example:
        Exercise test text browser delete command with force removes row through a consuming regression::

            python -m pytest -q tests/surfaces/test_text_browser.py


    :param driver_spec: Value supplied for driver spec under the utility contract.
    :param tmp_path: Value supplied for tmp path under the utility contract.
    :return: None; the operation mutates state, writes output or performs cleanup in
        place.
    """
    db_path = tmp_path / "browser_delete_command.sqlite"
    output = io.StringIO()
    with Database(
        metadata={"database_path": str(db_path)},
        db_type=driver_spec.db_type,
        create=True,
        backup=False,
        storage_startup_on_add=False,
    ) as db:
        store_id = _insert_store_row(
            db,
            name="delete-store",
            kind="on_disk_existing_managed_drive",
            root_uri=str(tmp_path / "store_root"),
        )
        shell = TextDatabaseBrowser(db, output=output)
        assert shell.execute_line("delete store:{} --force".format(store_id))
        assert db.get_row_from_id("stores", store_id) is None

    rendered = output.getvalue()
    assert "Deleted stores:{}.".format(store_id) in rendered


def test_text_browser_delete_command_cancel_keeps_row(driver_spec, tmp_path: Path) -> None:
    """
    Perform the test text browser delete command cancel keeps row operation under explicit file-format and conversion rules.

    Example:
        Exercise test text browser delete command cancel keeps row through a consuming regression::

            python -m pytest -q tests/surfaces/test_text_browser.py


    :param driver_spec: Value supplied for driver spec under the utility contract.
    :param tmp_path: Value supplied for tmp path under the utility contract.
    :return: None; the operation mutates state, writes output or performs cleanup in
        place.
    """
    db_path = tmp_path / "browser_delete_command_cancel.sqlite"
    output = io.StringIO()
    input_stream = io.StringIO("n\n")
    with Database(
        metadata={"database_path": str(db_path)},
        db_type=driver_spec.db_type,
        create=True,
        backup=False,
        storage_startup_on_add=False,
    ) as db:
        store_id = _insert_store_row(
            db,
            name="delete-cancel-store",
            kind="on_disk_existing_managed_drive",
            root_uri=str(tmp_path / "store_root"),
        )
        _insert_folder_row(db, store_id=store_id, relpath="delete-cancel-root")
        shell = TextDatabaseBrowser(db, input=input_stream, output=output)
        assert shell.execute_line("delete store:{}".format(store_id))
        assert db.get_row_from_id("stores", store_id) is not None

    rendered = output.getvalue()
    assert "Delete preview for stores:{}".format(store_id) in rendered
    assert "Direct references:" in rendered
    assert "folders.folder_store_id: 1" in rendered
    assert "    - #1 | root | delete-cancel-root" in rendered
    assert "Delete may fail or cascade depending on schema constraints." in rendered
    assert "Delete canceled." in rendered


def test_text_browser_delete_command_preview_shows_linked_row_samples(driver_spec, tmp_path: Path) -> None:
    """
    Perform the test text browser delete command preview shows linked row samples operation under explicit file-format and conversion rules.

    Example:
        Exercise test text browser delete command preview shows linked row samples through a consuming regression::

            python -m pytest -q tests/surfaces/test_text_browser.py


    :param driver_spec: Value supplied for driver spec under the utility contract.
    :param tmp_path: Value supplied for tmp path under the utility contract.
    :return: None; the operation mutates state, writes output or performs cleanup in
        place.
    """
    db_path = tmp_path / "browser_delete_command_linked_samples.sqlite"
    output = io.StringIO()
    input_stream = io.StringIO("n\n")
    with Database(
        metadata={"database_path": str(db_path)},
        db_type=driver_spec.db_type,
        create=True,
        backup=False,
        storage_startup_on_add=False,
    ) as db:
        work_row = Row.from_idless_row_dict(
            db,
            row_dict={
                "work_title": "Delete Preview Work",
                "work_canonical_title": "Delete Preview Work",
                "work_sort_title": "Delete Preview Work",
            },
            table="works",
        )

        if _preferred_tag_table(db) == "tags":
            tag_row = Row.from_idless_row_dict(
                db,
                row_dict={
                    "tag": "Fish",
                    "tag_phash": make_tag_search_term("Fish"),
                },
                table="tags",
            )
        else:
            tag_row = Row.from_idless_row_dict(
                db,
                row_dict={
                    "label_text": "Fish",
                    "label_text_norm": make_tag_search_term("Fish"),
                },
                table="labels",
            )

        db.interlink_rows(primary_row=tag_row, secondary_row=work_row, priority=0)

        shell = TextDatabaseBrowser(db, input=input_stream, output=output)
        assert shell.execute_line("delete work:{}".format(work_row["work_id"]))
        assert db.get_row_from_id("works", int(work_row["work_id"])) is not None

    rendered = output.getvalue()
    assert "Delete preview for works:{}".format(work_row["work_id"]) in rendered
    assert "Linked rows:" in rendered
    assert "    - #1 | Fish" in rendered
    assert "Delete canceled." in rendered


def test_text_browser_delete_command_routes_via_core(driver_spec, tmp_path: Path, monkeypatch) -> None:
    """
    Perform the test text browser delete command routes via core operation under explicit file-format and conversion rules.

    Example:
        Exercise test text browser delete command routes via core through a consuming regression::

            python -m pytest -q tests/surfaces/test_text_browser.py


    :param driver_spec: Value supplied for driver spec under the utility contract.
    :param tmp_path: Value supplied for tmp path under the utility contract.
    :param monkeypatch: Value supplied for monkeypatch under the utility contract.
    :return: The normalized value, metadata record, path, stream result or collection
        described above.
    """
    db_path = tmp_path / "browser_delete_command_core.sqlite"
    output = io.StringIO()
    query_calls: list[tuple[str, dict[str, object]]] = []
    command_calls: list[tuple[str, dict[str, object]]] = []

    with Database(
        metadata={"database_path": str(db_path)},
        db_type=driver_spec.db_type,
        create=True,
        backup=False,
        storage_startup_on_add=False,
    ) as db:
        store_id = _insert_store_row(
            db,
            name="delete-core-store",
            kind="on_disk_existing_managed_drive",
            root_uri=str(tmp_path / "store_root"),
        )
        shell = TextDatabaseBrowser(db, output=output)
        monkeypatch.setattr(shell, "supports_core_queries", lambda: True)
        monkeypatch.setattr(shell, "supports_core_commands", lambda: True)

        def _record_query(name: str, *, payload=None):
            """
            Perform the record query operation under explicit file-format and conversion rules.

            Example:
                Exercise test text browser delete command routes via core. record query through a consuming regression::

                    python -m pytest -q tests/surfaces/test_text_browser.py


            :param name: Field, file, function or resource name addressed by the operation.
            :param payload: Value supplied for payload under the utility contract.
            :return: The normalized value, metadata record, path, stream result or collection
                described above.
            """
            payload_dict = dict(payload or {})
            query_calls.append((str(name), payload_dict))
            library = Library(database=db)
            if name == "rows.get":
                row = library.get_row(**payload_dict)
                return {
                    "record": {
                        "table": payload_dict["table"],
                        "row_id": payload_dict["row_id"],
                        "values": row,
                    }
                }
            if name == "admin.row.delete-impact":
                return library.describe_row_delete_impact(**payload_dict)
            raise AssertionError("unexpected Core query {!r}".format(name))

        def _record_command(name: str, *, payload=None):
            """
            Perform the record command operation under explicit file-format and conversion rules.

            Example:
                Exercise test text browser delete command routes via core. record command through a consuming regression::

                    python -m pytest -q tests/surfaces/test_text_browser.py


            :param name: Field, file, function or resource name addressed by the operation.
            :param payload: Value supplied for payload under the utility contract.
            :return: The normalized value, metadata record, path, stream result or collection
                described above.
            """
            payload_dict = dict(payload or {})
            command_calls.append((str(name), payload_dict))
            assert name == "admin.row.delete"
            return Library(
                database=db,
            ).delete_row(**payload_dict)

        monkeypatch.setattr(shell, "execute_core_query", _record_query)
        monkeypatch.setattr(shell, "execute_core_command", _record_command)

        assert shell.execute_line("delete store:{} --force".format(store_id))
        assert db.get_row_from_id("stores", store_id) is None

    assert query_calls == [
        (
            "rows.get",
            {
                "table": "stores",
                "row_id": store_id,
            },
        ),
        (
            "admin.row.delete-impact",
            {
                "table": "stores",
                "row_id": store_id,
            },
        )
    ]
    assert command_calls == [
        (
            "admin.row.delete",
            {
                "table": "stores",
                "row_id": store_id,
            },
        )
    ]


def test_text_browser_singular_table_tokens_resolve_in_core_commands(driver_spec, tmp_path: Path) -> None:
    """
    Perform the test text browser singular table tokens resolve in core commands operation under explicit file-format and conversion rules.

    Example:
        Exercise test text browser singular table tokens resolve in core commands through a consuming regression::

            python -m pytest -q tests/surfaces/test_text_browser.py


    :param driver_spec: Value supplied for driver spec under the utility contract.
    :param tmp_path: Value supplied for tmp path under the utility contract.
    :return: None; the operation mutates state, writes output or performs cleanup in
        place.
    """
    db_path = tmp_path / "browser_singular_table_tokens.sqlite"
    output = io.StringIO()
    with Database(
        metadata={"database_path": str(db_path)},
        db_type=driver_spec.db_type,
        create=True,
        backup=False,
        storage_startup_on_add=False,
    ) as db:
        store_id = _insert_store_row(
            db,
            name="singular-store",
            kind="on_disk_existing_managed_drive",
            root_uri=str(tmp_path / "store_root"),
        )
        shell = TextDatabaseBrowser(db, output=output)
        assert shell.execute_line("use store")
        assert shell.execute_line("schema store")
        assert shell.execute_line("count store")
        assert shell.execute_line("browse store 1 0")
        assert shell.execute_line("row store {}".format(store_id))
        assert shell.execute_line("search store store_name singular-store 1")
        assert shell.execute_line("search store singular-store --limit 1")
        assert shell.execute_line("top store 1")

    rendered = output.getvalue()
    assert "Current table: stores" in rendered
    assert "Schema for stores" in rendered
    assert "stores rows:" in rendered
    assert "Browsing stores rows" in rendered
    assert "Search stores.store_name" in rendered
    assert "Search stores contains 'singular-store'" in rendered
    assert "Summary: matches_total=" in rendered
    assert "Summary: scanned_rows=" in rendered
    assert "Top stores rows" in rendered


def test_text_browser_table_wide_search_with_quoted_term(driver_spec, tmp_path: Path) -> None:
    """
    Perform the test text browser table wide search with quoted term operation under explicit file-format and conversion rules.

    Example:
        Exercise test text browser table wide search with quoted term through a consuming regression::

            python -m pytest -q tests/surfaces/test_text_browser.py


    :param driver_spec: Value supplied for driver spec under the utility contract.
    :param tmp_path: Value supplied for tmp path under the utility contract.
    :return: None; the operation mutates state, writes output or performs cleanup in
        place.
    """
    db_path = tmp_path / "browser_search_table_wide.sqlite"
    output = io.StringIO()
    with Database(
        metadata={"database_path": str(db_path)},
        db_type=driver_spec.db_type,
        create=True,
        backup=False,
        storage_startup_on_add=False,
    ) as db:
        _insert_store_row(
            db,
            name="Wide Store Name",
            kind="on_disk_existing_managed_drive",
            root_uri=str(tmp_path / "store_root"),
        )
        shell = TextDatabaseBrowser(db, output=output)
        assert shell.execute_line('search stores "Wide Store" --limit 5')

    rendered = output.getvalue()
    assert "Search stores contains 'Wide Store'" in rendered
    assert "matches_total=1" in rendered
    assert "Summary: scanned_rows=" in rendered


def test_text_browser_new_creator_wizard_creates_human_agent(driver_spec, tmp_path: Path) -> None:
    """
    Perform the test text browser new creator wizard creates human agent operation under explicit file-format and conversion rules.

    Example:
        Exercise test text browser new creator wizard creates human agent through a consuming regression::

            python -m pytest -q tests/surfaces/test_text_browser.py


    :param driver_spec: Value supplied for driver spec under the utility contract.
    :param tmp_path: Value supplied for tmp path under the utility contract.
    :return: None; the operation mutates state, writes output or performs cleanup in
        place.
    """
    db_path = tmp_path / "browser_new_creator.sqlite"
    output = io.StringIO()

    # name, type, sort(default), short, legal, birth, death, lang, bio, wiki, imdb, link, seminal, one_person, proceed
    input_stream = io.StringIO(
        "\n".join(
            [
                "Ursula K. Le Guin",
                "authors",
                "",
                "Le Guin",
                "Ursula Kroeber Le Guin",
                "1929-10-21",
                "2018-01-22",
                "",
                "American author of speculative fiction.",
                "https://en.wikipedia.org/wiki/Ursula_K._Le_Guin",
                "",
                "https://www.ursulakleguin.com",
                "The Left Hand of Darkness",
                "",
                "",
            ]
        )
        + "\n"
    )

    with Database(
        metadata={"database_path": str(db_path)},
        db_type=driver_spec.db_type,
        create=True,
        backup=False,
        storage_startup_on_add=False,
    ) as db:
        shell = TextDatabaseBrowser(db, input=input_stream, output=output)
        rc = shell.run_commands(["add creator"])
        assert rc == 0

        agent_rows = db.search("agents", "agent_canonical_name", "Ursula K. Le Guin")
        assert agent_rows
        creator_row = agent_rows[0]
        assert creator_row["agent_type"] == "person"

        human_rows = db.search("human_agents", "human_agent_agent_id", creator_row["agent_id"])
        assert len(human_rows) == 1
        human_row = human_rows[0]
        assert human_row["human_agent_birth_date"] == "1929-10-21"
        assert human_row["human_agent_death_date"] == "2018-01-22"

        entity_rows = db.search("entity_identifiers", "entity_identifier_entity_id", creator_row["agent_id"])
        schemes = {row["entity_identifier_scheme"] for row in entity_rows}
        assert "wikipedia_url" in schemes
        assert "url" in schemes

    rendered = output.getvalue()
    assert "New creator wizard" in rendered
    assert "Creator created:" in rendered


def test_text_browser_new_creator_invalid_type_rejected(driver_spec, tmp_path: Path) -> None:
    """
    Perform the test text browser new creator invalid type rejected operation under explicit file-format and conversion rules.

    Example:
        Exercise test text browser new creator invalid type rejected through a consuming regression::

            python -m pytest -q tests/surfaces/test_text_browser.py


    :param driver_spec: Value supplied for driver spec under the utility contract.
    :param tmp_path: Value supplied for tmp path under the utility contract.
    :return: None; the operation mutates state, writes output or performs cleanup in
        place.
    """
    db_path = tmp_path / "browser_new_creator_invalid.sqlite"
    output = io.StringIO()
    input_stream = io.StringIO(
        "\n".join(
            [
                "Some Person",
                "not_a_real_creator_type",
            ]
        )
        + "\n"
    )

    with Database(
        metadata={"database_path": str(db_path)},
        db_type=driver_spec.db_type,
        create=True,
        backup=False,
        storage_startup_on_add=False,
    ) as db:
        shell = TextDatabaseBrowser(db, input=input_stream, output=output)
        with pytest.raises(ValueError):
            shell.execute_line("add creator")


def test_text_browser_new_creator_legacy_alias_still_works(driver_spec, tmp_path: Path) -> None:
    """
    Perform the test text browser new creator legacy alias still works operation under explicit file-format and conversion rules.

    Example:
        Exercise test text browser new creator legacy alias still works through a consuming regression::

            python -m pytest -q tests/surfaces/test_text_browser.py


    :param driver_spec: Value supplied for driver spec under the utility contract.
    :param tmp_path: Value supplied for tmp path under the utility contract.
    :return: None; the operation mutates state, writes output or performs cleanup in
        place.
    """
    db_path = tmp_path / "browser_new_creator_legacy.sqlite"
    output = io.StringIO()
    input_stream = io.StringIO(
        "\n".join(
            [
                "Legacy Creator",
                "authors",
                "",
                "",
                "",
                "",
                "",
                "",
                "",
                "",
                "",
                "",
                "",
                "",
                "",
            ]
        )
        + "\n"
    )

    with Database(
        metadata={"database_path": str(db_path)},
        db_type=driver_spec.db_type,
        create=True,
        backup=False,
        storage_startup_on_add=False,
    ) as db:
        shell = TextDatabaseBrowser(db, input=input_stream, output=output)
        assert shell.run_commands(["new-creator"]) == 0
        rows = db.search("agents", "agent_canonical_name", "Legacy Creator")
        assert rows


def test_text_browser_new_work_wizard_creates_work(driver_spec, tmp_path: Path) -> None:
    """
    Perform the test text browser new work wizard creates work operation under explicit file-format and conversion rules.

    Example:
        Exercise test text browser new work wizard creates work through a consuming regression::

            python -m pytest -q tests/surfaces/test_text_browser.py


    :param driver_spec: Value supplied for driver spec under the utility contract.
    :param tmp_path: Value supplied for tmp path under the utility contract.
    :return: None; the operation mutates state, writes output or performs cleanup in
        place.
    """
    db_path = tmp_path / "browser_new_work.sqlite"
    output = io.StringIO()
    # title, canonical(default), sort(default), creator_sort, type, medium, language, original_date, original_year,
    # wiki, is_fiction(default yes), audience, completion_status, note, proceed(default yes)
    input_stream = io.StringIO(
        "\n".join(
            [
                "The Left Hand of Darkness",
                "",
                "",
                "Le Guin, Ursula K.",
                "novel",
                "text",
                "english",
                "1969-01-01",
                "1969",
                "https://en.wikipedia.org/wiki/The_Left_Hand_of_Darkness",
                "",
                "adult",
                "complete",
                "Classic speculative fiction work.",
                "",
            ]
        )
        + "\n"
    )

    with Database(
        metadata={"database_path": str(db_path)},
        db_type=driver_spec.db_type,
        create=True,
        backup=False,
        storage_startup_on_add=False,
    ) as db:
        shell = TextDatabaseBrowser(db, input=input_stream, output=output)
        assert shell.run_commands(["add work"]) == 0

        rows = db.search("works", "work_canonical_title", "The Left Hand of Darkness")
        assert rows
        work_row = rows[0]
        assert work_row["work_title"] == "The Left Hand of Darkness"
        assert work_row["work_type"] == "novel"
        assert work_row["work_medium"] == "text"
        assert work_row["work_original_year"] == 1969
        assert int(work_row["work_is_fiction"]) == 1

    rendered = output.getvalue()
    assert "New work wizard" in rendered
    assert "Work created:" in rendered


def test_text_browser_new_work_invalid_year_rejected(driver_spec, tmp_path: Path) -> None:
    """
    Perform the test text browser new work invalid year rejected operation under explicit file-format and conversion rules.

    Example:
        Exercise test text browser new work invalid year rejected through a consuming regression::

            python -m pytest -q tests/surfaces/test_text_browser.py


    :param driver_spec: Value supplied for driver spec under the utility contract.
    :param tmp_path: Value supplied for tmp path under the utility contract.
    :return: None; the operation mutates state, writes output or performs cleanup in
        place.
    """
    db_path = tmp_path / "browser_new_work_invalid.sqlite"
    output = io.StringIO()
    input_stream = io.StringIO(
        "\n".join(
            [
                "Some Work",
                "",
                "",
                "",
                "",
                "",
                "",
                "",
                "year-abc",
            ]
        )
        + "\n"
    )
    with Database(
        metadata={"database_path": str(db_path)},
        db_type=driver_spec.db_type,
        create=True,
        backup=False,
        storage_startup_on_add=False,
    ) as db:
        shell = TextDatabaseBrowser(db, input=input_stream, output=output)
        with pytest.raises(ValueError):
            shell.execute_line("add work")


def test_text_browser_new_work_legacy_alias_still_works(driver_spec, tmp_path: Path) -> None:
    """
    Perform the test text browser new work legacy alias still works operation under explicit file-format and conversion rules.

    Example:
        Exercise test text browser new work legacy alias still works through a consuming regression::

            python -m pytest -q tests/surfaces/test_text_browser.py


    :param driver_spec: Value supplied for driver spec under the utility contract.
    :param tmp_path: Value supplied for tmp path under the utility contract.
    :return: None; the operation mutates state, writes output or performs cleanup in
        place.
    """
    db_path = tmp_path / "browser_new_work_legacy.sqlite"
    output = io.StringIO()
    input_stream = io.StringIO(
        "\n".join(
            [
                "Legacy Work",
                "",
                "",
                "",
                "",
                "",
                "",
                "",
                "",
                "",
                "",
                "",
                "",
                "",
                "",
            ]
        )
        + "\n"
    )
    with Database(
        metadata={"database_path": str(db_path)},
        db_type=driver_spec.db_type,
        create=True,
        backup=False,
        storage_startup_on_add=False,
    ) as db:
        shell = TextDatabaseBrowser(db, input=input_stream, output=output)
        assert shell.run_commands(["new-work"]) == 0
        rows = db.search("works", "work_canonical_title", "Legacy Work")
        assert rows


def test_text_browser_new_expression_wizard_creates_expression(driver_spec, tmp_path: Path) -> None:
    """
    Perform the test text browser new expression wizard creates expression operation under explicit file-format and conversion rules.

    Example:
        Exercise test text browser new expression wizard creates expression through a consuming regression::

            python -m pytest -q tests/surfaces/test_text_browser.py


    :param driver_spec: Value supplied for driver spec under the utility contract.
    :param tmp_path: Value supplied for tmp path under the utility contract.
    :return: None; the operation mutates state, writes output or performs cleanup in
        place.
    """
    db_path = tmp_path / "browser_new_expression.sqlite"
    output = io.StringIO()
    input_stream = io.StringIO(
        "\n".join(
            [
                "Author's preferred text",
                "Title Override",
                "textual",
                "Original Edition",
                "1969",
                "",
                "1969-01-01",
                "1969-01-01",
                "critical",
                "english",
                "reading",
                "102345",
                "4",
                "",
                "",
                "published",
                "Primary authored edition.",
                "",
            ]
        )
        + "\n"
    )

    with Database(
        metadata={"database_path": str(db_path)},
        db_type=driver_spec.db_type,
        create=True,
        backup=False,
        storage_startup_on_add=False,
    ) as db:
        shell = TextDatabaseBrowser(db, input=input_stream, output=output)
        assert shell.run_commands(["add expression"]) == 0

        rows = db.search("expressions", "expression_label", "Original Edition")
        assert rows
        expression_row = rows[0]
        assert expression_row["expression_subtitle"] == "Author's preferred text"
        assert expression_row["expression_title_override"] == "Title Override"
        assert expression_row["expression_type"] == "textual"
        assert expression_row["expression_year"] == 1969
        assert int(expression_row["expression_is_preferred"]) == 1
        assert expression_row["expression_original_date"] is not None
        assert expression_row["expression_flags"] == "critical"
        assert expression_row["expression_language_id"] is not None
        assert expression_row["expression_mode"] == "reading"
        assert expression_row["expression_wordcount"] == 102345
        assert int(expression_row["expression_fiction_length_category"]) == 4
        assert expression_row["expression_status"] == "published"

    rendered = output.getvalue()
    assert "New expression wizard" in rendered
    assert "Expression created:" in rendered


def test_text_browser_new_expression_invalid_year_rejected(driver_spec, tmp_path: Path) -> None:
    """
    Perform the test text browser new expression invalid year rejected operation under explicit file-format and conversion rules.

    Example:
        Exercise test text browser new expression invalid year rejected through a consuming regression::

            python -m pytest -q tests/surfaces/test_text_browser.py


    :param driver_spec: Value supplied for driver spec under the utility contract.
    :param tmp_path: Value supplied for tmp path under the utility contract.
    :return: None; the operation mutates state, writes output or performs cleanup in
        place.
    """
    db_path = tmp_path / "browser_new_expression_invalid.sqlite"
    output = io.StringIO()
    input_stream = io.StringIO(
        "\n".join(
            [
                "Subtitle",
                "",
                "",
                "Label",
                "year-abc",
            ]
        )
        + "\n"
    )
    with Database(
        metadata={"database_path": str(db_path)},
        db_type=driver_spec.db_type,
        create=True,
        backup=False,
        storage_startup_on_add=False,
    ) as db:
        shell = TextDatabaseBrowser(db, input=input_stream, output=output)
        with pytest.raises(ValueError):
            shell.execute_line("add expression")


def test_text_browser_new_expression_legacy_alias_still_works(driver_spec, tmp_path: Path) -> None:
    """
    Perform the test text browser new expression legacy alias still works operation under explicit file-format and conversion rules.

    Example:
        Exercise test text browser new expression legacy alias still works through a consuming regression::

            python -m pytest -q tests/surfaces/test_text_browser.py


    :param driver_spec: Value supplied for driver spec under the utility contract.
    :param tmp_path: Value supplied for tmp path under the utility contract.
    :return: None; the operation mutates state, writes output or performs cleanup in
        place.
    """
    db_path = tmp_path / "browser_new_expression_legacy.sqlite"
    output = io.StringIO()
    input_stream = io.StringIO(
        "\n".join(
            [
                "",
                "",
                "",
                "Legacy Expression",
                "",
                "",
                "",
                "",
                "",
                "",
                "",
                "",
                "",
                "",
                "",
                "",
                "",
                "",
            ]
        )
        + "\n"
    )
    with Database(
        metadata={"database_path": str(db_path)},
        db_type=driver_spec.db_type,
        create=True,
        backup=False,
        storage_startup_on_add=False,
    ) as db:
        shell = TextDatabaseBrowser(db, input=input_stream, output=output)
        assert shell.run_commands(["new-expression"]) == 0
        rows = db.search("expressions", "expression_label", "Legacy Expression")
        assert rows


def test_text_browser_new_manifestation_wizard_creates_manifestation(driver_spec, tmp_path: Path) -> None:
    """
    Perform the test text browser new manifestation wizard creates manifestation operation under explicit file-format and conversion rules.

    Example:
        Exercise test text browser new manifestation wizard creates manifestation through a consuming regression::

            python -m pytest -q tests/surfaces/test_text_browser.py


    :param driver_spec: Value supplied for driver spec under the utility contract.
    :param tmp_path: Value supplied for tmp path under the utility contract.
    :return: None; the operation mutates state, writes output or performs cleanup in
        place.
    """
    db_path = tmp_path / "browser_new_manifestation.sqlite"
    output = io.StringIO()
    input_stream = io.StringIO(
        "\n".join(
            [
                "Collector's edition",
                "ebook",
                "EPUB",
                "2nd edition",
                "2015",
                "2015-04-01",
                "drm-free",
                "352",
                "",
                "US",
                "available",
                "Primary digital release.",
                "",
            ]
        )
        + "\n"
    )

    with Database(
        metadata={"database_path": str(db_path)},
        db_type=driver_spec.db_type,
        create=True,
        backup=False,
        storage_startup_on_add=False,
    ) as db:
        shell = TextDatabaseBrowser(db, input=input_stream, output=output)
        assert shell.run_commands(["add manifestation"]) == 0

        rows = db.search("manifestations", "manifestation_format_detail", "EPUB")
        assert rows
        manifestation_row = rows[0]
        assert manifestation_row["manifestation_subtitle"] == "Collector's edition"
        assert manifestation_row["manifestation_carrier_type"] == "ebook"
        assert manifestation_row["manifestation_edition_statement"] == "2nd edition"
        assert manifestation_row["manifestation_pub_year"] == 2015
        assert manifestation_row["manifestation_pub_date"] == "2015-04-01"
        assert manifestation_row["manifestation_page_count"] == 352
        assert manifestation_row["manifestation_status"] == "available"

    rendered = output.getvalue()
    assert "New manifestation wizard" in rendered
    assert "Manifestation created:" in rendered


def test_text_browser_new_item_wizard_creates_item(driver_spec, tmp_path: Path) -> None:
    """
    Perform the test text browser new item wizard creates item operation under explicit file-format and conversion rules.

    Example:
        Exercise test text browser new item wizard creates item through a consuming regression::

            python -m pytest -q tests/surfaces/test_text_browser.py


    :param driver_spec: Value supplied for driver spec under the utility contract.
    :param tmp_path: Value supplied for tmp path under the utility contract.
    :return: None; the operation mutates state, writes output or performs cleanup in
        place.
    """
    db_path = tmp_path / "browser_new_item.sqlite"
    output = io.StringIO()

    with Database(
        metadata={"database_path": str(db_path)},
        db_type=driver_spec.db_type,
        create=True,
        backup=False,
        storage_startup_on_add=False,
    ) as db:
        manifestation_row = Row.from_idless_row_dict(
            db,
            row_dict={"manifestation_format_detail": "EPUB"},
            table="manifestations",
        )
        manifestation_id = int(manifestation_row["manifestation_id"])

        input_stream = io.StringIO(
            "\n".join(
                [
                    str(manifestation_id),
                    "scanned",
                    "ebook",
                    "/library/primary",
                    "INV-0001",
                    "2022-02-03",
                    "2022-02-03",
                    "import",
                    "bulk migration",
                    "/mnt/books/example.epub",
                    "legacy_share",
                    "2022-06-01",
                    "1299.5",
                    "active",
                    "good",
                    "",
                ]
            )
            + "\n"
        )
        shell = TextDatabaseBrowser(db, input=input_stream, output=output)
        assert shell.run_commands(["add item"]) == 0

        rows = db.search("items", "item_inventory_code", "INV-0001")
        assert rows
        item_row = rows[0]
        assert int(item_row["item_manifestation_id"]) == manifestation_id
        assert item_row["item_type"] == "ebook"
        assert item_row["item_location"] == "/library/primary"
        assert item_row["item_source"] == "import"
        assert item_row["item_lifecycle_status"] == "active"
        assert item_row["item_condition"] == "good"
        assert float(item_row["item_acquired_price_minor"]) == 1299.5
        assert item_row["item_original_date"] is not None

    rendered = output.getvalue()
    assert "New item wizard" in rendered
    assert "Item created:" in rendered


def test_text_browser_new_item_invalid_manifestation_id_rejected(driver_spec, tmp_path: Path) -> None:
    """
    Perform the test text browser new item invalid manifestation id rejected operation under explicit file-format and conversion rules.

    Example:
        Exercise test text browser new item invalid manifestation id rejected through a consuming regression::

            python -m pytest -q tests/surfaces/test_text_browser.py


    :param driver_spec: Value supplied for driver spec under the utility contract.
    :param tmp_path: Value supplied for tmp path under the utility contract.
    :return: None; the operation mutates state, writes output or performs cleanup in
        place.
    """
    db_path = tmp_path / "browser_new_item_invalid.sqlite"
    output = io.StringIO()
    input_stream = io.StringIO("not-an-int\n")
    with Database(
        metadata={"database_path": str(db_path)},
        db_type=driver_spec.db_type,
        create=True,
        backup=False,
        storage_startup_on_add=False,
    ) as db:
        shell = TextDatabaseBrowser(db, input=input_stream, output=output)
        with pytest.raises(ValueError):
            shell.execute_line("add item")


def test_text_browser_new_item_legacy_alias_still_works(driver_spec, tmp_path: Path) -> None:
    """
    Perform the test text browser new item legacy alias still works operation under explicit file-format and conversion rules.

    Example:
        Exercise test text browser new item legacy alias still works through a consuming regression::

            python -m pytest -q tests/surfaces/test_text_browser.py


    :param driver_spec: Value supplied for driver spec under the utility contract.
    :param tmp_path: Value supplied for tmp path under the utility contract.
    :return: None; the operation mutates state, writes output or performs cleanup in
        place.
    """
    db_path = tmp_path / "browser_new_item_legacy.sqlite"
    output = io.StringIO()
    input_stream = io.StringIO(
        "\n".join(
            [
                "",
                "",
                "",
                "",
                "LEG-ITEM-1",
                "",
                "",
                "",
                "",
                "",
                "",
                "",
                "",
                "",
                "",
                "",
            ]
        )
        + "\n"
    )
    with Database(
        metadata={"database_path": str(db_path)},
        db_type=driver_spec.db_type,
        create=True,
        backup=False,
        storage_startup_on_add=False,
    ) as db:
        shell = TextDatabaseBrowser(db, input=input_stream, output=output)
        assert shell.run_commands(["new-item"]) == 0
        rows = db.search("items", "item_inventory_code", "LEG-ITEM-1")
        assert rows


def test_text_browser_new_tag_wizard_creates_tag_or_label(driver_spec, tmp_path: Path) -> None:
    """
    Perform the test text browser new tag wizard creates tag or label operation under explicit file-format and conversion rules.

    Example:
        Exercise test text browser new tag wizard creates tag or label through a consuming regression::

            python -m pytest -q tests/surfaces/test_text_browser.py


    :param driver_spec: Value supplied for driver spec under the utility contract.
    :param tmp_path: Value supplied for tmp path under the utility contract.
    :return: None; the operation mutates state, writes output or performs cleanup in
        place.
    """
    db_path = tmp_path / "browser_new_tag.sqlite"
    output = io.StringIO()
    input_stream = io.StringIO(
        "\n".join(
            [
                "Space Opera",
                "Retro SF shelf marker",
                "",
            ]
        )
        + "\n"
    )

    with Database(
        metadata={"database_path": str(db_path)},
        db_type=driver_spec.db_type,
        create=True,
        backup=False,
        storage_startup_on_add=False,
    ) as db:
        shell = TextDatabaseBrowser(db, input=input_stream, output=output)
        assert shell.run_commands(["add tag"]) == 0

        tag_table, rows = _search_tag_rows(db, "Space Opera")
        assert rows
        row = rows[0]
        if tag_table == "tags":
            assert row["tag"] == "Space Opera"
            assert row["tag_description"] == "Retro SF shelf marker"
        else:
            assert row["label_text"] == "Space Opera"
            assert row["label_description"] == "Retro SF shelf marker"

    rendered = output.getvalue()
    assert "New tag wizard" in rendered
    assert "Tag created:" in rendered


def test_text_browser_new_tag_blank_rejected(driver_spec, tmp_path: Path) -> None:
    """
    Perform the test text browser new tag blank rejected operation under explicit file-format and conversion rules.

    Example:
        Exercise test text browser new tag blank rejected through a consuming regression::

            python -m pytest -q tests/surfaces/test_text_browser.py


    :param driver_spec: Value supplied for driver spec under the utility contract.
    :param tmp_path: Value supplied for tmp path under the utility contract.
    :return: None; the operation mutates state, writes output or performs cleanup in
        place.
    """
    db_path = tmp_path / "browser_new_tag_blank.sqlite"
    output = io.StringIO()
    input_stream = io.StringIO("\n")
    with Database(
        metadata={"database_path": str(db_path)},
        db_type=driver_spec.db_type,
        create=True,
        backup=False,
        storage_startup_on_add=False,
    ) as db:
        shell = TextDatabaseBrowser(db, input=input_stream, output=output)
        with pytest.raises(ValueError):
            shell.execute_line("add tag")


def test_text_browser_new_tag_legacy_alias_still_works(driver_spec, tmp_path: Path) -> None:
    """
    Perform the test text browser new tag legacy alias still works operation under explicit file-format and conversion rules.

    Example:
        Exercise test text browser new tag legacy alias still works through a consuming regression::

            python -m pytest -q tests/surfaces/test_text_browser.py


    :param driver_spec: Value supplied for driver spec under the utility contract.
    :param tmp_path: Value supplied for tmp path under the utility contract.
    :return: None; the operation mutates state, writes output or performs cleanup in
        place.
    """
    db_path = tmp_path / "browser_new_tag_legacy.sqlite"
    output = io.StringIO()
    input_stream = io.StringIO(
        "\n".join(
            [
                "Legacy Tag",
                "",
                "",
            ]
        )
        + "\n"
    )
    with Database(
        metadata={"database_path": str(db_path)},
        db_type=driver_spec.db_type,
        create=True,
        backup=False,
        storage_startup_on_add=False,
    ) as db:
        shell = TextDatabaseBrowser(db, input=input_stream, output=output)
        assert shell.run_commands(["new-tag"]) == 0

        _tag_table, rows = _search_tag_rows(db, "Legacy Tag")
        assert rows


def test_text_browser_new_note_wizard_creates_note(driver_spec, tmp_path: Path) -> None:
    """
    Perform the test text browser new note wizard creates note operation under explicit file-format and conversion rules.

    Example:
        Exercise test text browser new note wizard creates note through a consuming regression::

            python -m pytest -q tests/surfaces/test_text_browser.py


    :param driver_spec: Value supplied for driver spec under the utility contract.
    :param tmp_path: Value supplied for tmp path under the utility contract.
    :return: None; the operation mutates state, writes output or performs cleanup in
        place.
    """
    db_path = tmp_path / "browser_new_note.sqlite"
    output = io.StringIO()
    input_stream = io.StringIO(
        "\n".join(
            [
                "Imported from handwritten card index.",
                "",
            ]
        )
        + "\n"
    )

    with Database(
        metadata={"database_path": str(db_path)},
        db_type=driver_spec.db_type,
        create=True,
        backup=False,
        storage_startup_on_add=False,
    ) as db:
        shell = TextDatabaseBrowser(db, input=input_stream, output=output)
        assert shell.run_commands(["add note"]) == 0

        rows = db.search("notes", "note", "Imported from handwritten card index.")
        assert rows

    rendered = output.getvalue()
    assert "New note wizard" in rendered
    assert "Note created:" in rendered


def test_text_browser_new_note_blank_rejected(driver_spec, tmp_path: Path) -> None:
    """
    Perform the test text browser new note blank rejected operation under explicit file-format and conversion rules.

    Example:
        Exercise test text browser new note blank rejected through a consuming regression::

            python -m pytest -q tests/surfaces/test_text_browser.py


    :param driver_spec: Value supplied for driver spec under the utility contract.
    :param tmp_path: Value supplied for tmp path under the utility contract.
    :return: None; the operation mutates state, writes output or performs cleanup in
        place.
    """
    db_path = tmp_path / "browser_new_note_blank.sqlite"
    output = io.StringIO()
    input_stream = io.StringIO("\n")
    with Database(
        metadata={"database_path": str(db_path)},
        db_type=driver_spec.db_type,
        create=True,
        backup=False,
        storage_startup_on_add=False,
    ) as db:
        shell = TextDatabaseBrowser(db, input=input_stream, output=output)
        with pytest.raises(ValueError):
            shell.execute_line("add note")


def test_text_browser_new_note_legacy_alias_still_works(driver_spec, tmp_path: Path) -> None:
    """
    Perform the test text browser new note legacy alias still works operation under explicit file-format and conversion rules.

    Example:
        Exercise test text browser new note legacy alias still works through a consuming regression::

            python -m pytest -q tests/surfaces/test_text_browser.py


    :param driver_spec: Value supplied for driver spec under the utility contract.
    :param tmp_path: Value supplied for tmp path under the utility contract.
    :return: None; the operation mutates state, writes output or performs cleanup in
        place.
    """
    db_path = tmp_path / "browser_new_note_legacy.sqlite"
    output = io.StringIO()
    input_stream = io.StringIO(
        "\n".join(
            [
                "Legacy note entry",
                "",
            ]
        )
        + "\n"
    )
    with Database(
        metadata={"database_path": str(db_path)},
        db_type=driver_spec.db_type,
        create=True,
        backup=False,
        storage_startup_on_add=False,
    ) as db:
        shell = TextDatabaseBrowser(db, input=input_stream, output=output)
        assert shell.run_commands(["new-note"]) == 0
        rows = db.search("notes", "note", "Legacy note entry")
        assert rows


def test_text_browser_link_links_unlink_note_and_work(driver_spec, tmp_path: Path) -> None:
    """
    Perform the test text browser link links unlink note and work operation under explicit file-format and conversion rules.

    Example:
        Exercise test text browser link links unlink note and work through a consuming regression::

            python -m pytest -q tests/surfaces/test_text_browser.py


    :param driver_spec: Value supplied for driver spec under the utility contract.
    :param tmp_path: Value supplied for tmp path under the utility contract.
    :return: None; the operation mutates state, writes output or performs cleanup in
        place.
    """
    db_path = tmp_path / "browser_link_note_work.sqlite"
    output = io.StringIO()

    with Database(
        metadata={"database_path": str(db_path)},
        db_type=driver_spec.db_type,
        create=True,
        backup=False,
        storage_startup_on_add=False,
    ) as db:
        note_row = Row.from_idless_row_dict(
            db,
            row_dict={"note": "Primary source confirmed."},
            table="notes",
        )
        work_row = Row.from_idless_row_dict(
            db,
            row_dict={
                "work_title": "The Left Hand of Darkness",
                "work_canonical_title": "The Left Hand of Darkness",
                "work_sort_title": "The Left Hand of Darkness",
            },
            table="works",
        )

        shell = TextDatabaseBrowser(db, output=output)
        assert shell.execute_line(
            "link note {} work {} --priority 0 --set scratch=manual_link".format(
                note_row["note_id"],
                work_row["work_id"],
            )
        )

        linked_notes = db.get_interlinked_rows(target_row=work_row, secondary_table="notes")
        assert any(int(row["note_id"]) == int(note_row["note_id"]) for row in linked_notes)
        link_row = db.get_interlink_row(primary_row=note_row, secondary_row=work_row)
        assert link_row is not None
        assert link_row["note_work_link_scratch"] == "manual_link"

        assert shell.execute_line("links work {} note".format(work_row["work_id"]))
        assert shell.execute_line("unlink work {} note {}".format(work_row["work_id"], note_row["note_id"]))

        linked_notes_after = db.get_interlinked_rows(target_row=work_row, secondary_table="notes")
        assert not linked_notes_after

    rendered = output.getvalue()
    assert "Link created:" in rendered
    assert "Linked notes rows" in rendered
    assert "#{} | Primary source confirmed.".format(note_row["note_id"]) in rendered
    assert "Unlinked" in rendered


def test_text_browser_link_rejects_unknown_table(driver_spec, tmp_path: Path) -> None:
    """
    Perform the test text browser link rejects unknown table operation under explicit file-format and conversion rules.

    Example:
        Exercise test text browser link rejects unknown table through a consuming regression::

            python -m pytest -q tests/surfaces/test_text_browser.py


    :param driver_spec: Value supplied for driver spec under the utility contract.
    :param tmp_path: Value supplied for tmp path under the utility contract.
    :return: None; the operation mutates state, writes output or performs cleanup in
        place.
    """
    db_path = tmp_path / "browser_link_invalid.sqlite"
    output = io.StringIO()

    with Database(
        metadata={"database_path": str(db_path)},
        db_type=driver_spec.db_type,
        create=True,
        backup=False,
        storage_startup_on_add=False,
    ) as db:
        note_row = Row.from_idless_row_dict(
            db,
            row_dict={"note": "Link failure test note"},
            table="notes",
        )
        shell = TextDatabaseBrowser(db, output=output)
        with pytest.raises(ValueError):
            shell.execute_line("link unknown_table 1 note {}".format(note_row["note_id"]))


def test_text_browser_link_rejects_invalid_set_field_with_guidance(driver_spec, tmp_path: Path) -> None:
    """
    Perform the test text browser link rejects invalid set field with guidance operation under explicit file-format and conversion rules.

    Example:
        Exercise test text browser link rejects invalid set field with guidance through a consuming regression::

            python -m pytest -q tests/surfaces/test_text_browser.py


    :param driver_spec: Value supplied for driver spec under the utility contract.
    :param tmp_path: Value supplied for tmp path under the utility contract.
    :return: None; the operation mutates state, writes output or performs cleanup in
        place.
    """
    db_path = tmp_path / "browser_link_invalid_set.sqlite"
    output = io.StringIO()

    with Database(
        metadata={"database_path": str(db_path)},
        db_type=driver_spec.db_type,
        create=True,
        backup=False,
        storage_startup_on_add=False,
    ) as db:
        note_row = Row.from_idless_row_dict(
            db,
            row_dict={"note": "Link invalid field note"},
            table="notes",
        )
        work_row = Row.from_idless_row_dict(
            db,
            row_dict={
                "work_title": "Invalid Set Field Work",
                "work_canonical_title": "Invalid Set Field Work",
                "work_sort_title": "Invalid Set Field Work",
            },
            table="works",
        )

        shell = TextDatabaseBrowser(db, output=output)
        with pytest.raises(ValueError, match="Valid --set fields"):
            shell.execute_line(
                "link note {} work {} --set not_a_field=1".format(
                    note_row["note_id"],
                    work_row["work_id"],
                )
            )


def test_text_browser_link_supports_to_sugar_syntax(driver_spec, tmp_path: Path) -> None:
    """
    Perform the test text browser link supports to sugar syntax operation under explicit file-format and conversion rules.

    Example:
        Exercise test text browser link supports to sugar syntax through a consuming regression::

            python -m pytest -q tests/surfaces/test_text_browser.py


    :param driver_spec: Value supplied for driver spec under the utility contract.
    :param tmp_path: Value supplied for tmp path under the utility contract.
    :return: None; the operation mutates state, writes output or performs cleanup in
        place.
    """
    db_path = tmp_path / "browser_link_to_sugar.sqlite"
    output = io.StringIO()

    with Database(
        metadata={"database_path": str(db_path)},
        db_type=driver_spec.db_type,
        create=True,
        backup=False,
        storage_startup_on_add=False,
    ) as db:
        note_row = Row.from_idless_row_dict(
            db,
            row_dict={"note": "Sugar syntax note"},
            table="notes",
        )
        work_row = Row.from_idless_row_dict(
            db,
            row_dict={
                "work_title": "Sugar Syntax Work",
                "work_canonical_title": "Sugar Syntax Work",
                "work_sort_title": "Sugar Syntax Work",
            },
            table="works",
        )

        shell = TextDatabaseBrowser(db, output=output)
        assert shell.execute_line(
            "link note {} to work {} --priority 0 --set scratch=sugar".format(
                note_row["note_id"],
                work_row["work_id"],
            )
        )

        link_row = db.get_interlink_row(primary_row=note_row, secondary_row=work_row)
        assert link_row is not None
        assert link_row["note_work_link_scratch"] == "sugar"


def test_text_browser_link_unlink_links_support_compact_refs(driver_spec, tmp_path: Path) -> None:
    """
    Perform the test text browser link unlink links support compact refs operation under explicit file-format and conversion rules.

    Example:
        Exercise test text browser link unlink links support compact refs through a consuming regression::

            python -m pytest -q tests/surfaces/test_text_browser.py


    :param driver_spec: Value supplied for driver spec under the utility contract.
    :param tmp_path: Value supplied for tmp path under the utility contract.
    :return: None; the operation mutates state, writes output or performs cleanup in
        place.
    """
    db_path = tmp_path / "browser_link_compact_refs.sqlite"
    output = io.StringIO()

    with Database(
        metadata={"database_path": str(db_path)},
        db_type=driver_spec.db_type,
        create=True,
        backup=False,
        storage_startup_on_add=False,
    ) as db:
        note_row = Row.from_idless_row_dict(
            db,
            row_dict={"note": "Compact ref link note"},
            table="notes",
        )
        work_row = Row.from_idless_row_dict(
            db,
            row_dict={
                "work_title": "Compact Ref Link Work",
                "work_canonical_title": "Compact Ref Link Work",
                "work_sort_title": "Compact Ref Link Work",
            },
            table="works",
        )

        shell = TextDatabaseBrowser(db, output=output)
        assert shell.execute_line("link note:{} to work:{}".format(note_row["note_id"], work_row["work_id"]))
        assert shell.execute_line("links work:{} note".format(work_row["work_id"]))
        assert shell.execute_line("unlink work:{} note:{}".format(work_row["work_id"], note_row["note_id"]))

        linked_notes_after = db.get_interlinked_rows(target_row=work_row, secondary_table="notes")
        assert not linked_notes_after

    rendered = output.getvalue()
    assert "Link created:" in rendered
    assert "Linked notes rows" in rendered
    assert "#{} | Compact ref link note".format(note_row["note_id"]) in rendered
    assert "Unlinked" in rendered


def test_text_browser_note_on_creates_and_links_note(driver_spec, tmp_path: Path) -> None:
    """
    Perform the test text browser note on creates and links note operation under explicit file-format and conversion rules.

    Example:
        Exercise test text browser note on creates and links note through a consuming regression::

            python -m pytest -q tests/surfaces/test_text_browser.py


    :param driver_spec: Value supplied for driver spec under the utility contract.
    :param tmp_path: Value supplied for tmp path under the utility contract.
    :return: None; the operation mutates state, writes output or performs cleanup in
        place.
    """
    db_path = tmp_path / "browser_note_on.sqlite"
    output = io.StringIO()

    with Database(
        metadata={"database_path": str(db_path)},
        db_type=driver_spec.db_type,
        create=True,
        backup=False,
        storage_startup_on_add=False,
    ) as db:
        work_row = Row.from_idless_row_dict(
            db,
            row_dict={
                "work_title": "Note On Work",
                "work_canonical_title": "Note On Work",
                "work_sort_title": "Note On Work",
            },
            table="works",
        )

        shell = TextDatabaseBrowser(db, output=output)
        assert shell.execute_line("note-on works {} \"Curated from archive source\"".format(work_row["work_id"]))

        note_rows = db.search("notes", "note", "Curated from archive source")
        assert note_rows
        note_row = note_rows[0]
        link_row = db.get_interlink_row(primary_row=note_row, secondary_row=work_row)
        assert link_row is not None

    rendered = output.getvalue()
    assert "Note linked:" in rendered


def test_text_browser_note_on_accepts_singular_table_token(driver_spec, tmp_path: Path) -> None:
    """
    Perform the test text browser note on accepts singular table token operation under explicit file-format and conversion rules.

    Example:
        Exercise test text browser note on accepts singular table token through a consuming regression::

            python -m pytest -q tests/surfaces/test_text_browser.py


    :param driver_spec: Value supplied for driver spec under the utility contract.
    :param tmp_path: Value supplied for tmp path under the utility contract.
    :return: None; the operation mutates state, writes output or performs cleanup in
        place.
    """
    db_path = tmp_path / "browser_note_on_singular.sqlite"
    output = io.StringIO()
    with Database(
        metadata={"database_path": str(db_path)},
        db_type=driver_spec.db_type,
        create=True,
        backup=False,
        storage_startup_on_add=False,
    ) as db:
        work_row = Row.from_idless_row_dict(
            db,
            row_dict={
                "work_title": "Note On Singular Work",
                "work_canonical_title": "Note On Singular Work",
                "work_sort_title": "Note On Singular Work",
            },
            table="works",
        )

        shell = TextDatabaseBrowser(db, output=output)
        assert shell.execute_line("note-on work {} \"Added via singular table token\"".format(work_row["work_id"]))

        note_rows = db.search("notes", "note", "Added via singular table token")
        assert note_rows
        note_row = note_rows[0]
        link_row = db.get_interlink_row(primary_row=note_row, secondary_row=work_row)
        assert link_row is not None


def test_text_browser_note_on_accepts_compact_table_id(driver_spec, tmp_path: Path) -> None:
    """
    Perform the test text browser note on accepts compact table id operation under explicit file-format and conversion rules.

    Example:
        Exercise test text browser note on accepts compact table id through a consuming regression::

            python -m pytest -q tests/surfaces/test_text_browser.py


    :param driver_spec: Value supplied for driver spec under the utility contract.
    :param tmp_path: Value supplied for tmp path under the utility contract.
    :return: None; the operation mutates state, writes output or performs cleanup in
        place.
    """
    db_path = tmp_path / "browser_note_on_compact.sqlite"
    output = io.StringIO()
    with Database(
        metadata={"database_path": str(db_path)},
        db_type=driver_spec.db_type,
        create=True,
        backup=False,
        storage_startup_on_add=False,
    ) as db:
        work_row = Row.from_idless_row_dict(
            db,
            row_dict={
                "work_title": "Note On Compact Work",
                "work_canonical_title": "Note On Compact Work",
                "work_sort_title": "Note On Compact Work",
            },
            table="works",
        )

        shell = TextDatabaseBrowser(db, output=output)
        assert shell.execute_line(
            "note-on work:{} \"Added via compact table:id token\"".format(work_row["work_id"])
        )

        note_rows = db.search("notes", "note", "Added via compact table:id token")
        assert note_rows
        note_row = note_rows[0]
        link_row = db.get_interlink_row(primary_row=note_row, secondary_row=work_row)
        assert link_row is not None


def test_text_browser_note_on_rejects_bad_id(driver_spec, tmp_path: Path) -> None:
    """
    Perform the test text browser note on rejects bad id operation under explicit file-format and conversion rules.

    Example:
        Exercise test text browser note on rejects bad id through a consuming regression::

            python -m pytest -q tests/surfaces/test_text_browser.py


    :param driver_spec: Value supplied for driver spec under the utility contract.
    :param tmp_path: Value supplied for tmp path under the utility contract.
    :return: None; the operation mutates state, writes output or performs cleanup in
        place.
    """
    db_path = tmp_path / "browser_note_on_bad_id.sqlite"
    output = io.StringIO()
    with Database(
        metadata={"database_path": str(db_path)},
        db_type=driver_spec.db_type,
        create=True,
        backup=False,
        storage_startup_on_add=False,
    ) as db:
        shell = TextDatabaseBrowser(db, output=output)
        with pytest.raises(ValueError):
            shell.execute_line("note-on works abc \"invalid id\"")


def test_text_browser_on_note_creates_and_links_note(driver_spec, tmp_path: Path) -> None:
    """
    Perform the test text browser on note creates and links note operation under explicit file-format and conversion rules.

    Example:
        Exercise test text browser on note creates and links note through a consuming regression::

            python -m pytest -q tests/surfaces/test_text_browser.py


    :param driver_spec: Value supplied for driver spec under the utility contract.
    :param tmp_path: Value supplied for tmp path under the utility contract.
    :return: None; the operation mutates state, writes output or performs cleanup in
        place.
    """
    db_path = tmp_path / "browser_on_note.sqlite"
    output = io.StringIO()

    with Database(
        metadata={"database_path": str(db_path)},
        db_type=driver_spec.db_type,
        create=True,
        backup=False,
        storage_startup_on_add=False,
    ) as db:
        work_row = Row.from_idless_row_dict(
            db,
            row_dict={
                "work_title": "On Note Work",
                "work_canonical_title": "On Note Work",
                "work_sort_title": "On Note Work",
            },
            table="works",
        )
        shell = TextDatabaseBrowser(db, output=output)
        assert shell.execute_line("on work {} note \"Curated from archive source\"".format(work_row["work_id"]))

        note_rows = db.search("notes", "note", "Curated from archive source")
        assert note_rows
        note_row = note_rows[0]
        link_row = db.get_interlink_row(primary_row=note_row, secondary_row=work_row)
        assert link_row is not None

    assert "Note linked:" in output.getvalue()


def test_text_browser_on_note_subcommand_style(driver_spec, tmp_path: Path) -> None:
    """
    Perform the test text browser on note subcommand style operation under explicit file-format and conversion rules.

    Example:
        Exercise test text browser on note subcommand style through a consuming regression::

            python -m pytest -q tests/surfaces/test_text_browser.py


    :param driver_spec: Value supplied for driver spec under the utility contract.
    :param tmp_path: Value supplied for tmp path under the utility contract.
    :return: None; the operation mutates state, writes output or performs cleanup in
        place.
    """
    db_path = tmp_path / "browser_on_note_subcommand.sqlite"
    output = io.StringIO()

    with Database(
        metadata={"database_path": str(db_path)},
        db_type=driver_spec.db_type,
        create=True,
        backup=False,
        storage_startup_on_add=False,
    ) as db:
        work_row = Row.from_idless_row_dict(
            db,
            row_dict={
                "work_title": "On Note Subcommand Work",
                "work_canonical_title": "On Note Subcommand Work",
                "work_sort_title": "On Note Subcommand Work",
            },
            table="works",
        )
        shell = TextDatabaseBrowser(db, output=output)
        assert shell.execute_line("on note work:{} \"Subcommand note path\"".format(work_row["work_id"]))

        note_rows = db.search("notes", "note", "Subcommand note path")
        assert note_rows
        note_row = note_rows[0]
        link_row = db.get_interlink_row(primary_row=note_row, secondary_row=work_row)
        assert link_row is not None


def test_text_browser_on_tag_creates_and_links_tag(driver_spec, tmp_path: Path) -> None:
    """
    Perform the test text browser on tag creates and links tag operation under explicit file-format and conversion rules.

    Example:
        Exercise test text browser on tag creates and links tag through a consuming regression::

            python -m pytest -q tests/surfaces/test_text_browser.py


    :param driver_spec: Value supplied for driver spec under the utility contract.
    :param tmp_path: Value supplied for tmp path under the utility contract.
    :return: None; the operation mutates state, writes output or performs cleanup in
        place.
    """
    db_path = tmp_path / "browser_on_tag.sqlite"
    output = io.StringIO()

    with Database(
        metadata={"database_path": str(db_path)},
        db_type=driver_spec.db_type,
        create=True,
        backup=False,
        storage_startup_on_add=False,
    ) as db:
        work_row = Row.from_idless_row_dict(
            db,
            row_dict={
                "work_title": "On Tag Work",
                "work_canonical_title": "On Tag Work",
                "work_sort_title": "On Tag Work",
            },
            table="works",
        )
        shell = TextDatabaseBrowser(db, output=output)
        assert shell.execute_line("on works {} tag \"Speculative Fiction\"".format(work_row["work_id"]))

        _tag_table, tag_rows = _search_tag_rows(db, "Speculative Fiction")
        assert tag_rows
        tag_row = tag_rows[0]
        link_row = db.get_interlink_row(primary_row=tag_row, secondary_row=work_row)
        assert link_row is not None

    rendered = output.getvalue()
    assert "Tag linked:" in rendered


def test_text_browser_on_tag_supports_multiple_values(driver_spec, tmp_path: Path) -> None:
    """
    Perform the test text browser on tag supports multiple values operation under explicit file-format and conversion rules.

    Example:
        Exercise test text browser on tag supports multiple values through a consuming regression::

            python -m pytest -q tests/surfaces/test_text_browser.py


    :param driver_spec: Value supplied for driver spec under the utility contract.
    :param tmp_path: Value supplied for tmp path under the utility contract.
    :return: None; the operation mutates state, writes output or performs cleanup in
        place.
    """
    db_path = tmp_path / "browser_on_tag_multiple_values.sqlite"
    output = io.StringIO()

    with Database(
        metadata={"database_path": str(db_path)},
        db_type=driver_spec.db_type,
        create=True,
        backup=False,
        storage_startup_on_add=False,
    ) as db:
        work_row = Row.from_idless_row_dict(
            db,
            row_dict={
                "work_title": "On Tag Multi Work",
                "work_canonical_title": "On Tag Multi Work",
                "work_sort_title": "On Tag Multi Work",
            },
            table="works",
        )
        shell = TextDatabaseBrowser(db, output=output)
        assert shell.execute_line("on works {} tag \"testing\" \"fish\" \"chips\"".format(work_row["work_id"]))

        expected = ["testing", "fish", "chips"]
        for tag_text in expected:
            _tag_table, rows = _search_tag_rows(db, tag_text)
            assert rows
            tag_row = rows[0]
            link_row = db.get_interlink_row(primary_row=tag_row, secondary_row=work_row)
            assert link_row is not None


def test_text_browser_on_tag_supports_csv_values(driver_spec, tmp_path: Path) -> None:
    """
    Perform the test text browser on tag supports csv values operation under explicit file-format and conversion rules.

    Example:
        Exercise test text browser on tag supports csv values through a consuming regression::

            python -m pytest -q tests/surfaces/test_text_browser.py


    :param driver_spec: Value supplied for driver spec under the utility contract.
    :param tmp_path: Value supplied for tmp path under the utility contract.
    :return: None; the operation mutates state, writes output or performs cleanup in
        place.
    """
    db_path = tmp_path / "browser_on_tag_csv_values.sqlite"
    output = io.StringIO()

    with Database(
        metadata={"database_path": str(db_path)},
        db_type=driver_spec.db_type,
        create=True,
        backup=False,
        storage_startup_on_add=False,
    ) as db:
        work_row = Row.from_idless_row_dict(
            db,
            row_dict={
                "work_title": "On Tag CSV Work",
                "work_canonical_title": "On Tag CSV Work",
                "work_sort_title": "On Tag CSV Work",
            },
            table="works",
        )
        shell = TextDatabaseBrowser(db, output=output)
        assert shell.execute_line("on works {} tag \"testing,fish,chips,beans\"".format(work_row["work_id"]))

        expected = ["testing", "fish", "chips", "beans"]
        for tag_text in expected:
            _tag_table, rows = _search_tag_rows(db, tag_text)
            assert rows
            tag_row = rows[0]
            link_row = db.get_interlink_row(primary_row=tag_row, secondary_row=work_row)
            assert link_row is not None


def test_text_browser_on_tag_supports_compact_target_and_unquoted_csv(driver_spec, tmp_path: Path) -> None:
    """
    Perform the test text browser on tag supports compact target and unquoted csv operation under explicit file-format and conversion rules.

    Example:
        Exercise test text browser on tag supports compact target and unquoted csv through a consuming regression::

            python -m pytest -q tests/surfaces/test_text_browser.py


    :param driver_spec: Value supplied for driver spec under the utility contract.
    :param tmp_path: Value supplied for tmp path under the utility contract.
    :return: None; the operation mutates state, writes output or performs cleanup in
        place.
    """
    db_path = tmp_path / "browser_on_tag_compact_and_csv.sqlite"
    output = io.StringIO()

    with Database(
        metadata={"database_path": str(db_path)},
        db_type=driver_spec.db_type,
        create=True,
        backup=False,
        storage_startup_on_add=False,
    ) as db:
        work_row = Row.from_idless_row_dict(
            db,
            row_dict={
                "work_title": "On Tag Compact CSV Work",
                "work_canonical_title": "On Tag Compact CSV Work",
                "work_sort_title": "On Tag Compact CSV Work",
            },
            table="works",
        )
        shell = TextDatabaseBrowser(db, output=output)
        assert shell.execute_line("on work:{} tag fish,chips,sauce".format(work_row["work_id"]))

        expected = ["fish", "chips", "sauce"]
        for tag_text in expected:
            _tag_table, rows = _search_tag_rows(db, tag_text)
            assert rows
            tag_row = rows[0]
            link_row = db.get_interlink_row(primary_row=tag_row, secondary_row=work_row)
            assert link_row is not None


def test_text_browser_on_legacy_compact_target_kind_then_csv_values(driver_spec, tmp_path: Path) -> None:
    """
    Perform the test text browser on legacy compact target kind then csv values operation under explicit file-format and conversion rules.

    Example:
        Exercise test text browser on legacy compact target kind then csv values through a consuming regression::

            python -m pytest -q tests/surfaces/test_text_browser.py


    :param driver_spec: Value supplied for driver spec under the utility contract.
    :param tmp_path: Value supplied for tmp path under the utility contract.
    :return: None; the operation mutates state, writes output or performs cleanup in
        place.
    """
    db_path = tmp_path / "browser_on_legacy_compact_kind_then_csv.sqlite"
    output = io.StringIO()

    with Database(
        metadata={"database_path": str(db_path)},
        db_type=driver_spec.db_type,
        create=True,
        backup=False,
        storage_startup_on_add=False,
    ) as db:
        work_row = Row.from_idless_row_dict(
            db,
            row_dict={
                "work_title": "On Legacy Compact CSV Work",
                "work_canonical_title": "On Legacy Compact CSV Work",
                "work_sort_title": "On Legacy Compact CSV Work",
            },
            table="works",
        )
        shell = TextDatabaseBrowser(db, output=output)
        # Keep legacy ordering support: on <target> <kind> <csv...>
        assert shell.execute_line("on work:{} tag fish,sausage,pies".format(work_row["work_id"]))

        expected = ["fish", "sausage", "pies"]
        for tag_text in expected:
            _tag_table, rows = _search_tag_rows(db, tag_text)
            assert rows
            tag_row = rows[0]
            link_row = db.get_interlink_row(primary_row=tag_row, secondary_row=work_row)
            assert link_row is not None


def test_text_browser_on_tag_subcommand_style(driver_spec, tmp_path: Path) -> None:
    """
    Perform the test text browser on tag subcommand style operation under explicit file-format and conversion rules.

    Example:
        Exercise test text browser on tag subcommand style through a consuming regression::

            python -m pytest -q tests/surfaces/test_text_browser.py


    :param driver_spec: Value supplied for driver spec under the utility contract.
    :param tmp_path: Value supplied for tmp path under the utility contract.
    :return: None; the operation mutates state, writes output or performs cleanup in
        place.
    """
    db_path = tmp_path / "browser_on_tag_subcommand.sqlite"
    output = io.StringIO()

    with Database(
        metadata={"database_path": str(db_path)},
        db_type=driver_spec.db_type,
        create=True,
        backup=False,
        storage_startup_on_add=False,
    ) as db:
        work_row = Row.from_idless_row_dict(
            db,
            row_dict={
                "work_title": "On Tag Subcommand Work",
                "work_canonical_title": "On Tag Subcommand Work",
                "work_sort_title": "On Tag Subcommand Work",
            },
            table="works",
        )
        shell = TextDatabaseBrowser(db, output=output)
        assert shell.execute_line("on tag work:{} fish,chips,sauce".format(work_row["work_id"]))

        expected = ["fish", "chips", "sauce"]
        for tag_text in expected:
            _tag_table, rows = _search_tag_rows(db, tag_text)
            assert rows
            tag_row = rows[0]
            link_row = db.get_interlink_row(primary_row=tag_row, secondary_row=work_row)
            assert link_row is not None


def test_text_browser_on_tag_subcommand_supports_target_ranges(driver_spec, tmp_path: Path) -> None:
    """
    Perform the test text browser on tag subcommand supports target ranges operation under explicit file-format and conversion rules.

    Example:
        Exercise test text browser on tag subcommand supports target ranges through a consuming regression::

            python -m pytest -q tests/surfaces/test_text_browser.py


    :param driver_spec: Value supplied for driver spec under the utility contract.
    :param tmp_path: Value supplied for tmp path under the utility contract.
    :return: None; the operation mutates state, writes output or performs cleanup in
        place.
    """
    db_path = tmp_path / "browser_on_tag_target_ranges.sqlite"
    output = io.StringIO()

    with Database(
        metadata={"database_path": str(db_path)},
        db_type=driver_spec.db_type,
        create=True,
        backup=False,
        storage_startup_on_add=False,
    ) as db:
        work_rows = [
            Row.from_idless_row_dict(
                db,
                row_dict={
                    "work_title": "On Tag Range Work {}".format(i),
                    "work_canonical_title": "On Tag Range Work {}".format(i),
                    "work_sort_title": "On Tag Range Work {}".format(i),
                },
                table="works",
            )
            for i in range(1, 4)
        ]

        first_id = int(work_rows[0]["work_id"])
        last_id = int(work_rows[-1]["work_id"])
        shell = TextDatabaseBrowser(db, output=output)
        assert shell.execute_line("on tag work:{}-{} fish".format(first_id, last_id))

        _tag_table, rows = _search_tag_rows(db, "fish")
        assert rows
        tag_row = rows[0]

        for work_row in work_rows:
            link_row = db.get_interlink_row(primary_row=tag_row, secondary_row=work_row)
            assert link_row is not None


def test_text_browser_on_tag_bulk_atomic_rollback_on_error(monkeypatch, driver_spec, tmp_path: Path) -> None:
    """
    Perform the test text browser on tag bulk atomic rollback on error operation under explicit file-format and conversion rules.

    Example:
        Exercise test text browser on tag bulk atomic rollback on error through a consuming regression::

            python -m pytest -q tests/surfaces/test_text_browser.py


    :param monkeypatch: Value supplied for monkeypatch under the utility contract.
    :param driver_spec: Value supplied for driver spec under the utility contract.
    :param tmp_path: Value supplied for tmp path under the utility contract.
    :return: The normalized value, metadata record, path, stream result or collection
        described above.
    """
    db_path = tmp_path / "browser_on_tag_bulk_atomic_rollback.sqlite"
    output = io.StringIO()

    with Database(
        metadata={"database_path": str(db_path)},
        db_type=driver_spec.db_type,
        create=True,
        backup=False,
        storage_startup_on_add=False,
    ) as db:
        work_rows = [
            Row.from_idless_row_dict(
                db,
                row_dict={
                    "work_title": "On Atomic Work {}".format(i),
                    "work_canonical_title": "On Atomic Work {}".format(i),
                    "work_sort_title": "On Atomic Work {}".format(i),
                },
                table="works",
            )
            for i in range(1, 3)
        ]
        first_id = int(work_rows[0]["work_id"])
        second_id = int(work_rows[1]["work_id"])
        shell = TextDatabaseBrowser(db, output=output)

        original_link_one = on_commands._link_one_value
        call_count = {"n": 0}

        def _flaky_link(*args, **kwargs):
            """
            Perform the flaky link operation under explicit file-format and conversion rules.

            Example:
                Exercise test text browser on tag bulk atomic rollback on error. flaky link through a consuming regression::

                    python -m pytest -q tests/surfaces/test_text_browser.py


            :param args: Positional values forwarded to the compatibility implementation.
            :param kwargs: Keyword values forwarded to the compatibility implementation.
            :return: The normalized value, metadata record, path, stream result or collection
                described above.
            """
            call_count["n"] += 1
            if call_count["n"] == 2:
                raise RuntimeError("synthetic bulk failure")
            return original_link_one(*args, **kwargs)

        monkeypatch.setattr(on_commands, "_link_one_value", _flaky_link)

        with pytest.raises(ValueError, match="Bulk `on` aborted"):
            shell.execute_line("on tag work:{},{} fish".format(first_id, second_id))

        _tag_table, rows = _search_tag_rows(db, "fish")

        if rows:
            tag_row = rows[0]
            assert db.get_interlink_row(primary_row=tag_row, secondary_row=work_rows[0]) is None
            assert db.get_interlink_row(primary_row=tag_row, secondary_row=work_rows[1]) is None


def test_text_browser_on_tag_bulk_best_effort_keeps_successes(monkeypatch, driver_spec, tmp_path: Path) -> None:
    """
    Perform the test text browser on tag bulk best effort keeps successes operation under explicit file-format and conversion rules.

    Example:
        Exercise test text browser on tag bulk best effort keeps successes through a consuming regression::

            python -m pytest -q tests/surfaces/test_text_browser.py


    :param monkeypatch: Value supplied for monkeypatch under the utility contract.
    :param driver_spec: Value supplied for driver spec under the utility contract.
    :param tmp_path: Value supplied for tmp path under the utility contract.
    :return: The normalized value, metadata record, path, stream result or collection
        described above.
    """
    db_path = tmp_path / "browser_on_tag_bulk_best_effort.sqlite"
    output = io.StringIO()

    with Database(
        metadata={"database_path": str(db_path)},
        db_type=driver_spec.db_type,
        create=True,
        backup=False,
        storage_startup_on_add=False,
    ) as db:
        work_rows = [
            Row.from_idless_row_dict(
                db,
                row_dict={
                    "work_title": "On Best Effort Work {}".format(i),
                    "work_canonical_title": "On Best Effort Work {}".format(i),
                    "work_sort_title": "On Best Effort Work {}".format(i),
                },
                table="works",
            )
            for i in range(1, 3)
        ]
        first_id = int(work_rows[0]["work_id"])
        second_id = int(work_rows[1]["work_id"])
        shell = TextDatabaseBrowser(db, output=output)

        original_link_one = on_commands._link_one_value
        call_count = {"n": 0}

        def _flaky_link(*args, **kwargs):
            """
            Perform the flaky link operation under explicit file-format and conversion rules.

            Example:
                Exercise test text browser on tag bulk best effort keeps successes. flaky link through a consuming regression::

                    python -m pytest -q tests/surfaces/test_text_browser.py


            :param args: Positional values forwarded to the compatibility implementation.
            :param kwargs: Keyword values forwarded to the compatibility implementation.
            :return: The normalized value, metadata record, path, stream result or collection
                described above.
            """
            call_count["n"] += 1
            if call_count["n"] == 2:
                raise RuntimeError("synthetic best-effort failure")
            return original_link_one(*args, **kwargs)

        monkeypatch.setattr(on_commands, "_link_one_value", _flaky_link)

        assert shell.execute_line("on tag work:{},{} --best-effort fish".format(first_id, second_id))

        _tag_table, rows = _search_tag_rows(db, "fish")
        assert rows
        tag_row = rows[0]
        assert db.get_interlink_row(primary_row=tag_row, secondary_row=work_rows[0]) is not None
        assert db.get_interlink_row(primary_row=tag_row, secondary_row=work_rows[1]) is None


def test_text_browser_on_tag_selector_target_limit(monkeypatch, driver_spec, tmp_path: Path) -> None:
    """
    Perform the test text browser on tag selector target limit operation under explicit file-format and conversion rules.

    Example:
        Exercise test text browser on tag selector target limit through a consuming regression::

            python -m pytest -q tests/surfaces/test_text_browser.py


    :param monkeypatch: Value supplied for monkeypatch under the utility contract.
    :param driver_spec: Value supplied for driver spec under the utility contract.
    :param tmp_path: Value supplied for tmp path under the utility contract.
    :return: None; the operation mutates state, writes output or performs cleanup in
        place.
    """
    db_path = tmp_path / "browser_on_tag_selector_target_limit.sqlite"
    output = io.StringIO()

    with Database(
        metadata={"database_path": str(db_path)},
        db_type=driver_spec.db_type,
        create=True,
        backup=False,
        storage_startup_on_add=False,
    ) as db:
        work_rows = [
            Row.from_idless_row_dict(
                db,
                row_dict={
                    "work_title": "Selector Limit Work {}".format(i),
                    "work_canonical_title": "Selector Limit Work {}".format(i),
                    "work_sort_title": "Selector Limit Work {}".format(i),
                },
                table="works",
            )
            for i in range(1, 4)
        ]
        shell = TextDatabaseBrowser(db, output=output)
        monkeypatch.setattr(on_commands, "MAX_SELECTOR_TARGETS", 2)
        first_id = int(work_rows[0]["work_id"])
        second_id = int(work_rows[1]["work_id"])
        third_id = int(work_rows[2]["work_id"])
        with pytest.raises(ValueError, match="too many ids"):
            shell.execute_line("on tag work:{},{},{} fish".format(first_id, second_id, third_id))


def test_text_browser_on_tag_selector_range_limit(monkeypatch, driver_spec, tmp_path: Path) -> None:
    """
    Perform the test text browser on tag selector range limit operation under explicit file-format and conversion rules.

    Example:
        Exercise test text browser on tag selector range limit through a consuming regression::

            python -m pytest -q tests/surfaces/test_text_browser.py


    :param monkeypatch: Value supplied for monkeypatch under the utility contract.
    :param driver_spec: Value supplied for driver spec under the utility contract.
    :param tmp_path: Value supplied for tmp path under the utility contract.
    :return: None; the operation mutates state, writes output or performs cleanup in
        place.
    """
    db_path = tmp_path / "browser_on_tag_selector_range_limit.sqlite"
    output = io.StringIO()

    with Database(
        metadata={"database_path": str(db_path)},
        db_type=driver_spec.db_type,
        create=True,
        backup=False,
        storage_startup_on_add=False,
    ) as db:
        shell = TextDatabaseBrowser(db, output=output)
        monkeypatch.setattr(on_commands, "MAX_SELECTOR_RANGE_SPAN", 2)
        with pytest.raises(ValueError, match="too large"):
            shell.execute_line("on tag work:1-5 fish")


def test_text_browser_off_tag_subcommand_supports_batch_targets(driver_spec, tmp_path: Path) -> None:
    """
    Perform the test text browser off tag subcommand supports batch targets operation under explicit file-format and conversion rules.

    Example:
        Exercise test text browser off tag subcommand supports batch targets through a consuming regression::

            python -m pytest -q tests/surfaces/test_text_browser.py


    :param driver_spec: Value supplied for driver spec under the utility contract.
    :param tmp_path: Value supplied for tmp path under the utility contract.
    :return: None; the operation mutates state, writes output or performs cleanup in
        place.
    """
    db_path = tmp_path / "browser_off_tag_batch.sqlite"
    output = io.StringIO()

    with Database(
        metadata={"database_path": str(db_path)},
        db_type=driver_spec.db_type,
        create=True,
        backup=False,
        storage_startup_on_add=False,
    ) as db:
        work_rows = [
            Row.from_idless_row_dict(
                db,
                row_dict={
                    "work_title": "Off Tag Batch Work {}".format(i),
                    "work_canonical_title": "Off Tag Batch Work {}".format(i),
                    "work_sort_title": "Off Tag Batch Work {}".format(i),
                },
                table="works",
            )
            for i in range(1, 4)
        ]
        first_id = int(work_rows[0]["work_id"])
        last_id = int(work_rows[-1]["work_id"])

        shell = TextDatabaseBrowser(db, output=output)
        assert shell.execute_line("on tag work:{}-{} fish".format(first_id, last_id))
        assert shell.execute_line("off tag work:{},{} fish".format(first_id, last_id))

        _tag_table, rows = _search_tag_rows(db, "fish")
        assert rows
        tag_row = rows[0]

        assert db.get_interlink_row(primary_row=tag_row, secondary_row=work_rows[0]) is None
        assert db.get_interlink_row(primary_row=tag_row, secondary_row=work_rows[2]) is None
        assert db.get_interlink_row(primary_row=tag_row, secondary_row=work_rows[1]) is not None


def test_text_browser_off_tag_bulk_atomic_rollback_on_error(monkeypatch, driver_spec, tmp_path: Path) -> None:
    """
    Perform the test text browser off tag bulk atomic rollback on error operation under explicit file-format and conversion rules.

    Example:
        Exercise test text browser off tag bulk atomic rollback on error through a consuming regression::

            python -m pytest -q tests/surfaces/test_text_browser.py


    :param monkeypatch: Value supplied for monkeypatch under the utility contract.
    :param driver_spec: Value supplied for driver spec under the utility contract.
    :param tmp_path: Value supplied for tmp path under the utility contract.
    :return: The normalized value, metadata record, path, stream result or collection
        described above.
    """
    db_path = tmp_path / "browser_off_tag_bulk_atomic_rollback.sqlite"
    output = io.StringIO()

    with Database(
        metadata={"database_path": str(db_path)},
        db_type=driver_spec.db_type,
        create=True,
        backup=False,
        storage_startup_on_add=False,
    ) as db:
        work_rows = [
            Row.from_idless_row_dict(
                db,
                row_dict={
                    "work_title": "Off Atomic Work {}".format(i),
                    "work_canonical_title": "Off Atomic Work {}".format(i),
                    "work_sort_title": "Off Atomic Work {}".format(i),
                },
                table="works",
            )
            for i in range(1, 3)
        ]
        first_id = int(work_rows[0]["work_id"])
        second_id = int(work_rows[1]["work_id"])
        shell = TextDatabaseBrowser(db, output=output)
        assert shell.execute_line("on tag work:{},{} fish".format(first_id, second_id))

        original_unlink_one = off_commands._unlink_one_value
        call_count = {"n": 0}

        def _flaky_unlink(*args, **kwargs):
            """
            Perform the flaky unlink operation under explicit file-format and conversion rules.

            Example:
                Exercise test text browser off tag bulk atomic rollback on error. flaky unlink through a consuming regression::

                    python -m pytest -q tests/surfaces/test_text_browser.py


            :param args: Positional values forwarded to the compatibility implementation.
            :param kwargs: Keyword values forwarded to the compatibility implementation.
            :return: The normalized value, metadata record, path, stream result or collection
                described above.
            """
            call_count["n"] += 1
            if call_count["n"] == 2:
                raise RuntimeError("synthetic unlink failure")
            return original_unlink_one(*args, **kwargs)

        monkeypatch.setattr(off_commands, "_unlink_one_value", _flaky_unlink)

        with pytest.raises(ValueError, match="Bulk `off` aborted"):
            shell.execute_line("off tag work:{},{} fish".format(first_id, second_id))

        _tag_table, rows = _search_tag_rows(db, "fish")
        assert rows
        tag_row = rows[0]
        assert db.get_interlink_row(primary_row=tag_row, secondary_row=work_rows[0]) is not None
        assert db.get_interlink_row(primary_row=tag_row, secondary_row=work_rows[1]) is not None


def test_text_browser_off_legacy_compact_target_kind_then_csv_values(driver_spec, tmp_path: Path) -> None:
    """
    Perform the test text browser off legacy compact target kind then csv values operation under explicit file-format and conversion rules.

    Example:
        Exercise test text browser off legacy compact target kind then csv values through a consuming regression::

            python -m pytest -q tests/surfaces/test_text_browser.py


    :param driver_spec: Value supplied for driver spec under the utility contract.
    :param tmp_path: Value supplied for tmp path under the utility contract.
    :return: None; the operation mutates state, writes output or performs cleanup in
        place.
    """
    db_path = tmp_path / "browser_off_legacy_compact_kind_then_csv.sqlite"
    output = io.StringIO()

    with Database(
        metadata={"database_path": str(db_path)},
        db_type=driver_spec.db_type,
        create=True,
        backup=False,
        storage_startup_on_add=False,
    ) as db:
        work_row = Row.from_idless_row_dict(
            db,
            row_dict={
                "work_title": "Off Legacy Compact CSV Work",
                "work_canonical_title": "Off Legacy Compact CSV Work",
                "work_sort_title": "Off Legacy Compact CSV Work",
            },
            table="works",
        )
        shell = TextDatabaseBrowser(db, output=output)
        assert shell.execute_line("on tag work:{} fish,sausage,pies".format(work_row["work_id"]))
        assert shell.execute_line("off work:{} tag fish,sausage,pies".format(work_row["work_id"]))

        for tag_text in ["fish", "sausage", "pies"]:
            _tag_table, rows = _search_tag_rows(db, tag_text)
            assert rows
            tag_row = rows[0]
            link_row = db.get_interlink_row(primary_row=tag_row, secondary_row=work_row)
            assert link_row is None


def test_text_browser_on_language_subcommand_style(driver_spec, tmp_path: Path) -> None:
    """
    Perform the test text browser on language subcommand style operation under explicit file-format and conversion rules.

    Example:
        Exercise test text browser on language subcommand style through a consuming regression::

            python -m pytest -q tests/surfaces/test_text_browser.py


    :param driver_spec: Value supplied for driver spec under the utility contract.
    :param tmp_path: Value supplied for tmp path under the utility contract.
    :return: None; the operation mutates state, writes output or performs cleanup in
        place.
    """
    db_path = tmp_path / "browser_on_language_subcommand.sqlite"
    output = io.StringIO()

    with Database(
        metadata={"database_path": str(db_path)},
        db_type=driver_spec.db_type,
        create=True,
        backup=False,
        storage_startup_on_add=False,
    ) as db:
        work_row = Row.from_idless_row_dict(
            db,
            row_dict={
                "work_title": "On Language Subcommand Work",
                "work_canonical_title": "On Language Subcommand Work",
                "work_sort_title": "On Language Subcommand Work",
            },
            table="works",
        )
        shell = TextDatabaseBrowser(db, output=output)
        assert shell.execute_line("on language work:{} eng".format(work_row["work_id"]))

        language_rows = db.search("languages", "language_code", "eng")
        assert language_rows
        language_row = language_rows[0]
        link_row = db.get_interlink_row(primary_row=language_row, secondary_row=work_row)
        assert link_row is not None

    rendered = output.getvalue()
    assert "Language linked:" in rendered
    assert "metadata report:" not in rendered


def test_text_browser_on_series_subcommand_style(driver_spec, tmp_path: Path) -> None:
    """
    Perform the test text browser on series subcommand style operation under explicit file-format and conversion rules.

    Example:
        Exercise test text browser on series subcommand style through a consuming regression::

            python -m pytest -q tests/surfaces/test_text_browser.py


    :param driver_spec: Value supplied for driver spec under the utility contract.
    :param tmp_path: Value supplied for tmp path under the utility contract.
    :return: None; the operation mutates state, writes output or performs cleanup in
        place.
    """
    db_path = tmp_path / "browser_on_series_subcommand.sqlite"
    output = io.StringIO()

    with Database(
        metadata={"database_path": str(db_path)},
        db_type=driver_spec.db_type,
        create=True,
        backup=False,
        storage_startup_on_add=False,
    ) as db:
        work_row = Row.from_idless_row_dict(
            db,
            row_dict={
                "work_title": "On Series Subcommand Work",
                "work_canonical_title": "On Series Subcommand Work",
                "work_sort_title": "On Series Subcommand Work",
            },
            table="works",
        )
        shell = TextDatabaseBrowser(db, output=output)
        assert shell.execute_line("on series work:{} \"Culture\"".format(work_row["work_id"]))

        series_rows = db.search("series", "series", "Culture")
        assert series_rows
        series_row = series_rows[0]
        link_row = db.get_interlink_row(primary_row=series_row, secondary_row=work_row)
        assert link_row is not None


def test_text_browser_on_genre_creates_and_links_genre(driver_spec, tmp_path: Path) -> None:
    """
    Perform the test text browser on genre creates and links genre operation under explicit file-format and conversion rules.

    Example:
        Exercise test text browser on genre creates and links genre through a consuming regression::

            python -m pytest -q tests/surfaces/test_text_browser.py


    :param driver_spec: Value supplied for driver spec under the utility contract.
    :param tmp_path: Value supplied for tmp path under the utility contract.
    :return: None; the operation mutates state, writes output or performs cleanup in
        place.
    """
    db_path = tmp_path / "browser_on_genre.sqlite"
    output = io.StringIO()

    with Database(
        metadata={"database_path": str(db_path)},
        db_type=driver_spec.db_type,
        create=True,
        backup=False,
        storage_startup_on_add=False,
    ) as db:
        work_row = Row.from_idless_row_dict(
            db,
            row_dict={
                "work_title": "On Genre Work",
                "work_canonical_title": "On Genre Work",
                "work_sort_title": "On Genre Work",
            },
            table="works",
        )
        shell = TextDatabaseBrowser(db, output=output)
        assert shell.execute_line("on works {} genre \"Science Fiction\"".format(work_row["work_id"]))

        genre_phash = db.derive_identity_value("genres", "genre", "Science Fiction")
        genre_rows = db.search("genres", "genre_phash", genre_phash)
        assert genre_rows
        genre_row = genre_rows[0]
        link_row = db.get_interlink_row(primary_row=genre_row, secondary_row=work_row)
        assert link_row is not None

    assert "Genre linked:" in output.getvalue()


def test_text_browser_on_subject_creates_and_links_subject(driver_spec, tmp_path: Path) -> None:
    """
    Perform the test text browser on subject creates and links subject operation under explicit file-format and conversion rules.

    Example:
        Exercise test text browser on subject creates and links subject through a consuming regression::

            python -m pytest -q tests/surfaces/test_text_browser.py


    :param driver_spec: Value supplied for driver spec under the utility contract.
    :param tmp_path: Value supplied for tmp path under the utility contract.
    :return: None; the operation mutates state, writes output or performs cleanup in
        place.
    """
    db_path = tmp_path / "browser_on_subject.sqlite"
    output = io.StringIO()

    with Database(
        metadata={"database_path": str(db_path)},
        db_type=driver_spec.db_type,
        create=True,
        backup=False,
        storage_startup_on_add=False,
    ) as db:
        work_row = Row.from_idless_row_dict(
            db,
            row_dict={
                "work_title": "On Subject Work",
                "work_canonical_title": "On Subject Work",
                "work_sort_title": "On Subject Work",
            },
            table="works",
        )
        shell = TextDatabaseBrowser(db, output=output)
        assert shell.execute_line("on works {} subject \"Polar exploration\"".format(work_row["work_id"]))

        subject_sort = make_title_search_term("Polar exploration")
        subject_rows = db.search("subjects", "subject_sort", subject_sort)
        assert subject_rows
        subject_row = subject_rows[0]
        link_row = db.get_interlink_row(primary_row=subject_row, secondary_row=work_row)
        assert link_row is not None

    assert "Subject linked:" in output.getvalue()


def test_text_browser_on_rejects_unknown_kind(driver_spec, tmp_path: Path) -> None:
    """
    Perform the test text browser on rejects unknown kind operation under explicit file-format and conversion rules.

    Example:
        Exercise test text browser on rejects unknown kind through a consuming regression::

            python -m pytest -q tests/surfaces/test_text_browser.py


    :param driver_spec: Value supplied for driver spec under the utility contract.
    :param tmp_path: Value supplied for tmp path under the utility contract.
    :return: None; the operation mutates state, writes output or performs cleanup in
        place.
    """
    db_path = tmp_path / "browser_on_unknown_kind.sqlite"
    output = io.StringIO()

    with Database(
        metadata={"database_path": str(db_path)},
        db_type=driver_spec.db_type,
        create=True,
        backup=False,
        storage_startup_on_add=False,
    ) as db:
        work_row = Row.from_idless_row_dict(
            db,
            row_dict={
                "work_title": "On Unknown Work",
                "work_canonical_title": "On Unknown Work",
                "work_sort_title": "On Unknown Work",
            },
            table="works",
        )
        shell = TextDatabaseBrowser(db, output=output)
        with pytest.raises(ValueError, match="Unsupported `on` kind"):
            shell.execute_line("on works {} publisher \"Ace\"".format(work_row["work_id"]))


def test_text_browser_new_genre_wizard_creates_genre(driver_spec, tmp_path: Path) -> None:
    """
    Perform the test text browser new genre wizard creates genre operation under explicit file-format and conversion rules.

    Example:
        Exercise test text browser new genre wizard creates genre through a consuming regression::

            python -m pytest -q tests/surfaces/test_text_browser.py


    :param driver_spec: Value supplied for driver spec under the utility contract.
    :param tmp_path: Value supplied for tmp path under the utility contract.
    :return: None; the operation mutates state, writes output or performs cleanup in
        place.
    """
    db_path = tmp_path / "browser_new_genre.sqlite"
    output = io.StringIO()

    with Database(
        metadata={"database_path": str(db_path)},
        db_type=driver_spec.db_type,
        create=True,
        backup=False,
        storage_startup_on_add=False,
    ) as db:
        parent_row = Row.from_idless_row_dict(
            db,
            row_dict={
                "genre": "Fiction",
                "genre_sort": "Fiction",
                "genre_phash": make_title_search_term("Fiction"),
            },
            table="genres",
        )
        parent_id = int(parent_row["genre_id"])

        from LiuXin_alpha.catalog.catalog import Catalog

        catalog = Catalog(db)
        for sibling in ("Fantasy", "Mystery"):
            catalog.genres.create({"name": sibling, "parent_id": parent_id})

        input_stream = io.StringIO(
            "\n".join(
                [
                    "Science Fiction",
                    "",
                    str(parent_id),
                    "2",
                    "Fiction > Science Fiction",
                    "",
                ]
            )
            + "\n"
        )
        shell = TextDatabaseBrowser(db, input=input_stream, output=output)
        assert shell.run_commands(["add genre"]) == 0

        rows = db.search("genres", "genre", "Science Fiction")
        assert rows
        row = rows[0]
        assert row["genre_sort"] == standardize_genre("Science Fiction")
        assert row["genre_phash"] == "science fiction"
        assert int(row["genre_parent_id"]) == parent_id
        assert int(row["genre_position"]) == 2
        assert row["genre_full"] == "Fiction > Science Fiction"

    rendered = output.getvalue()
    assert "New genre wizard" in rendered
    assert "Genre created:" in rendered


def test_text_browser_new_genre_invalid_parent_id_rejected(driver_spec, tmp_path: Path) -> None:
    """
    Perform the test text browser new genre invalid parent id rejected operation under explicit file-format and conversion rules.

    Example:
        Exercise test text browser new genre invalid parent id rejected through a consuming regression::

            python -m pytest -q tests/surfaces/test_text_browser.py


    :param driver_spec: Value supplied for driver spec under the utility contract.
    :param tmp_path: Value supplied for tmp path under the utility contract.
    :return: None; the operation mutates state, writes output or performs cleanup in
        place.
    """
    db_path = tmp_path / "browser_new_genre_invalid.sqlite"
    output = io.StringIO()
    input_stream = io.StringIO(
        "\n".join(
            [
                "Genre X",
                "",
                "abc",
            ]
        )
        + "\n"
    )
    with Database(
        metadata={"database_path": str(db_path)},
        db_type=driver_spec.db_type,
        create=True,
        backup=False,
        storage_startup_on_add=False,
    ) as db:
        shell = TextDatabaseBrowser(db, input=input_stream, output=output)
        with pytest.raises(ValueError):
            shell.execute_line("add genre")


def test_text_browser_new_genre_legacy_alias_still_works(driver_spec, tmp_path: Path) -> None:
    """
    Perform the test text browser new genre legacy alias still works operation under explicit file-format and conversion rules.

    Example:
        Exercise test text browser new genre legacy alias still works through a consuming regression::

            python -m pytest -q tests/surfaces/test_text_browser.py


    :param driver_spec: Value supplied for driver spec under the utility contract.
    :param tmp_path: Value supplied for tmp path under the utility contract.
    :return: None; the operation mutates state, writes output or performs cleanup in
        place.
    """
    db_path = tmp_path / "browser_new_genre_legacy.sqlite"
    output = io.StringIO()
    input_stream = io.StringIO(
        "\n".join(
            [
                "Legacy Genre",
                "",
                "",
                "",
                "",
                "",
            ]
        )
        + "\n"
    )
    with Database(
        metadata={"database_path": str(db_path)},
        db_type=driver_spec.db_type,
        create=True,
        backup=False,
        storage_startup_on_add=False,
    ) as db:
        shell = TextDatabaseBrowser(db, input=input_stream, output=output)
        assert shell.run_commands(["new-genre"]) == 0
        rows = db.search("genres", "genre", "Legacy Genre")
        assert rows


def test_text_browser_new_subject_wizard_creates_subject(driver_spec, tmp_path: Path) -> None:
    """
    Perform the test text browser new subject wizard creates subject operation under explicit file-format and conversion rules.

    Example:
        Exercise test text browser new subject wizard creates subject through a consuming regression::

            python -m pytest -q tests/surfaces/test_text_browser.py


    :param driver_spec: Value supplied for driver spec under the utility contract.
    :param tmp_path: Value supplied for tmp path under the utility contract.
    :return: None; the operation mutates state, writes output or performs cleanup in
        place.
    """
    db_path = tmp_path / "browser_new_subject.sqlite"
    output = io.StringIO()

    with Database(
        metadata={"database_path": str(db_path)},
        db_type=driver_spec.db_type,
        create=True,
        backup=False,
        storage_startup_on_add=False,
    ) as db:
        parent_row = Row.from_idless_row_dict(
            db,
            row_dict={
                "subject": "History",
                "subject_sort": make_title_search_term("History"),
            },
            table="subjects",
        )
        parent_id = int(parent_row["subject_id"])

        input_stream = io.StringIO(
            "\n".join(
                [
                    "Space Exploration",
                    "",
                    str(parent_id),
                    "",
                ]
            )
            + "\n"
        )
        shell = TextDatabaseBrowser(db, input=input_stream, output=output)
        assert shell.run_commands(["add subject"]) == 0

        rows = db.search("subjects", "subject", "Space Exploration")
        assert rows
        row = rows[0]
        assert row["subject_sort"] == make_title_search_term("Space Exploration")
        assert int(row["subject_parent_id"]) == parent_id

    rendered = output.getvalue()
    assert "New subject wizard" in rendered
    assert "Subject created:" in rendered


def test_text_browser_new_subject_invalid_parent_id_rejected(driver_spec, tmp_path: Path) -> None:
    """
    Perform the test text browser new subject invalid parent id rejected operation under explicit file-format and conversion rules.

    Example:
        Exercise test text browser new subject invalid parent id rejected through a consuming regression::

            python -m pytest -q tests/surfaces/test_text_browser.py


    :param driver_spec: Value supplied for driver spec under the utility contract.
    :param tmp_path: Value supplied for tmp path under the utility contract.
    :return: None; the operation mutates state, writes output or performs cleanup in
        place.
    """
    db_path = tmp_path / "browser_new_subject_invalid.sqlite"
    output = io.StringIO()
    input_stream = io.StringIO(
        "\n".join(
            [
                "Subject X",
                "",
                "abc",
            ]
        )
        + "\n"
    )
    with Database(
        metadata={"database_path": str(db_path)},
        db_type=driver_spec.db_type,
        create=True,
        backup=False,
        storage_startup_on_add=False,
    ) as db:
        shell = TextDatabaseBrowser(db, input=input_stream, output=output)
        with pytest.raises(ValueError):
            shell.execute_line("add subject")


def test_text_browser_new_subject_legacy_alias_still_works(driver_spec, tmp_path: Path) -> None:
    """
    Perform the test text browser new subject legacy alias still works operation under explicit file-format and conversion rules.

    Example:
        Exercise test text browser new subject legacy alias still works through a consuming regression::

            python -m pytest -q tests/surfaces/test_text_browser.py


    :param driver_spec: Value supplied for driver spec under the utility contract.
    :param tmp_path: Value supplied for tmp path under the utility contract.
    :return: None; the operation mutates state, writes output or performs cleanup in
        place.
    """
    db_path = tmp_path / "browser_new_subject_legacy.sqlite"
    output = io.StringIO()
    input_stream = io.StringIO(
        "\n".join(
            [
                "Legacy Subject",
                "",
                "",
                "",
            ]
        )
        + "\n"
    )
    with Database(
        metadata={"database_path": str(db_path)},
        db_type=driver_spec.db_type,
        create=True,
        backup=False,
        storage_startup_on_add=False,
    ) as db:
        shell = TextDatabaseBrowser(db, input=input_stream, output=output)
        assert shell.run_commands(["new-subject"]) == 0
        rows = db.search("subjects", "subject", "Legacy Subject")
        assert rows


def test_text_browser_new_series_wizard_creates_series(driver_spec, tmp_path: Path) -> None:
    """
    Perform the test text browser new series wizard creates series operation under explicit file-format and conversion rules.

    Example:
        Exercise test text browser new series wizard creates series through a consuming regression::

            python -m pytest -q tests/surfaces/test_text_browser.py


    :param driver_spec: Value supplied for driver spec under the utility contract.
    :param tmp_path: Value supplied for tmp path under the utility contract.
    :return: None; the operation mutates state, writes output or performs cleanup in
        place.
    """
    db_path = tmp_path / "browser_new_series.sqlite"
    output = io.StringIO()

    with Database(
        metadata={"database_path": str(db_path)},
        db_type=driver_spec.db_type,
        create=True,
        backup=False,
        storage_startup_on_add=False,
    ) as db:
        parent_row = Row.from_idless_row_dict(
            db,
            row_dict={"series": "Main Saga", "series_sort": "Main Saga"},
            table="series",
        )
        from LiuXin_alpha.catalog.catalog import Catalog

        Catalog(db).series.create({"name": "Prelude", "parent_id": int(parent_row["series_id"])})
        creator_row = Row.from_idless_row_dict(
            db,
            row_dict={
                "agent_type": "person",
                "agent_canonical_name": "Ursula K. Le Guin",
                "agent_sort_name": "Le Guin, Ursula K.",
            },
            table="agents",
        )

        input_stream = io.StringIO(
            "\n".join(
                [
                    "Hainish Cycle",
                    "",
                    "",
                    str(parent_row["series_id"]),
                    "1",
                    "Main Saga > Hainish Cycle",
                    "y",
                    str(creator_row["agent_id"]),
                    "",
                ]
            )
            + "\n"
        )
        shell = TextDatabaseBrowser(db, input=input_stream, output=output)
        assert shell.run_commands(["add series"]) == 0

        rows = db.search("series", "series", "Hainish Cycle")
        assert rows
        row = rows[0]
        assert row["series_sort"] == "Hainish Cycle"
        assert int(row["series_parent_id"]) == int(parent_row["series_id"])
        assert int(row["series_parent_position"]) == 1
        assert row["series_full"] == "Main Saga > Hainish Cycle"
        assert int(row["series_over_author"]) == 1

        linked_agents = db.get_interlinked_rows(target_row=row, secondary_table="agents")
        assert any(int(agent["agent_id"]) == int(creator_row["agent_id"]) for agent in linked_agents)

    rendered = output.getvalue()
    assert "New series wizard" in rendered
    assert "Series created:" in rendered


def test_text_browser_new_series_invalid_parent_id_rejected(driver_spec, tmp_path: Path) -> None:
    """
    Perform the test text browser new series invalid parent id rejected operation under explicit file-format and conversion rules.

    Example:
        Exercise test text browser new series invalid parent id rejected through a consuming regression::

            python -m pytest -q tests/surfaces/test_text_browser.py


    :param driver_spec: Value supplied for driver spec under the utility contract.
    :param tmp_path: Value supplied for tmp path under the utility contract.
    :return: None; the operation mutates state, writes output or performs cleanup in
        place.
    """
    db_path = tmp_path / "browser_new_series_invalid.sqlite"
    output = io.StringIO()
    input_stream = io.StringIO(
        "\n".join(
            [
                "Series X",
                "",
                "",
                "abc",
            ]
        )
        + "\n"
    )
    with Database(
        metadata={"database_path": str(db_path)},
        db_type=driver_spec.db_type,
        create=True,
        backup=False,
        storage_startup_on_add=False,
    ) as db:
        shell = TextDatabaseBrowser(db, input=input_stream, output=output)
        with pytest.raises(ValueError):
            shell.execute_line("add series")


def test_text_browser_new_series_legacy_alias_still_works(driver_spec, tmp_path: Path) -> None:
    """
    Perform the test text browser new series legacy alias still works operation under explicit file-format and conversion rules.

    Example:
        Exercise test text browser new series legacy alias still works through a consuming regression::

            python -m pytest -q tests/surfaces/test_text_browser.py


    :param driver_spec: Value supplied for driver spec under the utility contract.
    :param tmp_path: Value supplied for tmp path under the utility contract.
    :return: None; the operation mutates state, writes output or performs cleanup in
        place.
    """
    db_path = tmp_path / "browser_new_series_legacy.sqlite"
    output = io.StringIO()
    input_stream = io.StringIO(
        "\n".join(
            [
                "Legacy Series",
                "",
                "",
                "",
                "",
                "",
                "",
                "",
                "",
            ]
        )
        + "\n"
    )
    with Database(
        metadata={"database_path": str(db_path)},
        db_type=driver_spec.db_type,
        create=True,
        backup=False,
        storage_startup_on_add=False,
    ) as db:
        shell = TextDatabaseBrowser(db, input=input_stream, output=output)
        assert shell.run_commands(["new-series"]) == 0
        rows = db.search("series", "series", "Legacy Series")
        assert rows


def test_text_browser_new_series_group_alias_works(driver_spec, tmp_path: Path) -> None:
    """
    Perform the test text browser new series group alias works operation under explicit file-format and conversion rules.

    Example:
        Exercise test text browser new series group alias works through a consuming regression::

            python -m pytest -q tests/surfaces/test_text_browser.py


    :param driver_spec: Value supplied for driver spec under the utility contract.
    :param tmp_path: Value supplied for tmp path under the utility contract.
    :return: None; the operation mutates state, writes output or performs cleanup in
        place.
    """
    db_path = tmp_path / "browser_new_series_group_alias.sqlite"
    output = io.StringIO()
    input_stream = io.StringIO(
        "\n".join(
            [
                "Grouped Alias Series",
                "",
                "",
                "",
                "",
                "",
                "",
                "",
                "",
            ]
        )
        + "\n"
    )
    with Database(
        metadata={"database_path": str(db_path)},
        db_type=driver_spec.db_type,
        create=True,
        backup=False,
        storage_startup_on_add=False,
    ) as db:
        shell = TextDatabaseBrowser(db, input=input_stream, output=output)
        assert shell.run_commands(["new series"]) == 0
        rows = db.search("series", "series", "Grouped Alias Series")
        assert rows


def test_text_browser_new_organisation_wizard_creates_org_agent(driver_spec, tmp_path: Path) -> None:
    """
    Perform the test text browser new organisation wizard creates org agent operation under explicit file-format and conversion rules.

    Example:
        Exercise test text browser new organisation wizard creates org agent through a consuming regression::

            python -m pytest -q tests/surfaces/test_text_browser.py


    :param driver_spec: Value supplied for driver spec under the utility contract.
    :param tmp_path: Value supplied for tmp path under the utility contract.
    :return: None; the operation mutates state, writes output or performs cleanup in
        place.
    """
    db_path = tmp_path / "browser_new_organisation.sqlite"
    output = io.StringIO()

    with Database(
        metadata={"database_path": str(db_path)},
        db_type=driver_spec.db_type,
        create=True,
        backup=False,
        storage_startup_on_add=False,
    ) as db:
        parent_agent = Row.from_idless_row_dict(
            db,
            row_dict={
                "agent_type": "organisation",
                "agent_canonical_name": "Parent Org",
                "agent_sort_name": "Parent Org",
            },
            table="agents",
        )
        Row.from_idless_row_dict(
            db,
            row_dict={"org_agent_agent_id": parent_agent["agent_id"], "org_agent_legal_name": "Parent Org Ltd"},
            table="org_agents",
        )

        input_stream = io.StringIO(
            "\n".join(
                [
                    "Orbit House",
                    "",
                    "Orbit,Orbit House",
                    "Imported from partner feed",
                    "Orbit House Ltd",
                    "Orbit",
                    "REG-001",
                    "UK",
                    "1999-01-01",
                    "",
                    "https://orbit.example.com",
                    "contact@orbit.example.com",
                    "Speculative fiction publisher",
                    str(parent_agent["agent_id"]),
                    "",
                    "Imprint relationship",
                    "",
                    "Publishes SF/F titles",
                    "",
                ]
            )
            + "\n"
        )
        shell = TextDatabaseBrowser(db, input=input_stream, output=output)
        assert shell.run_commands(["add organisation"]) == 0

        agent_rows = db.search("agents", "agent_canonical_name", "Orbit House")
        assert agent_rows
        agent_row = agent_rows[0]
        assert agent_row["agent_type"] == "organisation"

        org_rows = db.search("org_agents", "org_agent_agent_id", agent_row["agent_id"])
        assert len(org_rows) == 1
        org_row = org_rows[0]
        assert org_row["org_agent_legal_name"] == "Orbit House Ltd"
        assert org_row["org_agent_website"] == "https://orbit.example.com"
        assert org_row["org_agent_contact_email"] == "contact@orbit.example.com"

        rel_rows = db.search("org_agent_relations", "org_agent_relation_child_agent_id", agent_row["agent_id"])
        assert rel_rows
        assert int(rel_rows[0]["org_agent_relation_parent_agent_id"]) == int(parent_agent["agent_id"])

        ident_rows = db.search("entity_identifiers", "entity_identifier_entity_id", agent_row["agent_id"])
        assert any(row["entity_identifier_scheme"] == "url" for row in ident_rows)

    rendered = output.getvalue()
    assert "New organisation wizard" in rendered
    assert "Organisation created:" in rendered


def test_text_browser_new_organisation_invalid_parent_id_rejected(driver_spec, tmp_path: Path) -> None:
    """
    Perform the test text browser new organisation invalid parent id rejected operation under explicit file-format and conversion rules.

    Example:
        Exercise test text browser new organisation invalid parent id rejected through a consuming regression::

            python -m pytest -q tests/surfaces/test_text_browser.py


    :param driver_spec: Value supplied for driver spec under the utility contract.
    :param tmp_path: Value supplied for tmp path under the utility contract.
    :return: None; the operation mutates state, writes output or performs cleanup in
        place.
    """
    db_path = tmp_path / "browser_new_organisation_invalid.sqlite"
    output = io.StringIO()
    input_stream = io.StringIO(
        "\n".join(
            [
                "Org X",
                "",
                "",
                "",
                "",
                "",
                "",
                "",
                "",
                "",
                "",
                "",
                "",
                "abc",
            ]
        )
        + "\n"
    )
    with Database(
        metadata={"database_path": str(db_path)},
        db_type=driver_spec.db_type,
        create=True,
        backup=False,
        storage_startup_on_add=False,
    ) as db:
        shell = TextDatabaseBrowser(db, input=input_stream, output=output)
        with pytest.raises(ValueError):
            shell.execute_line("add organisation")


def test_text_browser_new_organisation_legacy_alias_still_works(driver_spec, tmp_path: Path) -> None:
    """
    Perform the test text browser new organisation legacy alias still works operation under explicit file-format and conversion rules.

    Example:
        Exercise test text browser new organisation legacy alias still works through a consuming regression::

            python -m pytest -q tests/surfaces/test_text_browser.py


    :param driver_spec: Value supplied for driver spec under the utility contract.
    :param tmp_path: Value supplied for tmp path under the utility contract.
    :return: None; the operation mutates state, writes output or performs cleanup in
        place.
    """
    db_path = tmp_path / "browser_new_organisation_legacy.sqlite"
    output = io.StringIO()
    input_stream = io.StringIO(
        "\n".join(
            [
                "Legacy Organisation",
                "",
                "",
                "",
                "",
                "",
                "",
                "",
                "",
                "",
                "",
                "",
                "",
                "",
                "",
                "",
                "",
                "",
                "",
            ]
        )
        + "\n"
    )
    with Database(
        metadata={"database_path": str(db_path)},
        db_type=driver_spec.db_type,
        create=True,
        backup=False,
        storage_startup_on_add=False,
    ) as db:
        shell = TextDatabaseBrowser(db, input=input_stream, output=output)
        assert shell.run_commands(["new-organisation"]) == 0
        rows = db.search("agents", "agent_canonical_name", "Legacy Organisation")
        assert rows


def test_text_browser_new_publisher_wizard_creates_publisher(driver_spec, tmp_path: Path) -> None:
    """
    Perform the test text browser new publisher wizard creates publisher operation under explicit file-format and conversion rules.

    Example:
        Exercise test text browser new publisher wizard creates publisher through a consuming regression::

            python -m pytest -q tests/surfaces/test_text_browser.py


    :param driver_spec: Value supplied for driver spec under the utility contract.
    :param tmp_path: Value supplied for tmp path under the utility contract.
    :return: None; the operation mutates state, writes output or performs cleanup in
        place.
    """
    db_path = tmp_path / "browser_new_publisher.sqlite"
    output = io.StringIO()

    with Database(
        metadata={"database_path": str(db_path)},
        db_type=driver_spec.db_type,
        create=True,
        backup=False,
        storage_startup_on_add=False,
    ) as db:
        parent_agent = Row.from_idless_row_dict(
            db,
            row_dict={
                "agent_type": "organisation",
                "agent_canonical_name": "Parent Publisher",
                "agent_sort_name": "Parent Publisher",
            },
            table="agents",
        )
        Row.from_idless_row_dict(
            db,
            row_dict={"org_agent_agent_id": parent_agent["agent_id"], "org_agent_legal_name": "Parent Publisher Ltd"},
            table="org_agents",
        )

        input_stream = io.StringIO(
            "\n".join(
                [
                    "Ace Books",
                    "",
                    "acebooks",
                    "Publisher description",
                    "https://en.wikipedia.org/wiki/Ace_Books",
                    "https://ace.example.com",
                    str(parent_agent["agent_id"]),
                    "2",
                    "Parent Publisher > Ace Books",
                    "",
                ]
            )
            + "\n"
        )
        shell = TextDatabaseBrowser(db, input=input_stream, output=output)
        assert shell.run_commands(["add publisher"]) == 0

        agent_rows = db.search("agents", "agent_canonical_name", "Ace Books")
        assert agent_rows
        agent_row = agent_rows[0]
        assert agent_row["agent_type"] == "organisation"
        assert "publisher_phash:acebooks" in (agent_row["agent_aliases"] or "")

        org_rows = db.search("org_agents", "org_agent_agent_id", agent_row["agent_id"])
        assert len(org_rows) == 1
        org_row = org_rows[0]
        assert org_row["org_agent_website"] == "https://ace.example.com"
        assert org_row["org_agent_description"] == "Publisher description"

        ident_rows = db.search("entity_identifiers", "entity_identifier_entity_id", agent_row["agent_id"])
        schemes = {row["entity_identifier_scheme"] for row in ident_rows}
        assert "wikipedia_url" in schemes
        assert "publisher_phash" in schemes

    rendered = output.getvalue()
    assert "New publisher wizard" in rendered
    assert "Publisher created:" in rendered


def test_text_browser_new_publisher_invalid_parent_id_rejected(driver_spec, tmp_path: Path) -> None:
    """
    Perform the test text browser new publisher invalid parent id rejected operation under explicit file-format and conversion rules.

    Example:
        Exercise test text browser new publisher invalid parent id rejected through a consuming regression::

            python -m pytest -q tests/surfaces/test_text_browser.py


    :param driver_spec: Value supplied for driver spec under the utility contract.
    :param tmp_path: Value supplied for tmp path under the utility contract.
    :return: None; the operation mutates state, writes output or performs cleanup in
        place.
    """
    db_path = tmp_path / "browser_new_publisher_invalid.sqlite"
    output = io.StringIO()
    input_stream = io.StringIO(
        "\n".join(
            [
                "Publisher X",
                "",
                "",
                "",
                "",
                "",
                "abc",
            ]
        )
        + "\n"
    )
    with Database(
        metadata={"database_path": str(db_path)},
        db_type=driver_spec.db_type,
        create=True,
        backup=False,
        storage_startup_on_add=False,
    ) as db:
        shell = TextDatabaseBrowser(db, input=input_stream, output=output)
        with pytest.raises(ValueError):
            shell.execute_line("add publisher")


def test_text_browser_new_publisher_legacy_alias_still_works(driver_spec, tmp_path: Path) -> None:
    """
    Perform the test text browser new publisher legacy alias still works operation under explicit file-format and conversion rules.

    Example:
        Exercise test text browser new publisher legacy alias still works through a consuming regression::

            python -m pytest -q tests/surfaces/test_text_browser.py


    :param driver_spec: Value supplied for driver spec under the utility contract.
    :param tmp_path: Value supplied for tmp path under the utility contract.
    :return: None; the operation mutates state, writes output or performs cleanup in
        place.
    """
    db_path = tmp_path / "browser_new_publisher_legacy.sqlite"
    output = io.StringIO()
    input_stream = io.StringIO(
        "\n".join(
            [
                "Legacy Publisher",
                "",
                "",
                "",
                "",
                "",
                "",
                "",
                "",
                "",
            ]
        )
        + "\n"
    )
    with Database(
        metadata={"database_path": str(db_path)},
        db_type=driver_spec.db_type,
        create=True,
        backup=False,
        storage_startup_on_add=False,
    ) as db:
        shell = TextDatabaseBrowser(db, input=input_stream, output=output)
        assert shell.run_commands(["new-publisher"]) == 0
        rows = db.search("agents", "agent_canonical_name", "Legacy Publisher")
        assert rows


def test_text_browser_new_title_wizard_creates_wemi_stack(driver_spec, tmp_path: Path) -> None:
    """
    Perform the test text browser new title wizard creates wemi stack operation under explicit file-format and conversion rules.

    Example:
        Exercise test text browser new title wizard creates wemi stack through a consuming regression::

            python -m pytest -q tests/surfaces/test_text_browser.py


    :param driver_spec: Value supplied for driver spec under the utility contract.
    :param tmp_path: Value supplied for tmp path under the utility contract.
    :return: None; the operation mutates state, writes output or performs cleanup in
        place.
    """
    db_path = tmp_path / "browser_new_title.sqlite"
    output = io.StringIO()
    input_stream = io.StringIO(
        "\n".join(
            [
                "How Much For Just The Planet?",
                "",
                "Roberts, Eric",
                "1987-10-01",
                "1987-10-01",
                "https://en.wikipedia.org/wiki/How_Much_for_Just_the_Planet%3F",
                "novel",
                "novel",
                "132560",
                "terminal_wizard",
                "/tmp/planet_1.epub,/tmp/planet_2.epub",
                "planet_1.epub,planet_2.epub",
                "",
            ]
        )
        + "\n"
    )

    with Database(
        metadata={"database_path": str(db_path)},
        db_type=driver_spec.db_type,
        create=True,
        backup=False,
        storage_startup_on_add=False,
    ) as db:
        shell = TextDatabaseBrowser(db, input=input_stream, output=output)
        assert shell.run_commands(["add title"]) == 0

        work_rows = db.search("works", "work_canonical_title", "How Much For Just The Planet?")
        assert work_rows
        work_row = work_rows[0]
        assert work_row["work_type"] == "novel"
        assert work_row["work_creator_sort"] == "Roberts, Eric"

        expression_rows = db.get_interlinked_rows(target_row=work_row, secondary_table="expressions")
        assert len(expression_rows) == 1
        expression_row = expression_rows[0]
        assert expression_row["expression_wordcount"] == 132560
        assert expression_row["expression_fiction_length_category"] == "novel"

        manifestation_rows = db.get_interlinked_rows(target_row=expression_row, secondary_table="manifestations")
        assert len(manifestation_rows) == 1
        manifestation_row = manifestation_rows[0]
        assert manifestation_row["manifestation_format_detail"] == "EPUB"
        assert manifestation_row["manifestation_carrier_type"] == "ebook"

        item_rows = db.search(
            table="items",
            column="item_manifestation_id",
            search_term=manifestation_row["manifestation_id"],
        )
        assert len(item_rows) == 2
        assert sorted(row["item_source_path"] for row in item_rows) == ["/tmp/planet_1.epub", "/tmp/planet_2.epub"]

    rendered = output.getvalue()
    assert "New title wizard" in rendered
    assert "Title created:" in rendered
    assert "items_created=2" in rendered


def test_text_browser_new_title_invalid_wordcount_rejected(driver_spec, tmp_path: Path) -> None:
    """
    Perform the test text browser new title invalid wordcount rejected operation under explicit file-format and conversion rules.

    Example:
        Exercise test text browser new title invalid wordcount rejected through a consuming regression::

            python -m pytest -q tests/surfaces/test_text_browser.py


    :param driver_spec: Value supplied for driver spec under the utility contract.
    :param tmp_path: Value supplied for tmp path under the utility contract.
    :return: None; the operation mutates state, writes output or performs cleanup in
        place.
    """
    db_path = tmp_path / "browser_new_title_invalid.sqlite"
    output = io.StringIO()
    input_stream = io.StringIO(
        "\n".join(
            [
                "Some Title",
                "",
                "",
                "",
                "",
                "",
                "",
                "",
                "not-an-int",
            ]
        )
        + "\n"
    )
    with Database(
        metadata={"database_path": str(db_path)},
        db_type=driver_spec.db_type,
        create=True,
        backup=False,
        storage_startup_on_add=False,
    ) as db:
        shell = TextDatabaseBrowser(db, input=input_stream, output=output)
        with pytest.raises(ValueError):
            shell.execute_line("add title")


def test_text_browser_new_title_legacy_alias_still_works(driver_spec, tmp_path: Path) -> None:
    """
    Perform the test text browser new title legacy alias still works operation under explicit file-format and conversion rules.

    Example:
        Exercise test text browser new title legacy alias still works through a consuming regression::

            python -m pytest -q tests/surfaces/test_text_browser.py


    :param driver_spec: Value supplied for driver spec under the utility contract.
    :param tmp_path: Value supplied for tmp path under the utility contract.
    :return: None; the operation mutates state, writes output or performs cleanup in
        place.
    """
    db_path = tmp_path / "browser_new_title_legacy.sqlite"
    output = io.StringIO()
    input_stream = io.StringIO(
        "\n".join(
            [
                "Legacy Title",
                "",
                "",
                "",
                "",
                "",
                "",
                "",
                "",
                "",
                "/tmp/legacy.epub",
                "",
                "",
            ]
        )
        + "\n"
    )
    with Database(
        metadata={"database_path": str(db_path)},
        db_type=driver_spec.db_type,
        create=True,
        backup=False,
        storage_startup_on_add=False,
    ) as db:
        shell = TextDatabaseBrowser(db, input=input_stream, output=output)
        assert shell.run_commands(["new-title"]) == 0
        work_rows = db.search("works", "work_canonical_title", "Legacy Title")
        assert work_rows


def test_text_browser_new_manifestation_invalid_year_rejected(driver_spec, tmp_path: Path) -> None:
    """
    Perform the test text browser new manifestation invalid year rejected operation under explicit file-format and conversion rules.

    Example:
        Exercise test text browser new manifestation invalid year rejected through a consuming regression::

            python -m pytest -q tests/surfaces/test_text_browser.py


    :param driver_spec: Value supplied for driver spec under the utility contract.
    :param tmp_path: Value supplied for tmp path under the utility contract.
    :return: None; the operation mutates state, writes output or performs cleanup in
        place.
    """
    db_path = tmp_path / "browser_new_manifestation_invalid.sqlite"
    output = io.StringIO()
    input_stream = io.StringIO(
        "\n".join(
            [
                "Some subtitle",
                "ebook",
                "EPUB",
                "",
                "year-abc",
            ]
        )
        + "\n"
    )
    with Database(
        metadata={"database_path": str(db_path)},
        db_type=driver_spec.db_type,
        create=True,
        backup=False,
        storage_startup_on_add=False,
    ) as db:
        shell = TextDatabaseBrowser(db, input=input_stream, output=output)
        with pytest.raises(ValueError):
            shell.execute_line("add manifestation")


def test_text_browser_new_manifestation_legacy_alias_still_works(driver_spec, tmp_path: Path) -> None:
    """
    Perform the test text browser new manifestation legacy alias still works operation under explicit file-format and conversion rules.

    Example:
        Exercise test text browser new manifestation legacy alias still works through a consuming regression::

            python -m pytest -q tests/surfaces/test_text_browser.py


    :param driver_spec: Value supplied for driver spec under the utility contract.
    :param tmp_path: Value supplied for tmp path under the utility contract.
    :return: None; the operation mutates state, writes output or performs cleanup in
        place.
    """
    db_path = tmp_path / "browser_new_manifestation_legacy.sqlite"
    output = io.StringIO()
    input_stream = io.StringIO(
        "\n".join(
            [
                "",
                "ebook",
                "EPUB",
                "",
                "",
                "",
                "",
                "",
                "",
                "",
                "",
                "",
                "",
            ]
        )
        + "\n"
    )
    with Database(
        metadata={"database_path": str(db_path)},
        db_type=driver_spec.db_type,
        create=True,
        backup=False,
        storage_startup_on_add=False,
    ) as db:
        shell = TextDatabaseBrowser(db, input=input_stream, output=output)
        assert shell.run_commands(["new-manifestation"]) == 0
        rows = db.search("manifestations", "manifestation_format_detail", "EPUB")
        assert rows


def test_text_browser_main_creates_database_if_missing(driver_spec, tmp_path: Path, capsys) -> None:
    """
    Perform the test text browser main creates database if missing operation under explicit file-format and conversion rules.

    Example:
        Exercise test text browser main creates database if missing through a consuming regression::

            python -m pytest -q tests/surfaces/test_text_browser.py


    :param driver_spec: Value supplied for driver spec under the utility contract.
    :param tmp_path: Value supplied for tmp path under the utility contract.
    :param capsys: Value supplied for capsys under the utility contract.
    :return: None; the operation mutates state, writes output or performs cleanup in
        place.
    """
    db_path = tmp_path / "new_library" / "created.sqlite"
    assert not db_path.exists()

    rc = browser_main(
        [
            "--database",
            str(db_path),
            "--db-type",
            driver_spec.db_type,
            "--command",
            "tables",
        ]
    )
    assert rc == 0
    assert db_path.exists()

    out = capsys.readouterr().out
    assert "stores" in out


@pytest.mark.parametrize("existing_parent", [False, True])
def test_text_browser_main_no_create_if_missing_fails(driver_spec, tmp_path: Path, capsys, existing_parent: bool) -> None:
    """
    Perform the test text browser main no create if missing fails operation under explicit file-format and conversion rules.

    Example:
        Exercise test text browser main no create if missing fails through a consuming regression::

            python -m pytest -q tests/surfaces/test_text_browser.py


    :param driver_spec: Value supplied for driver spec under the utility contract.
    :param tmp_path: Value supplied for tmp path under the utility contract.
    :param capsys: Value supplied for capsys under the utility contract.
    :return: None; the operation mutates state, writes output or performs cleanup in
        place.
    """
    db_path = tmp_path / "missing_library" / "missing.sqlite"
    if existing_parent:
        db_path.parent.mkdir()
    assert not db_path.exists()

    rc = browser_main(
        [
            "--database",
            str(db_path),
            "--db-type",
            driver_spec.db_type,
            "--no-create-if-missing",
            "--command",
            "tables",
        ]
    )
    assert rc == 2
    assert not db_path.exists()
    assert db_path.parent.exists() is existing_parent
    assert "ERROR:" in capsys.readouterr().err


def test_text_browser_main_create_new_db_wizard(driver_spec, tmp_path: Path, capsys, monkeypatch) -> None:
    """
    Perform the test text browser main create new db wizard operation under explicit file-format and conversion rules.

    Example:
        Exercise test text browser main create new db wizard through a consuming regression::

            python -m pytest -q tests/surfaces/test_text_browser.py


    :param driver_spec: Value supplied for driver spec under the utility contract.
    :param tmp_path: Value supplied for tmp path under the utility contract.
    :param capsys: Value supplied for capsys under the utility contract.
    :param monkeypatch: Value supplied for monkeypatch under the utility contract.
    :return: None; the operation mutates state, writes output or performs cleanup in
        place.
    """
    db_path = tmp_path / "wizard" / "library.sqlite"
    assert not db_path.exists()

    # path, db_type, create parent, enable storage manager, strict bootstrap, startup-on-add, proceed
    wizard_input = "\n".join(
        [
            "",
            "",
            "y",
            "y",
            "n",
            "n",
            "y",
        ]
    ) + "\n"
    monkeypatch.setattr("sys.stdin", io.StringIO(wizard_input))

    rc = browser_main(
        [
            "--database",
            str(db_path),
            "--db-type",
            driver_spec.db_type,
            "--create-new-db",
            "--command",
            "tables",
        ]
    )
    assert rc == 0
    assert db_path.exists()

    out = capsys.readouterr().out
    assert "Database creation wizard" in out
    assert "Creation summary" in out
    assert "stores" in out


def test_text_browser_main_create_new_db_wizard_cancel(driver_spec, tmp_path: Path, monkeypatch) -> None:
    """
    Perform the test text browser main create new db wizard cancel operation under explicit file-format and conversion rules.

    Example:
        Exercise test text browser main create new db wizard cancel through a consuming regression::

            python -m pytest -q tests/surfaces/test_text_browser.py


    :param driver_spec: Value supplied for driver spec under the utility contract.
    :param tmp_path: Value supplied for tmp path under the utility contract.
    :param monkeypatch: Value supplied for monkeypatch under the utility contract.
    :return: None; the operation mutates state, writes output or performs cleanup in
        place.
    """
    db_path = tmp_path / "wizard_cancel" / "library.sqlite"
    assert not db_path.exists()

    # path, db_type, create parent, enable storage manager, strict bootstrap, startup-on-add, proceed
    wizard_input = "\n".join(
        [
            "",
            "",
            "y",
            "y",
            "n",
            "n",
            "n",
        ]
    ) + "\n"
    monkeypatch.setattr("sys.stdin", io.StringIO(wizard_input))

    rc = browser_main(
        [
            "--database",
            str(db_path),
            "--db-type",
            driver_spec.db_type,
            "--create-new-db",
            "--command",
            "tables",
        ]
    )
    assert rc == 1
    assert not db_path.exists()

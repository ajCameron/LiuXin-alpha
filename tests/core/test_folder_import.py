"""Folder imports preserve originals and keep managed copies tied to their Assets."""

from unittest.mock import Mock

import pytest

from LiuXin_alpha.core.claimed_work import OpenedWork, bound_options
from LiuXin_alpha.core.factory import create_core
from LiuXin_alpha.core.folder_import_steps import import_disk
from LiuXin_alpha.ingest.folder import FolderCopies
from LiuXin_alpha.ingest.native_disk import register_native_disk


def import_folder(library, *, checkpoint, **options):
    """Run an import on a library this process owns, as a job without a Core does."""
    options = bound_options(
        "run_ingest_disk_job",
        {"database_path": "unused", "db_type": "SQLite", **options},
    )
    work = OpenedWork("run_ingest_disk_job", options, library, checkpoint)
    return import_disk(work, options)


@pytest.fixture
def catalog(tmp_path):
    with create_core(
        database_path=tmp_path / "catalog.sqlite",
        db_type="SQLite",
        create=True,
        start_jobs=False,
        enable_maintenance=False,
    ) as core:
        yield core


def test_preview_does_not_register_stores_or_read_book_contents(tmp_path):
    source = tmp_path / "source"
    source.mkdir()
    (source / "book.epub").write_bytes(b"book")
    (source / "notes.txt").write_bytes(b"notes")
    library = Mock()
    report = register_native_disk(
        library, source, ebook_extensions=["epub"], preview_only=True
    )
    assert report.ebook_candidates == 1
    assert report.candidate_bytes == 4
    assert report.skipped_files == 1
    assert report.store_uuid == ""
    assert not library.storage.mock_calls


def test_import_copy_repeat_and_preview(catalog, tmp_path):
    source = tmp_path / "source"
    source.mkdir()
    (source / "one.epub").write_bytes(b"same book")
    (source / "two.epub").write_bytes(b"same book")
    (source / "ignore.bin").write_bytes(b"ignore")
    target = tmp_path / "managed"
    options = {"copy_root": str(target), "copy_name": "Managed"}
    first = import_folder(
        catalog.library,
        disk_path=str(source),
        folder_options=options,
        checkpoint=lambda: None,
    )
    assert not first["errors"]
    assert first["copied_assets"] == 1
    assert first["inserted_replicas"] == 2
    assert len(list(catalog.library.storage.iter_digital_asset_records())) == 1
    second = import_folder(
        catalog.library,
        disk_path=str(source),
        checkpoint=lambda: None,
        folder_options={"copy_store_uuid": first["destination_store_uuid"]},
    )
    assert not second["errors"]
    assert second["copied_assets"] == 0
    assert second["reused_copies"] == 1
    assert second["reused_replicas"] == 2
    assert (source / "one.epub").read_bytes() == b"same book"
    assert (source / "two.epub").read_bytes() == b"same book"
    assert len(list(catalog.library.storage.iter_replica_records())) == 3
    assert any(
        path.read_bytes() == b"same book"
        for path in target.rglob("*")
        if path.is_file()
    )


@pytest.mark.parametrize("destination", ["source", "source/child", "."])
def test_overlap_rejected_before_registration(catalog, tmp_path, destination):
    source = tmp_path / "source"
    source.mkdir()
    with pytest.raises(ValueError, match="overlap"):
        import_folder(
            catalog.library,
            disk_path=str(source),
            checkpoint=lambda: None,
            folder_options={"copy_root": str(tmp_path / destination)},
        )
    assert not list(catalog.library.storage.iter_stores())


def test_nonempty_destination_not_adopted(catalog, tmp_path):
    source = tmp_path / "source"
    source.mkdir()
    target = tmp_path / "target"
    target.mkdir()
    (target / "existing").write_bytes(b"keep")
    with pytest.raises(ValueError, match="empty or new"):
        import_folder(
            catalog.library,
            disk_path=str(source),
            checkpoint=lambda: None,
            folder_options={"copy_root": str(target)},
        )
    assert (target / "existing").read_bytes() == b"keep"
    assert not list(catalog.library.storage.iter_stores())


def test_copy_failure_keeps_registration_and_reports_error(
    catalog, tmp_path, monkeypatch
):
    source = tmp_path / "source"
    source.mkdir()
    (source / "book.epub").write_bytes(b"book")
    monkeypatch.setattr(FolderCopies, "_copy", Mock(side_effect=OSError("disk full")))
    report = import_folder(
        catalog.library,
        disk_path=str(source),
        checkpoint=lambda: None,
        folder_options={"copy_root": str(tmp_path / "target")},
    )
    assert "disk full" in report["errors"][0]
    assert report["copied_assets"] == 0
    assert report["inserted_assets"] == 1
    assert (source / "book.epub").read_bytes() == b"book"

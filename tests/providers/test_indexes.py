"""Snapshot atomicity, indexed paging, source confinement and calibre read-only evidence."""

import hashlib
import os

import pytest
from liuxin_alpha_plugins.providers.api import (
    ExternalIdentifier,
    MetadataClaim,
    ProviderCursorError,
    ProviderRecordRef,
    ProviderUnavailable,
    SourceRecord,
)
from liuxin_alpha_plugins.providers.index import IndexedProvider, build_index
from liuxin_alpha_plugins.providers.registry import ProviderRegistry

from LiuXin_alpha.metadata.providers.files import (
    FileCollectionProvider,
    build_files,
    file_asset,
    open_confined,
)


def records(n):
    for i in range(n):
        ref = ProviderRecordRef("source", "book", f"{i:06}")
        yield (
            SourceRecord(
                ref,
                (MetadataClaim("title", f"Book {i}"),),
                (ExternalIdentifier("isbn", str(i % 5)),),
            ),
            (),
        )


@pytest.mark.parametrize("size", [1, 7, 100])
def test_index_paging_and_rebinding(tmp_path, size):
    index = tmp_path / "index.sqlite"
    build_index(index, records(137), kind="local-files")
    with_provider = IndexedProvider("other-instance", index)
    try:
        registry = ProviderRegistry((with_provider,))
        seen, cursor = [], None
        while True:
            page = registry.enumerate_records(
                "other-instance", cursor=cursor, limit=size
            )
            seen.extend(page.items)
            cursor = page.next_cursor
            if cursor is None:
                break
        assert len(seen) == len({x.ref for x in seen}) == 137
        assert all(x.ref.provider_id == "other-instance" for x in seen)
        assert registry.get_record(seen[-1].ref) == seen[-1]
        page = registry.lookup("other-instance", ExternalIdentifier("isbn", "3"))
        assert len(page.items) == 27
        assert len(registry.search("other-instance", "Book 13").items) == 8
    finally:
        with_provider.close()


def test_failed_build_keeps_old_index_and_live_context(tmp_path):
    path = tmp_path / "index.sqlite"
    build_index(path, records(3), kind="local-files")
    old = IndexedProvider("source", path)
    try:

        def fail():
            yield from records(9)
            raise RuntimeError("interrupted")

        with pytest.raises(RuntimeError):
            build_index(path, fail(), kind="local-files")
        assert len(old.enumerate_records().items) == 3
        build_index(path, records(8), kind="local-files")
        assert len(old.enumerate_records().items) == 3
        new = IndexedProvider("source", path)
        try:
            assert len(new.enumerate_records().items) == 8
            cursor = old.enumerate_records(limit=1).next_cursor
            with pytest.raises(ProviderCursorError):
                new.enumerate_records(cursor=cursor)
        finally:
            new.close()
    finally:
        old.close()


@pytest.mark.parametrize(
    "relative",
    [
        "../outside",
        "/etc/passwd",
        "a/../../b",
        "a\\b",
        "C:secret",
        "link",
        "directory-link/file",
    ],
)
def test_confined_reader_rejects_escape_and_symlinks(tmp_path, relative):
    root = tmp_path / "root"
    root.mkdir()
    outside = tmp_path / "outside"
    outside.write_bytes(b"secret")
    (root / "link").symlink_to(outside)
    (root / "directory-link").symlink_to(tmp_path, target_is_directory=True)
    with pytest.raises(ProviderUnavailable):
        with open_confined(root, relative):
            pytest.fail("unsafe file opened")


@pytest.mark.parametrize("when", ["before", "during"])
def test_file_version_checks_before_and_after_stream(tmp_path, when):
    root = tmp_path / "root"
    root.mkdir()
    path = root / "book.txt"
    path.write_bytes(b"first")
    ref = ProviderRecordRef("source", "file", "book.txt")
    descriptor = file_asset(root, path, ref, "publication")
    index = tmp_path / "index.sqlite"
    build_index(
        index,
        [(SourceRecord(ref), [descriptor])],
        kind="local-files",
        metadata={"root": str(root)},
    )
    provider = FileCollectionProvider("source", index, root)
    try:
        if when == "before":
            path.write_bytes(b"changed")
        with pytest.raises(ProviderUnavailable, match="changed"):
            with provider.open_asset(descriptor.ref) as stream:
                assert stream.reader.read(5) == b"first"
                path.write_bytes(b"changed")
    finally:
        provider.close()


def tree_facts(root):
    return {
        str(p.relative_to(root)): (
            hashlib.sha256(p.read_bytes()).hexdigest(),
            p.stat().st_mtime_ns,
            p.stat().st_mode,
        )
        for p in root.rglob("*")
        if p.is_file()
    }


def test_calibre_snapshot_custom_fields_missing_file_and_no_source_writes(
    provision_calibre_library, tmp_path
):
    from liuxin_provider_calibre.plugin import refresh

    from LiuXin_alpha.utils.calibre_compat.database_generator import (
        CalibreLibraryBuilder,
    )

    library = provision_calibre_library(name="provider-calibre")
    builder = CalibreLibraryBuilder(library.root)
    builder.create_custom_column(label="note", name="Note", datatype="text")
    builder.create_custom_column(label="flag", name="Flag", datatype="bool")
    builder.create_custom_column(
        label="altseries", name="Other series", datatype="series"
    )
    builder.add_book(
        title="Foreign book",
        authors=["Writer"],
        formats={"EPUB": b"epub"},
        custom_values={"note": "Keep", "flag": False, "altseries": ("Saga", 2)},
    )
    before = tree_facts(library.root)
    path = tmp_path / "provider.sqlite"
    refresh("cal", {"root": str(library.root)}, path)
    assert tree_facts(library.root) == before
    provider = FileCollectionProvider("cal", path, library.root)
    try:
        rows = provider.enumerate_records().items
        assert len([r for r in rows if r.ref.kind == "custom-column"]) == 3
        book = next(r for r in rows if r.ref.kind == "book")
        assert any(c.value == "Foreign book" for c in book.claims)
        assert any(c.value == "Keep" for c in book.claims)
        assert any(c.value is False for c in book.claims)
        assert len(book.relations) == 3
        descriptor = provider.assets(book.ref).items[0]
        with provider.open_asset(descriptor.ref) as opened:
            assert opened.reader.read(100) == b"epub"
    finally:
        provider.close()
    assert tree_facts(library.root) == before
    next(library.root.rglob("*.epub")).unlink()
    refresh("cal", {"root": str(library.root)}, path)
    provider = FileCollectionProvider("cal", path, library.root)
    try:
        book = next(
            r for r in provider.enumerate_records().items if r.ref.kind == "book"
        )
        assert any(c.field == "calibre.missing-file" for c in book.claims)
    finally:
        provider.close()


@pytest.mark.parametrize("journal", ["metadata.db-wal", "metadata.db-journal"])
def test_calibre_refuses_active_source_and_never_falls_back(tmp_path, journal):
    from liuxin_provider_calibre.plugin import refresh

    root = tmp_path / "library"
    root.mkdir()
    (root / "metadata.db").write_bytes(b"invalid")
    (root / journal).write_bytes(b"active")
    with pytest.raises(ProviderUnavailable, match="journal"):
        refresh("cal", {"root": str(root)}, tmp_path / "index.sqlite")
    (root / journal).unlink()
    from LiuXin_alpha.utils.calibre_compat.calibre_database_emulation.errors import (
        CalibreError,
    )

    with pytest.raises(CalibreError):
        refresh("cal", {"root": str(root)}, tmp_path / "index.sqlite")
    assert not (tmp_path / "index.sqlite").exists()


def test_local_file_metadata_and_opf_only_mode(tmp_path):
    from liuxin_provider_calibre.plugin import refresh

    root = tmp_path / "collection"
    root.mkdir()
    (root / "book.txt").write_text("A small book\n\nSome text.")
    (root / "metadata.opf").write_text(
        """<?xml version="1.0"?><package xmlns="http://www.idpf.org/2007/opf" version="2.0"><metadata xmlns:dc="http://purl.org/dc/elements/1.1/"><dc:title>Sidecar title</dc:title><dc:creator>Sidecar author</dc:creator><dc:identifier id="id">urn:isbn:1234567890</dc:identifier></metadata></package>"""
    )
    before = tree_facts(root)
    for mode in ("local", "opf"):
        path = tmp_path / f"{mode}.sqlite"
        if mode == "local":
            build_files("files", {"root": str(root)}, path)
        else:
            refresh("files", {"root": str(root), "mode": "opf"}, path)
        provider = FileCollectionProvider("files", path, root)
        try:
            records = provider.enumerate_records().items
            assert len(records) == 1
            assert "Sidecar title" in {c.value for c in records[0].claims}
            assert {
                role for a in provider.assets(records[0].ref).items for role in a.roles
            } == {"metadata", "publication"}
        finally:
            provider.close()
    assert tree_facts(root) == before


def test_calibre_future_schema_rejected_without_replacement(
    provision_calibre_library, tmp_path
):
    import sqlite3

    from liuxin_provider_calibre.plugin import refresh

    from LiuXin_alpha.utils.calibre_compat.calibre_database_emulation import (
        CalibreUnsupportedVersionError,
    )

    library = provision_calibre_library(name="provider-future-schema")
    index = tmp_path / "calibre.sqlite"
    refresh("cal", {"root": str(library.root)}, index)
    original = index.read_bytes()
    connection = sqlite3.connect(library.root / "metadata.db")
    try:
        connection.execute("PRAGMA user_version=999999")
    finally:
        connection.close()
    with pytest.raises(CalibreUnsupportedVersionError):
        refresh("cal", {"root": str(library.root)}, index)
    assert index.read_bytes() == original


def test_opf_custom_assertions_survive_explicit_snapshot(tmp_path):
    import json
    from xml.sax.saxutils import quoteattr

    from liuxin_provider_calibre.plugin import refresh

    root = tmp_path / "source"
    root.mkdir()
    column = {
        "label": "note",
        "name": "Note",
        "datatype": "text",
        "is_multiple": {},
        "display": {},
        "#value#": "Keep this foreign value",
    }
    (root / "metadata.opf").write_text(
        '<package xmlns="http://www.idpf.org/2007/opf" version="2.0"><metadata xmlns:dc="http://purl.org/dc/elements/1.1/"><dc:title>One</dc:title><meta name="calibre:user_metadata:#note" content='
        + quoteattr(json.dumps(column))
        + "/></metadata></package>"
    )
    index = tmp_path / "opf.sqlite"
    refresh("cal", {"root": str(root), "mode": "opf"}, index)
    provider = IndexedProvider("cal", index)
    try:
        records = provider.enumerate_records().items
        book = next(record for record in records if record.ref.kind == "opf-book")
        assert book.relations
        definition = provider.get_record(book.relations[0].target)
        assert definition.ref.kind == "opf-custom-column"
        assert any("Keep this foreign value" in str(c.value) for c in book.claims)
        assert not any("#value#" in str(c.value) for c in definition.claims)
    finally:
        provider.close()


@pytest.mark.skipif(
    os.getenv("LIUXIN_RUN_PROVIDER_SCALE") != "1",
    reason="explicit 100k source-index scale gate",
)
def test_large_index_bounded_memory_and_query_plan(tmp_path):
    import tracemalloc

    path = tmp_path / "large.sqlite"
    tracemalloc.start()
    try:
        build_index(path, records(100_000), kind="local-files")
        _, peak = tracemalloc.get_traced_memory()
    finally:
        tracemalloc.stop()
    assert peak < 32 * 1024 * 1024
    provider = IndexedProvider("scale", path)
    try:
        statements = []
        provider._db.set_trace_callback(statements.append)
        assert (
            len(provider.lookup(ExternalIdentifier("isbn", "1"), limit=100).items)
            == 100
        )
        assert len(statements) <= 2
        plan = provider._db.execute(
            "EXPLAIN QUERY PLAN SELECT kind,id FROM identifiers WHERE namespace=? AND value=?",
            ("isbn", "1"),
        ).fetchall()
        assert any("identifiers_lookup" in str(row) for row in plan)
    finally:
        provider.close()

"""Bounded navigation, durable identities and untrusted OPDS link handling."""

import json
from dataclasses import replace

import pytest
from liuxin_alpha_plugins.providers.api import (
    ProviderAssetNotFound,
    ProviderCursorError,
    ProviderUnavailable,
)
from liuxin_alpha_plugins.providers.registry import ProviderRegistry

from LiuXin_alpha.providers.opds import OPDSProvider


def publication(identity):
    return {
        "metadata": {
            "identifier": "urn:book:" + str(identity),
            "title": {"en": "Book", "fr": "Livre"},
            "author": [{"name": "Writer"}],
        },
        "links": [
            {
                "rel": "http://opds-spec.org/acquisition/open-access",
                "href": f"files/{identity}.epub",
                "type": "application/epub+zip",
            }
        ],
        "images": [{"href": f"covers/{identity}.jpg", "type": "image/jpeg"}],
    }


def fake(provider, feeds):
    calls = []

    def read(url, **kwargs):
        calls.append((url, kwargs))
        value = feeds[url]
        return value if isinstance(value, bytes) else json.dumps(value).encode()

    provider.client.read = read
    return calls


def test_opds2_navigation_paging_survives_reopen_and_size_change(tmp_path):
    options = {
        "url": "https://feed.test/catalog",
        "state_path": str(tmp_path / "state.sqlite"),
    }
    feeds = {
        options["url"]: {
            "metadata": {"title": "Library"},
            "navigation": [{"title": "Next shelf", "href": "/shelf"}],
            "publications": [publication(i) for i in range(5)],
            "links": [{"rel": "next", "href": "/page2"}],
        },
        "https://feed.test/page2": {"publications": [publication(6)]},
        "https://feed.test/shelf": {"publications": [publication(7)]},
    }
    p = OPDSProvider("opds", options)
    calls = fake(p, feeds)
    first = ProviderRegistry([p]).browse("opds", limit=2)
    assert len(calls) == 1
    assert first.items[0].ref.kind == "collection"
    saved = first.items[1].ref
    p.close()
    p = OPDSProvider("opds", options)
    calls = fake(p, feeds)
    try:
        assert p.get_record(saved).ref == saved
        second = ProviderRegistry([p]).browse("opds", cursor=first.next_cursor, limit=4)
        assert len(second.items) == 4 and not calls
        third = p.browse(cursor=second.next_cursor)
        assert len(third.items) == 1 and third.next_cursor is None
        assert p.browse(first.items[0].ref).items[0].ref.external_id == "urn:book:7"
        assets = p.assets(saved, limit=1)
        assert assets.next_cursor is not None
        assert p.assets(saved, cursor=assets.next_cursor).items[0] != assets.items[0]
        with pytest.raises(ProviderCursorError):
            p.browse(first.items[0].ref, cursor=first.next_cursor)
        with pytest.raises(ProviderCursorError):
            p.browse(cursor=replace(first.next_cursor, token="made-up"))
        with pytest.raises(ProviderCursorError, match="snapshot"):
            p.browse(cursor=replace(first.next_cursor, snapshot_id="invented"))
    finally:
        p.close()


def test_opds1_links_languages_indirect_acquisition_and_xml_entities(tmp_path):
    p = OPDSProvider(
        "opds",
        {
            "url": "https://feed.test/catalog",
            "state_path": str(tmp_path / "state.sqlite"),
        },
    )
    atom = b"""<feed xmlns="http://www.w3.org/2005/Atom" xmlns:opds="http://opds-spec.org/2010/catalog"><id>root</id><title>Library</title><entry><id>urn:one</id><title xml:lang="fr">Livre</title><author><name>Writer</name></author><link rel="http://opds-spec.org/acquisition/open-access" href="book.epub" type="application/epub+zip"/><link rel="http://opds-spec.org/acquisition" href="token"><opds:indirectAcquisition type="application/epub+zip"/></link></entry></feed>"""
    feeds = {p.url: atom}
    fake(p, feeds)
    try:
        page = p.browse()
        assert page.items[0].claims[0].language == "fr"
        assert len(p.assets(page.items[0].ref).items) == 1
        feeds[p.url] = b'<!DOCTYPE x [<!ENTITY y "boom">]>' + atom
        with pytest.raises(ProviderUnavailable):
            p.browse()
    finally:
        p.close()


def test_opds_origin_credentials_and_next_loop(tmp_path):
    p = OPDSProvider(
        "opds",
        {
            "url": "https://feed.test/catalog",
            "state_path": str(tmp_path / "state.sqlite"),
            "username": "u",
            "password": "secret",
            "allowed_origins": ["https://cdn.test"],
        },
    )
    feeds = {
        p.url: {
            "publications": [publication(1)],
            "links": [{"rel": "next", "href": p.url}],
        }
    }
    fake(p, feeds)
    try:
        first = p.browse()
        with pytest.raises(ProviderCursorError, match="loop"):
            p.browse(cursor=first.next_cursor)
        assert p._headers("https://cdn.test/book") == {}
        assert p._headers(p.url)["Authorization"].startswith("Basic ")
        feeds[p.url] = {
            "navigation": [{"href": "https://attacker.test/", "title": "escape"}]
        }
        with pytest.raises(ProviderUnavailable, match="origins"):
            p.browse()
    finally:
        p.close()
    assert b"secret" not in (tmp_path / "state.sqlite").read_bytes()


def test_opds_revoked_advertisement_is_not_downloaded(tmp_path):
    p = OPDSProvider(
        "opds",
        {"url": "https://feed.test/catalog", "state_path": str(tmp_path / "state")},
    )
    feeds = {p.url: {"publications": [publication(1)]}}
    calls = fake(p, feeds)
    try:
        record = p.browse().items[0]
        asset = p.assets(record.ref).items[0]
        feeds[p.url] = {"publications": []}
        with pytest.raises(ProviderAssetNotFound, match="no longer"):
            with p.open_asset(asset.ref):
                pytest.fail("Revoked advertisement was opened")
        assert calls == [(p.url, {"credential_headers": {}})] * 2
    finally:
        p.close()


@pytest.mark.parametrize("restricted", ["buy", "borrow", "sample"])
def test_opds2_mixed_acquisition_relations_do_not_advertise_files(tmp_path, restricted):
    p = OPDSProvider(
        "opds",
        {"url": "https://feed.test/catalog", "state_path": str(tmp_path / "state")},
    )
    item = publication(1)
    item["images"] = []
    item["links"][0]["rel"] = [
        "http://opds-spec.org/acquisition",
        "http://opds-spec.org/acquisition/" + restricted,
    ]
    fake(p, {p.url: {"publications": [item]}})
    try:
        record = p.browse().items[0]
        assert p.assets(record.ref).items == ()
    finally:
        p.close()

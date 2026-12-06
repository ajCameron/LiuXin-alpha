"""
Bounded OPDS navigation with durable foreign identities and explicit origins.

OPDSProvider reads OPDS 1.2 Atom and OPDS 2.0 JSON feeds one page at a time. It
keeps the records it has seen, and pending continuations, in a small SQLite
state file, so identities stay stable and cursors survive between requests.
Publications advertise their direct acquisition links (plain or open access)
and cover images; indirect, borrow, buy and sample links are not advertised.

Example:
    >>> provider = OPDSProvider("gutenberg-opds", {  # doctest: +SKIP
    ...     "url": "https://www.gutenberg.org/ebooks.opds/",
    ...     "state_path": "/srv/liuxin/opds/gutenberg.sqlite",
    ... })
    >>> root = provider.browse(limit=20)  # doctest: +SKIP
"""

import base64
import json
import sqlite3
import threading
import uuid
import xml.etree.ElementTree as ET
from collections.abc import Generator, Mapping
from contextlib import contextmanager
from dataclasses import asdict
from pathlib import Path
from typing import Any, cast
from urllib.parse import quote, urljoin

from liuxin_alpha_plugins.providers.api import (
    BaseProvider,
    ExternalAssetDescriptor,
    ExternalIdentifier,
    MetadataClaim,
    ProviderAssetNotFound,
    ProviderAssetRef,
    ProviderAssetStream,
    ProviderCapabilities,
    ProviderCursor,
    ProviderCursorError,
    ProviderDescription,
    ProviderPage,
    ProviderRecordNotFound,
    ProviderRecordRef,
    ProviderUnavailable,
    ProviderUnsupported,
    SourceRecord,
)
from liuxin_alpha_plugins.providers.api.models import Operation, page_size
from liuxin_alpha_plugins.providers.http import (
    HttpByteReader,
    HttpClient,
    check_media_type,
    origin,
)
from liuxin_alpha_plugins.providers.json_values import (
    mapping,
    revision,
    sequence,
    string,
)
from liuxin_alpha_plugins.providers.paging import check_cursor, request_scope
from liuxin_alpha_plugins.providers.remote import asset, claims
from liuxin_alpha_plugins.providers.serialization import (
    read_asset,
    read_record,
    record_data,
)

ATOM = "{http://www.w3.org/2005/Atom}"
DC = "{http://purl.org/dc/terms/}"
ACQUIRE = "http://opds-spec.org/acquisition"
COVER = "http://opds-spec.org/image"


class OPDSProvider(BaseProvider):
    """
    Browse one page at a time; this adapter never crawls an entire catalogue.

    A record must have been seen in a browsed or searched feed before get_record
    resolves it. Collections are records of kind ``collection`` whose external ID
    is the feed URL; publications use the feed's identifier.

    Example:
        >>> page = provider.browse(limit=20)  # doctest: +SKIP
        >>> provider.browse(page.items[0].ref)  # doctest: +SKIP
    """

    def __init__(self, provider_id: str, options: Mapping[str, object]) -> None:
        """
        Validate the options, open or create the state file and describe the feed.

        Example:
            >>> provider = OPDSProvider("my-feed", {"url": "https://example.org/opds", "state_path": "/tmp/feed.sqlite"})  # doctest: +SKIP


        :param provider_id: Configured ID of this instance.
        :param options: ``url`` (root feed) and ``state_path`` are required;
            ``search_url`` (one ``{searchTerms}`` placeholder), ``allowed_origins``,
            and ``username``/``password`` for Basic authentication are optional.
            Credentials are sent only to the root feed's origin.
        :return: None.
        :raises ValueError: If an option is malformed, or the state file belongs
            to another provider ID or feed URL.
        :raises ProviderUnavailable: If ``url`` or ``state_path`` is missing or empty.
        """
        self.url = string(options.get("url"))
        self.search_url = options.get("search_url")
        if self.search_url is not None and (
            not isinstance(self.search_url, str)
            or self.search_url.count("{searchTerms}") != 1
        ):
            raise ValueError("search_url must contain one {searchTerms} placeholder.")
        extra = options.get("allowed_origins", [])
        if not isinstance(extra, (tuple, list)) or not all(
            isinstance(x, str) for x in cast(list[Any], extra)
        ):
            raise ValueError("allowed_origins must be a list of origins.")
        self.client = HttpClient((self.url, *cast(list[str], extra)))
        self._credentials: dict[str, str] = {}
        if options.get("username") is not None:
            username, password = (
                str(options["username"]),
                str(options.get("password", "")),
            )
            if ":" in username:
                raise ValueError(
                    "Basic authentication username cannot contain a colon."
                )
            self._credentials["Authorization"] = (
                "Basic "
                + base64.b64encode((username + ":" + password).encode()).decode()
            )
        state = Path(string(options.get("state_path")))
        state.parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.RLock()
        self._db = sqlite3.connect(state, check_same_thread=False)
        try:
            self._db.executescript("""
                CREATE TABLE IF NOT EXISTS identity(provider TEXT, url TEXT);
                CREATE TABLE IF NOT EXISTS records(kind TEXT,id TEXT,feed TEXT,payload TEXT,PRIMARY KEY(kind,id));
                CREATE TABLE IF NOT EXISTS assets(id TEXT PRIMARY KEY,kind TEXT,record_id TEXT,payload TEXT);
                CREATE TABLE IF NOT EXISTS continuations(token TEXT PRIMARY KEY,operation TEXT,scope TEXT,payload TEXT);
            """)
            identity = self._db.execute("SELECT provider,url FROM identity").fetchall()
            if identity and identity != [(provider_id, self.url)]:
                raise ValueError("OPDS state belongs to another configured source.")
            if not identity:
                self._db.execute(
                    "INSERT INTO identity VALUES(?,?)", (provider_id, self.url)
                )
            self._db.commit()
        except BaseException:
            self._db.close()
            raise
        self._description = ProviderDescription(
            provider_id,
            "opds",
            "OPDS",
            ProviderCapabilities(
                search=self.search_url is not None,
                assets=True,
                remote=True,
                open_asset=True,
                browse=True,
            ),
        )

    @property
    def description(self) -> ProviderDescription:
        """
        Return the description built at construction.

        Search is advertised only when a search template is configured.

        Example:
            >>> provider.description.capabilities.browse  # doctest: +SKIP
            True


        :return: The description.
        """
        return self._description

    def close(self) -> None:
        """
        Close the state file.

        Example:
            >>> provider.close()  # doctest: +SKIP


        :return: None.
        """
        with self._lock:
            self._db.close()

    def _headers(self, url: str) -> dict[str, str]:
        """
        Return the credential headers for a URL on the root feed's origin, else none.

        Example:
            >>> provider._headers("https://cdn.example.net/book.epub")  # doctest: +SKIP
            {}


        :param url: URL about to be requested.
        :return: The Authorization header, or an empty dict.
        """
        return self._credentials if origin(url) == origin(self.url) else {}

    def _link(self, base: str, href: Any) -> str:
        """
        Resolve a feed link against its base and require a configured origin.

        Example:
            >>> provider._link("https://example.org/opds/", "page2.xml")  # doctest: +SKIP
            'https://example.org/opds/page2.xml'


        :param base: URL the link is relative to.
        :param href: The link's href value.
        :return: The absolute URL.
        :raises ProviderUnavailable: If href is not text or the target is outside
            the configured origins.
        """
        target = urljoin(base, string(href))
        if origin(target) not in self.client.origins:
            raise ProviderUnavailable("OPDS link is outside configured origins.")
        return target

    def _parse_json(
        self, data: dict[str, Any], url: str
    ) -> tuple[list[Any], str | None]:
        """
        Parse an OPDS 2.0 JSON feed into records, their assets and the next page's URL.

        Navigation and facet links become collection records; publications become
        publication records, identified by ``metadata.identifier``, else their self
        link, else their first direct acquisition link.

        Example:
            >>> entries, next_url = provider._parse_json(feed, "https://example.org/opds.json")  # doctest: +SKIP


        :param data: Decoded feed object.
        :param url: URL the feed was read from, for resolving links.
        :return: (record, assets) pairs in feed order, and the next URL or None.
        :raises ProviderUnavailable: If the feed is malformed, links leave the
            configured origins, or there is more than one next link.
        """
        entries: list[Any] = []
        collections = [data, *[mapping(x) for x in sequence(data.get("groups", []))]]
        for collection in collections:
            navigation = list(sequence(collection.get("navigation", [])))
            for facet in sequence(collection.get("facets", [])):
                navigation.extend(sequence(mapping(facet).get("links", [])))
            for link in navigation:
                link = mapping(link)
                target = self._link(url, link["href"])
                ref = ProviderRecordRef(
                    self.description.provider_id, "collection", target
                )
                entries.append(
                    (
                        SourceRecord(
                            ref, claims("title", link.get("title")), source_uri=target
                        ),
                        (),
                    )
                )
            for publication in sequence(collection.get("publications", [])):
                publication = mapping(publication)
                metadata = mapping(publication.get("metadata", {}))
                links = [mapping(x) for x in sequence(publication.get("links", []))]

                def relations(link: dict[str, Any]) -> list[str]:
                    """
                    Return a link's relations, whether given as one string or a list.

                    Example:
                        >>> relations({"rel": "self"})  # doctest: +SKIP
                        ['self']


                    :param link: Decoded link object.
                    :return: Its relation values.
                    """
                    rel = link.get("rel", [])
                    return [rel] if isinstance(rel, str) else sequence(rel)

                self_urls = [
                    self._link(url, x["href"]) for x in links if "self" in relations(x)
                ]
                direct = [
                    x
                    for x in links
                    if any(
                        r in (ACQUIRE, ACQUIRE + "/open-access") for r in relations(x)
                    )
                    and not mapping(x.get("properties", {})).get("indirectAcquisition")
                ]
                direct = [
                    x
                    for x in direct
                    if not any(
                        r.startswith(ACQUIRE + "/") and r != ACQUIRE + "/open-access"
                        for r in relations(x)
                    )
                ]
                identity = metadata.get("identifier") or (
                    self_urls[0]
                    if self_urls
                    else self._link(url, direct[0]["href"])
                    if direct
                    else None
                )
                ref = ProviderRecordRef(
                    self.description.provider_id, "publication", string(identity)
                )
                fields: list[MetadataClaim] = []
                for name, field in (
                    ("title", "title"),
                    ("subtitle", "subtitle"),
                    ("description", "description"),
                    ("language", "language"),
                    ("modified", "modified"),
                    ("published", "publication-date"),
                ):
                    value = metadata.get(name)
                    if isinstance(value, dict):
                        for language, text in mapping(value).items():
                            fields.extend(claims(field, text, language=language))
                    else:
                        fields.extend(claims(field, value))
                for name, field in (
                    ("author", "author"),
                    ("publisher", "publisher"),
                    ("subject", "subject"),
                ):
                    values = metadata.get(name, [])
                    for value in (
                        sequence(values) if isinstance(values, list) else [values]
                    ):
                        fields.extend(
                            claims(
                                field,
                                mapping(value).get("name")
                                if isinstance(value, dict)
                                else value,
                            )
                        )
                advertised: list[ExternalAssetDescriptor] = []
                for link, role in [(x, "publication") for x in direct] + [
                    (mapping(x), "cover")
                    for x in sequence(publication.get("images", []))
                ]:
                    target = self._link(url, link["href"])
                    advertised.append(
                        asset(
                            ref, target, target, media_type=link.get("type"), role=role
                        )
                    )
                ids = (ExternalIdentifier("uri", str(identity)),)
                record = SourceRecord(
                    ref,
                    tuple(fields),
                    ids,
                    revision=revision(publication),
                    source_uri=self_urls[0] if self_urls else url,
                )
                entries.append((record, tuple(advertised)))
        next_url = None
        for link in sequence(data.get("links", [])):
            link = mapping(link)
            rel = link.get("rel", [])
            if rel == "next" or isinstance(rel, list) and "next" in rel:
                if next_url is not None:
                    raise ProviderUnavailable("OPDS feed has multiple next links.")
                next_url = self._link(url, link["href"])
        return entries, next_url

    def _parse_atom(self, raw: bytes, url: str) -> tuple[list[Any], str | None]:
        """
        Parse an OPDS 1.2 Atom feed into records, their assets and the next page's URL.

        Documents with a DOCTYPE or entity declaration are refused before parsing.
        Entries without acquisition links but with an Atom or OPDS link become
        collection records; the rest become publication records identified by
        their Atom id. ``xml:base`` is honoured.

        Example:
            >>> entries, next_url = provider._parse_atom(raw, "https://example.org/opds")  # doctest: +SKIP


        :param raw: Feed bytes.
        :param url: URL the feed was read from, for resolving links.
        :return: (record, assets) pairs in feed order, and the next URL or None.
        :raises ProviderUnavailable: If the XML is refused or malformed, is not an
            Atom feed, links leave the configured origins, or there is more than
            one next link.
        """
        if b"<!DOCTYPE" in raw.upper() or b"<!ENTITY" in raw.upper():
            raise ProviderUnavailable(
                "OPDS XML declarations/entities are not accepted."
            )
        try:
            root = ET.fromstring(raw)
        except ET.ParseError:
            raise ProviderUnavailable("Malformed OPDS XML.") from None
        if root.tag != ATOM + "feed":
            raise ProviderUnavailable("Expected an OPDS Atom feed.")
        base = urljoin(url, root.get("{http://www.w3.org/XML/1998/namespace}base", ""))
        entries: list[Any] = []
        for entry in root.findall(ATOM + "entry"):
            entry_base = urljoin(
                base, entry.get("{http://www.w3.org/XML/1998/namespace}base", "")
            )
            links = entry.findall(ATOM + "link")
            acquisition = [
                link
                for link in links
                if link.get("rel") in (ACQUIRE, ACQUIRE + "/open-access")
                and not len(link)
            ]
            if not acquisition:
                navigation = [
                    link
                    for link in links
                    if link.get("rel", "alternate") in ("subsection", "alternate")
                    and (
                        "atom" in link.get("type", "") or "opds" in link.get("type", "")
                    )
                ]
                if navigation:
                    target = self._link(entry_base, navigation[0].get("href"))
                    entries.append(
                        (
                            SourceRecord(
                                ProviderRecordRef(
                                    self.description.provider_id, "collection", target
                                ),
                                claims("title", entry.findtext(ATOM + "title")),
                                source_uri=target,
                            ),
                            (),
                        )
                    )
                    continue
            identity = string(entry.findtext(ATOM + "id"))
            ref = ProviderRecordRef(
                self.description.provider_id, "publication", identity
            )
            fields: list[MetadataClaim] = []
            for tag, field in (
                (ATOM + "title", "title"),
                (ATOM + "summary", "description"),
                (ATOM + "content", "description"),
                (ATOM + "updated", "modified"),
                (DC + "publisher", "publisher"),
                (DC + "language", "language"),
                (DC + "issued", "publication-date"),
            ):
                for node in entry.findall(tag):
                    fields.extend(
                        claims(
                            field,
                            "".join(node.itertext()),
                            language=node.get(
                                "{http://www.w3.org/XML/1998/namespace}lang"
                            ),
                        )
                    )
            fields.extend(
                claims(
                    "author",
                    [
                        author.findtext(ATOM + "name")
                        for author in entry.findall(ATOM + "author")
                    ],
                )
            )
            fields.extend(
                claims(
                    "subject",
                    [
                        category.get("term")
                        for category in entry.findall(ATOM + "category")
                    ],
                )
            )
            ids = tuple(
                ExternalIdentifier("uri", value)
                for value in [
                    identity,
                    *[string(x.text) for x in entry.findall(DC + "identifier")],
                ]
            )
            advertised: list[ExternalAssetDescriptor] = []
            for link in links:
                role = (
                    "publication"
                    if link in acquisition
                    else "cover"
                    if link.get("rel") in (COVER, COVER + "/thumbnail")
                    else None
                )
                if role is not None:
                    target = self._link(entry_base, link.get("href"))
                    advertised.append(
                        asset(
                            ref, target, target, media_type=link.get("type"), role=role
                        )
                    )
            entries.append(
                (
                    SourceRecord(
                        ref,
                        tuple(fields),
                        ids,
                        revision=revision(ET.tostring(entry).decode()),
                        source_uri=url,
                    ),
                    tuple(advertised),
                )
            )
        next_links = [
            self._link(base, x.get("href"))
            for x in root.findall(ATOM + "link")
            if x.get("rel") == "next"
        ]
        if len(next_links) > 1:
            raise ProviderUnavailable("OPDS feed has multiple next links.")
        return entries, next_links[0] if next_links else None

    def _fetch(self, url: str) -> tuple[list[SourceRecord], str | None]:
        """
        Read and parse one feed page and replace what the state file holds for it.

        The page's previous records and assets are deleted first, so an
        advertisement the feed has withdrawn cannot be opened later.

        Example:
            >>> records, next_url = provider._fetch("https://example.org/opds")  # doctest: +SKIP


        :param url: Feed page URL on a configured origin.
        :return: The page's distinct records, in feed order, and the next URL or None.
        :raises ProviderUnavailable: If the request fails, the feed is malformed, or
            it repeats an identity with different content.
        """
        raw = self.client.read(url, credential_headers=self._headers(url))
        try:
            entries, next_url = (
                self._parse_json(mapping(json.loads(raw)), url)
                if raw.lstrip().startswith(b"{")
                else self._parse_atom(raw, url)
            )
            with self._lock, self._db:
                self._db.execute(
                    "DELETE FROM assets WHERE (kind,record_id) IN (SELECT kind,id FROM records WHERE feed=?)",
                    (url,),
                )
                self._db.execute("DELETE FROM records WHERE feed=?", (url,))
                seen: dict[ProviderRecordRef, SourceRecord] = {}
                for record, assets in entries:
                    if record.ref in seen:
                        if seen[record.ref] != record:
                            raise ProviderUnavailable(
                                "OPDS feed has conflicting duplicate identities."
                            )
                        continue
                    seen[record.ref] = record
                    self._db.execute(
                        "INSERT OR REPLACE INTO records VALUES(?,?,?,?)",
                        (
                            record.ref.kind,
                            record.ref.external_id,
                            url,
                            json.dumps(record_data(record)),
                        ),
                    )
                    self._db.execute(
                        "DELETE FROM assets WHERE kind=? AND record_id=?",
                        (record.ref.kind, record.ref.external_id),
                    )
                    self._db.executemany(
                        "INSERT OR REPLACE INTO assets VALUES(?,?,?,?)",
                        (
                            (
                                a.ref.external_id,
                                a.record_ref.kind,
                                a.record_ref.external_id,
                                json.dumps(asdict(a)),
                            )
                            for a in assets
                        ),
                    )
            return list(seen.values()), next_url
        except ValueError, TypeError, KeyError, RecursionError:
            raise ProviderUnavailable("Malformed OPDS catalogue metadata.") from None

    def get_record(self, ref: ProviderRecordRef) -> SourceRecord:
        """
        Return a record from the state file, as last seen in its feed.

        Example:
            >>> provider.get_record(page.items[0].ref)  # doctest: +SKIP


        :param ref: Reference to a record this provider has returned.
        :return: The record.
        :raises ProviderRecordNotFound: If it belongs to another provider or has not
            been seen in a feed yet.
        """
        if ref.provider_id != self.description.provider_id:
            raise ProviderRecordNotFound(
                "Record belongs to another OPDS source.", ref=ref
            )
        with self._lock:
            row = self._db.execute(
                "SELECT payload FROM records WHERE kind=? AND id=?",
                (ref.kind, ref.external_id),
            ).fetchone()
        if row is None:
            raise ProviderRecordNotFound(
                "Browse the feed before resolving this identity.", ref=ref
            )
        return read_record(json.loads(row[0]), ref.provider_id)

    def _browse(
        self,
        operation: Operation,
        scope: str,
        url: str,
        cursor: ProviderCursor | None,
        limit: int,
    ) -> ProviderPage[SourceRecord]:
        """
        Return one page of a feed's records, following next links past empty pages.

        A continuation stores the unreturned records, the next URL and the pages
        visited in the state file under a random token. Following empty pages
        stops with ProviderUnavailable each time the visited count reaches a
        multiple of eight, and one traversal visits at most 256 feed pages.

        Example:
            >>> provider._browse("browse", request_scope("root"), provider.url, None, 20)  # doctest: +SKIP


        :param operation: ``browse`` or ``search``.
        :param scope: Request fingerprint from request_scope.
        :param url: First feed page of the request.
        :param cursor: Continuation from a previous page, or None.
        :param limit: Most records to return, from 1 to MAX_PAGE_SIZE.
        :return: A live page of records.
        :raises ProviderCursorError: If the cursor is misbound or unknown, names a
            snapshot, or the traversal loops or exceeds its page budget.
        :raises ProviderUnavailable: If too many empty pages follow in one request.
        """
        page_size(limit)
        pid = self.description.provider_id
        check_cursor(
            cursor, provider_id=pid, snapshot_id=None, operation=operation, scope=scope
        )
        if cursor is not None and cursor.snapshot_id is not None:
            raise ProviderCursorError("Live OPDS continuation cannot name a snapshot.")
        state: dict[str, Any] = {"url": url, "visited": [], "items": [], "next": None}
        if cursor is not None:
            with self._lock:
                row = self._db.execute(
                    "SELECT payload FROM continuations WHERE token=? AND operation=? AND scope=?",
                    (cursor.token, operation, scope),
                ).fetchone()
            if row is None:
                raise ProviderCursorError("Unknown OPDS continuation.")
            state = json.loads(row[0])
        while not state["items"]:
            if state["url"] in state["visited"] or len(state["visited"]) >= 256:
                raise ProviderCursorError(
                    "OPDS pagination loop or page budget exceeded."
                )
            items, next_url = self._fetch(state["url"])
            state["items"] = [record_data(r) for r in items]
            state["next"] = next_url
            state["visited"].append(state["url"])
            if state["items"] or next_url is None:
                break
            state["url"] = next_url
            if len(state["visited"]) % 8 == 0:
                raise ProviderUnavailable(
                    "OPDS empty-page navigation exceeded this request's budget."
                )
        chosen = state["items"][:limit]
        state["items"] = state["items"][limit:]
        more = bool(state["items"] or state["next"])
        continuation = None
        if more:
            if not state["items"]:
                state["url"] = state["next"]
            key = uuid.uuid4().hex
            with self._lock, self._db:
                self._db.execute(
                    "INSERT INTO continuations VALUES(?,?,?,?)",
                    (key, operation, scope, json.dumps(state)),
                )
            continuation = ProviderCursor(pid, None, operation, scope, key)
        return ProviderPage(
            pid,
            tuple(read_record(r, pid) for r in chosen),
            "more" if more else "complete",
            None,
            continuation,
        )

    def browse(
        self,
        ref: ProviderRecordRef | None = None,
        *,
        cursor: ProviderCursor | None = None,
        limit: int = 100,
    ) -> ProviderPage[SourceRecord]:
        """
        List the root feed, or a collection record's feed, one page at a time.

        Example:
            >>> root = provider.browse(limit=20)  # doctest: +SKIP


        :param ref: Collection record to open, or None for the root feed.
        :param cursor: Continuation from a previous page of the same feed, or None.
        :param limit: Most records to return, from 1 to MAX_PAGE_SIZE.
        :return: A live page of records.
        :raises ProviderRecordNotFound: If the record has not been seen.
        :raises ProviderUnsupported: If the record is a publication, not a collection.
        """
        if ref is not None:
            self.get_record(ref)
            if ref.kind != "collection":
                raise ProviderUnsupported(
                    "Only OPDS collection records can be browsed."
                )
        url = self.url if ref is None else ref.external_id
        scope = (
            request_scope("root")
            if ref is None
            else request_scope("ref", ref.kind, ref.external_id)
        )
        return self._browse("browse", scope, url, cursor, limit)

    def search(
        self, query: str, *, cursor: ProviderCursor | None = None, limit: int = 100
    ) -> ProviderPage[SourceRecord]:
        """
        Fill the configured search template with the query and page its results.

        Example:
            >>> provider.search("Austen", limit=20)  # doctest: +SKIP


        :param query: Search text, percent-encoded into the template.
        :param cursor: Continuation from a previous page of the same search, or None.
        :param limit: Most records to return, from 1 to MAX_PAGE_SIZE.
        :return: A live page of records.
        :raises ProviderUnsupported: If no search template is configured.
        """
        if not isinstance(self.search_url, str):
            raise ProviderUnsupported(
                "Configure this feed's OPDS search template first."
            )
        url = self._link(
            self.url, self.search_url.replace("{searchTerms}", quote(query, safe=""))
        )
        return self._browse("search", request_scope(query), url, cursor, limit)

    def assets(
        self,
        ref: ProviderRecordRef,
        *,
        cursor: ProviderCursor | None = None,
        limit: int = 100,
    ) -> ProviderPage[ExternalAssetDescriptor]:
        """
        Page the advertisements stored for a record when its feed was last read.

        Example:
            >>> provider.assets(page.items[0].ref)  # doctest: +SKIP


        :param ref: Record whose assets to list.
        :param cursor: Continuation from a previous page for the same record, or None.
        :param limit: Most descriptors to return, from 1 to MAX_PAGE_SIZE.
        :return: A page of descriptors ordered by asset ID.
        :raises ProviderRecordNotFound: If the record has not been seen.
        :raises ProviderCursorError: If the cursor is misbound or names a snapshot.
        """
        self.get_record(ref)
        page_size(limit)
        scope = request_scope(ref.kind, ref.external_id)
        check_cursor(
            cursor,
            provider_id=ref.provider_id,
            snapshot_id=None,
            operation="assets",
            scope=scope,
        )
        if cursor is not None and cursor.snapshot_id is not None:
            raise ProviderCursorError("Live OPDS continuation cannot name a snapshot.")
        with self._lock:
            rows = self._db.execute(
                "SELECT id,payload FROM assets WHERE kind=? AND record_id=? AND id>? ORDER BY id LIMIT ?",
                (
                    ref.kind,
                    ref.external_id,
                    "" if cursor is None else cursor.token,
                    limit + 1,
                ),
            ).fetchall()
        more = len(rows) > limit
        chosen = rows[:limit]
        next_cursor = (
            ProviderCursor(ref.provider_id, None, "assets", scope, chosen[-1][0])
            if more
            else None
        )
        return ProviderPage(
            ref.provider_id,
            tuple(read_asset(json.loads(x[1]), ref.provider_id) for x in chosen),
            "more" if more else "complete",
            None,
            next_cursor,
        )

    @contextmanager
    def open_asset(self, ref: ProviderAssetRef) -> Generator[ProviderAssetStream]:
        """
        Re-read the asset's feed page, then stream it if the feed still advertises it.

        Re-reading first means an expired or revoked advertisement is not opened
        from stale state.

        Example:
            >>> with provider.open_asset(ref) as stream:  # doctest: +SKIP
            ...     data = stream.reader.read(65536)


        :param ref: Reference to an asset this provider advertised.
        :return: A context manager yielding the stream; the response closes on exit.
        :raises ProviderAssetNotFound: If the asset is foreign, unknown or no longer
            advertised.
        :raises ProviderUnavailable: If the feed or file request fails or the media
            type differs.
        """
        if ref.provider_id != self.description.provider_id:
            raise ProviderAssetNotFound(
                "Asset belongs to another OPDS source.", ref=ref
            )
        with self._lock:
            row = self._db.execute(
                "SELECT a.payload,r.feed FROM assets a JOIN records r ON r.kind=a.kind AND r.id=a.record_id WHERE a.id=?",
                (ref.external_id,),
            ).fetchone()
        if row is None:
            raise ProviderAssetNotFound("Unknown OPDS asset.", ref=ref)
        self._fetch(row[1])  # Expired/revoked advertisements must not be resurrected.
        with self._lock:
            current = self._db.execute(
                "SELECT payload FROM assets WHERE id=?", (ref.external_id,)
            ).fetchone()
        if current is None:
            raise ProviderAssetNotFound("OPDS asset is no longer advertised.", ref=ref)
        descriptor = read_asset(json.loads(current[0]), ref.provider_id)
        url = descriptor.locations[0].locator
        with self.client.open(url, credential_headers=self._headers(url)) as response:
            check_media_type(response.headers, descriptor.media_type)
            yield ProviderAssetStream(descriptor, HttpByteReader(response))

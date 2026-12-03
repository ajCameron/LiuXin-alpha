"""
Immutable source assertions; none of these values establishes local ownership.

Source keys, values, locations and cursors are preserved exactly. Only explicitly
named vocabulary tokens (provider IDs, kinds and algorithms) have a syntax rule.
Records are source entities, not implicit canonical Works or DigitalAssets.
"""

from __future__ import annotations

import math
import re
from dataclasses import dataclass
from datetime import date
from typing import Literal

API_VERSION = 1
MAX_PAGE_SIZE = 1000
type Operation = Literal["lookup", "search", "enumerate_records", "assets", "browse"]
type PageStatus = Literal["complete", "more", "truncated"]


# Todo: This feels like it belongs in utils somewhere - have seen this pattern before
#   Review note (2026-12-03): providers may not import utils or any other domain
#   package (scripts/check_layer_direction.py), and external Provider packages import
#   has_type, text, token and page_size from here, so they are part of the Provider
#   SDK. A shared home would be a neutral package that providers may import, with
#   these names re-exported here.
def has_type(value: object, expected: type[object] | tuple[type[object], ...]) -> bool:
    """
    Validate values arriving from untyped plugins despite static annotations.

    Plugins are not type-checked against this package, so a value annotated as
    ``str`` may arrive as anything. This is ``isinstance``, named for that purpose.

    Example:
        >>> has_type("abc", str), has_type(3, (str, bytes))
        (True, False)


    :param value: Value supplied by a plugin or caller.
    :param expected: Type, or tuple of types, the value must be an instance of.
    :return: Whether the value is an instance of the expected type.
    """
    return isinstance(value, expected)


# Todo: Agai, feels like a util
#   Review note (2026-12-03): see has_type above.
def text(value: str, name: str) -> None:
    """
    Validate nonempty source text without rewriting it.

    The value is not stripped or normalized; only emptiness and NUL are rejected.

    Example:
        >>> text("Pride and Prejudice", "title")
        >>> text("", "title")
        Traceback (most recent call last):
        ValueError: title must be nonempty text without NUL.


    :param value: Text to check.
    :param name: Field name used in the error message.
    :return: None.
    :raises ValueError: If the value is not a string, is empty or contains NUL.
    """
    if not has_type(value, str) or not value or "\x00" in value:
        raise ValueError(f"{name} must be nonempty text without NUL.")


def token(value: str, name: str) -> None:
    """
    Require an already canonical vocabulary token; never silently merge IDs.

    A token is lowercase ASCII letters and digits, then any of those or ``_.-``.
    Values are not lowercased for the caller, so ``"OPDS"`` and ``"opds"`` cannot
    become the same identity by accident.

    Example:
        >>> token("open-library", "provider_id")
        >>> token("OpenLibrary", "provider_id")
        Traceback (most recent call last):
        ValueError: provider_id must be a lowercase vocabulary token.


    :param value: Token to check.
    :param name: Field name used in the error message.
    :return: None.
    :raises ValueError: If the value is not a string in token syntax.
    """
    if not has_type(value, str) or not re.fullmatch(r"[a-z0-9][a-z0-9_.-]*", value):
        raise ValueError(f"{name} must be a lowercase vocabulary token.")


def page_size(value: int) -> int:
    """
    Reject coercion and unbounded page requests.

    Example:
        >>> page_size(100)
        100
        >>> page_size(True)
        Traceback (most recent call last):
        ValueError: limit must be an integer from 1 to 1000.


    :param value: Requested page size; booleans and other integer subclasses are rejected.
    :return: The page size, unchanged.
    :raises ValueError: If the value is not an int from 1 to MAX_PAGE_SIZE.
    """
    if type(value) is not int or not 1 <= value <= MAX_PAGE_SIZE:
        raise ValueError(f"limit must be an integer from 1 to {MAX_PAGE_SIZE}.")
    return value


@dataclass(frozen=True, slots=True)
class ProviderRecordRef:
    """
    Identify one entity kind in one configured source instance.

    ``external_id`` is opaque. A publication and a title may share a numeric key
    without denoting the same record. Identity is stable across query operations.

    Example:
        >>> ProviderRecordRef("openlibrary", "work", "OL45883W").kind
        'work'
    """

    provider_id: str
    kind: str
    external_id: str

    def __post_init__(self) -> None:
        """
        Validate the provider ID and kind as tokens and the external ID as text.

        Example:
            >>> ProviderRecordRef("openlibrary", "Work", "OL45883W")
            Traceback (most recent call last):
            ValueError: kind must be a lowercase vocabulary token.


        :return: None.
        :raises ValueError: If a field fails its token or text rule.
        """
        token(self.provider_id, "provider_id")
        token(self.kind, "kind")
        text(self.external_id, "external_id")


@dataclass(frozen=True, slots=True)
class ProviderAssetRef:
    """
    Identify an advertised asset in one configured source, without verifying it.

    Example:
        >>> ProviderAssetRef("gutenberg", "1342/epub").external_id
        '1342/epub'
    """

    provider_id: str
    external_id: str

    def __post_init__(self) -> None:
        """
        Validate the provider ID as a token and the external ID as text.

        Example:
            >>> ProviderAssetRef("gutenberg", "")
            Traceback (most recent call last):
            ValueError: external_id must be nonempty text without NUL.


        :return: None.
        :raises ValueError: If a field fails its token or text rule.
        """
        token(self.provider_id, "provider_id")
        text(self.external_id, "external_id")


@dataclass(frozen=True, slots=True)
class ProviderCapabilities:
    """
    Advertise implemented operations; every optional operation has an API method.

    ``remote`` describes source access, not permission to connect. Transport and
    credential policy belong to the configured plugin and application host.

    Example:
        >>> ProviderCapabilities(search=True, remote=True).lookup
        False
    """

    lookup: bool = False
    search: bool = False
    enumerate_records: bool = False
    assets: bool = False
    remote: bool = False
    open_asset: bool = False
    browse: bool = False

    def __post_init__(self) -> None:
        """
        Require every flag to be a real bool, not a truthy value.

        Example:
            >>> ProviderCapabilities(search=1)
            Traceback (most recent call last):
            ValueError: search must be a boolean.


        :return: None.
        :raises ValueError: If a flag is not a bool.
        """
        for name in (
            "lookup",
            "search",
            "enumerate_records",
            "assets",
            "remote",
            "open_asset",
            "browse",
        ):
            if type(getattr(self, name)) is not bool:
                raise ValueError(f"{name} must be a boolean.")


@dataclass(frozen=True, slots=True)
class ProviderDescription:
    """
    Describe an instance passively, without source probing or credentials.

    ``kind`` identifies the implementation family; ``provider_id`` identifies a
    configuration. A pinned snapshot ID must change when its record set changes.

    Example:
        >>> description = ProviderDescription("local-books", "local-files", "My books")
        >>> description.capabilities.search, description.api_version
        (False, 1)
    """

    provider_id: str
    kind: str
    label: str
    capabilities: ProviderCapabilities = ProviderCapabilities()
    snapshot_id: str | None = None
    api_version: int = API_VERSION

    def __post_init__(self) -> None:
        """
        Validate identities, label and capabilities, and require API version one.

        Example:
            >>> ProviderDescription("local-books", "local-files", "My books", api_version=2)
            Traceback (most recent call last):
            ValueError: Unsupported Provider API version.


        :return: None.
        :raises ValueError: If a field is malformed or the API version is not API_VERSION.
        """
        token(self.provider_id, "provider_id")
        token(self.kind, "kind")
        text(self.label, "label")
        if not has_type(self.capabilities, ProviderCapabilities):
            raise ValueError("capabilities must be ProviderCapabilities.")
        if self.snapshot_id is not None:
            text(self.snapshot_id, "snapshot_id")
        if type(self.api_version) is not int or self.api_version != API_VERSION:
            raise ValueError("Unsupported Provider API version.")


@dataclass(frozen=True, slots=True)
class ExternalIdentifier:
    """
    Preserve a source identifier; namespace-specific matching belongs to its adapter.

    The value is kept as the source spelled it: an ISBN keeps its hyphens.

    Example:
        >>> ExternalIdentifier("isbn", "978-0-14-143951-8").value
        '978-0-14-143951-8'
    """

    namespace: str
    value: str

    def __post_init__(self) -> None:
        """
        Validate the namespace as a token and the value as text.

        Example:
            >>> ExternalIdentifier("ISBN", "9780141439518")
            Traceback (most recent call last):
            ValueError: namespace must be a lowercase vocabulary token.


        :return: None.
        :raises ValueError: If a field fails its token or text rule.
        """
        token(self.namespace, "namespace")
        text(self.value, "value")


@dataclass(frozen=True, slots=True)
class PartialDate:
    """
    Retain calendar precision without substituting a day or month.

    Example:
        >>> PartialDate(1813).month is None
        True
    """

    year: int
    month: int | None = None
    day: int | None = None

    def __post_init__(self) -> None:
        """
        Require integer components, a month for any day, and a real calendar date.

        Example:
            >>> PartialDate(1813, 2, 30)
            Traceback (most recent call last):
            ValueError: day is out of range for month


        :return: None.
        :raises ValueError: If a component is not an int, a day lacks a month, or
            the date does not exist.
        """
        if type(self.year) is not int:
            raise ValueError("year must be an integer.")
        if self.day is not None and self.month is None:
            raise ValueError("A day requires a month.")
        for value in (self.month, self.day):
            if value is not None and type(value) is not int:
                raise ValueError("Date components must be integers.")
        date(
            self.year,
            1 if self.month is None else self.month,
            1 if self.day is None else self.day,
        )


type ClaimValue = str | int | float | bool | PartialDate


@dataclass(frozen=True, slots=True)
class MetadataClaim:
    """
    Retain a typed source assertion, with optional language and source citation.

    Uncertain or non-calendar dates may remain raw text. No claim automatically
    becomes a canonical field, and confidence does not establish truth.

    Example:
        >>> MetadataClaim("title", "Pride and Prejudice", language="en").field
        'title'
    """

    field: str
    value: ClaimValue
    language: str | None = None
    confidence: float | None = None
    source_uri: str | None = None

    def __post_init__(self) -> None:
        """
        Validate the field token, the value's exact type and the optional fields.

        Text must not contain NUL, floats must be finite and confidence must lie
        from zero to one.

        Example:
            >>> MetadataClaim("pages", float("nan"))
            Traceback (most recent call last):
            ValueError: Claim numbers must be finite.


        :return: None.
        :raises ValueError: If a field is malformed.
        """
        token(self.field, "field")
        if type(self.value) not in (str, int, float, bool, PartialDate):
            raise ValueError("Unsupported claim value type.")
        if isinstance(self.value, str) and "\x00" in self.value:
            raise ValueError("Claim text must not contain NUL.")
        if isinstance(self.value, float) and not math.isfinite(self.value):
            raise ValueError("Claim numbers must be finite.")
        if self.confidence is not None and (
            type(self.confidence) not in (int, float) or not 0 <= self.confidence <= 1
        ):
            raise ValueError("confidence must be between zero and one.")
        for name in ("language", "source_uri"):
            value = getattr(self, name)
            if value is not None:
                text(value, name)


@dataclass(frozen=True, slots=True)
class RecordRelation:
    """
    Describe a source relation, such as publication contains title, without merging entities.

    Example:
        >>> relation = RecordRelation("edition_of", ProviderRecordRef("openlibrary", "work", "OL45883W"))
        >>> relation.target.kind
        'work'
    """

    predicate: str
    target: ProviderRecordRef

    def __post_init__(self) -> None:
        """
        Validate the predicate as a token and the target as a record reference.

        Example:
            >>> RecordRelation("edition_of", "OL45883W")
            Traceback (most recent call last):
            ValueError: target must be a ProviderRecordRef.


        :return: None.
        :raises ValueError: If a field is malformed.
        """
        token(self.predicate, "predicate")
        if not has_type(self.target, ProviderRecordRef):
            raise ValueError("target must be a ProviderRecordRef.")


@dataclass(frozen=True, slots=True)
class SourceRecord:
    """
    Describe one retrievable source entity and its source-owned revision.

    Every returned reference must be accepted by get_record. A revision is an
    assertion from the source, not a local optimistic-lock or verification token.

    Example:
        >>> record = SourceRecord(
        ...     ProviderRecordRef("openlibrary", "work", "OL45883W"),
        ...     claims=[MetadataClaim("title", "Pride and Prejudice")],
        ... )
        >>> type(record.claims)
        <class 'tuple'>
    """

    ref: ProviderRecordRef
    claims: tuple[MetadataClaim, ...] = ()
    identifiers: tuple[ExternalIdentifier, ...] = ()
    relations: tuple[RecordRelation, ...] = ()
    revision: str | None = None
    source_uri: str | None = None

    def __post_init__(self) -> None:
        """
        Validate the reference and element types, and freeze the sequences as tuples.

        Example:
            >>> SourceRecord(ProviderRecordRef("openlibrary", "work", "OL1W"), claims=["title"])
            Traceback (most recent call last):
            ValueError: Invalid claims element.


        :return: None.
        :raises ValueError: If the reference or an element is malformed.
        """
        if not has_type(self.ref, ProviderRecordRef):
            raise ValueError("ref must be a ProviderRecordRef.")
        for name, cls in (
            ("claims", MetadataClaim),
            ("identifiers", ExternalIdentifier),
            ("relations", RecordRelation),
        ):
            values = tuple(getattr(self, name))
            if any(not has_type(value, cls) for value in values):
                raise ValueError(f"Invalid {name} element.")
            object.__setattr__(self, name, values)
        for name in ("revision", "source_uri"):
            value = getattr(self, name)
            if value is not None:
                text(value, name)


@dataclass(frozen=True, slots=True)
class ExternalDigest:
    """
    Preserve the encoding and spelling of an unverified source digest.

    Example:
        >>> ExternalDigest("md5", "9E107D9D372BB6826BD81D3542A419D6").value
        '9E107D9D372BB6826BD81D3542A419D6'
    """

    algorithm: str
    value: str
    encoding: Literal["hex", "base64", "opaque"] = "hex"

    def __post_init__(self) -> None:
        """
        Validate the algorithm token, the value text and the encoding name.

        Example:
            >>> ExternalDigest("sha256", "abc", encoding="base32")
            Traceback (most recent call last):
            ValueError: Unknown digest encoding.


        :return: None.
        :raises ValueError: If a field is malformed.
        """
        token(self.algorithm, "algorithm")
        text(self.value, "value")
        if self.encoding not in ("hex", "base64", "opaque"):
            raise ValueError("Unknown digest encoding.")


@dataclass(frozen=True, slots=True)
class ExternalLocation:
    """
    Advertise an opaque source location; it is neither a credential nor an open stream.

    Example:
        >>> ExternalLocation("https", "https://example.org/book.epub").scheme
        'https'
    """

    scheme: str
    locator: str

    def __post_init__(self) -> None:
        """
        Validate the scheme as a token and the locator as text.

        Example:
            >>> ExternalLocation("HTTPS", "https://example.org/book.epub")
            Traceback (most recent call last):
            ValueError: scheme must be a lowercase vocabulary token.


        :return: None.
        :raises ValueError: If a field is malformed.
        """
        token(self.scheme, "scheme")
        text(self.locator, "locator")


@dataclass(frozen=True, slots=True)
class ExternalAssetDescriptor:
    """
    Advertise a possible asset; missing size, digests and locations are legitimate.

    Example:
        >>> descriptor = ExternalAssetDescriptor(
        ...     ProviderAssetRef("gutenberg", "1342/epub"),
        ...     ProviderRecordRef("gutenberg", "ebook", "1342"),
        ...     media_type="application/epub+zip",
        ... )
        >>> descriptor.size_bytes is None
        True
    """

    ref: ProviderAssetRef
    record_ref: ProviderRecordRef
    size_bytes: int | None = None
    digests: tuple[ExternalDigest, ...] = ()
    locations: tuple[ExternalLocation, ...] = ()
    suggested_filename: str | None = None
    media_type: str | None = None
    roles: tuple[str, ...] = ()
    revision: str | None = None

    def __post_init__(self) -> None:
        """
        Validate references, roles, size and element types, and freeze sequences as tuples.

        The asset and its record must belong to the same provider; roles are unique
        tokens; size is a nonnegative int when given.

        Example:
            >>> ExternalAssetDescriptor(
            ...     ProviderAssetRef("gutenberg", "1342/epub"),
            ...     ProviderRecordRef("opds", "entry", "1342"),
            ... )
            Traceback (most recent call last):
            ValueError: Asset and record must belong to the same provider.


        :return: None.
        :raises ValueError: If a field is malformed.
        """
        if not has_type(self.ref, ProviderAssetRef) or not has_type(
            self.record_ref, ProviderRecordRef
        ):
            raise ValueError("Assets require typed asset and record references.")
        roles = tuple(self.roles)
        for role in roles:
            token(role, "asset role")
        if len(set(roles)) != len(roles):
            raise ValueError("Asset roles must be unique.")
        object.__setattr__(self, "roles", roles)
        if self.revision is not None:
            text(self.revision, "asset revision")
        if self.ref.provider_id != self.record_ref.provider_id:
            raise ValueError("Asset and record must belong to the same provider.")
        if self.size_bytes is not None and (
            type(self.size_bytes) is not int or self.size_bytes < 0
        ):
            raise ValueError("size_bytes must be a nonnegative integer or None.")
        for name, cls in (("digests", ExternalDigest), ("locations", ExternalLocation)):
            values = tuple(getattr(self, name))
            if any(not has_type(value, cls) for value in values):
                raise ValueError(f"Invalid {name} element.")
            object.__setattr__(self, name, values)
        for name in ("suggested_filename", "media_type"):
            value = getattr(self, name)
            if value is not None:
                text(value, name)


@dataclass(frozen=True, slots=True)
class ProviderCursor:
    """
    Bind an opaque continuation to an instance, snapshot, operation and request scope.

    Adapters must check all bindings before using token. Tokens are not authority
    and must not embed credentials. Changing page size is permitted.

    Example:
        >>> cursor = ProviderCursor("opds", None, "search", "scope-hash", "page-2")
        >>> cursor.operation
        'search'
    """

    provider_id: str
    snapshot_id: str | None
    operation: Operation
    scope: str
    token: str

    def __post_init__(self) -> None:
        """
        Validate the bindings and token as text and the operation name.

        Example:
            >>> ProviderCursor("opds", None, "download", "scope-hash", "page-2")
            Traceback (most recent call last):
            ValueError: Unknown cursor operation.


        :return: None.
        :raises ValueError: If a field is malformed.
        """
        token(self.provider_id, "provider_id")
        if self.snapshot_id is not None:
            text(self.snapshot_id, "snapshot_id")
        text(self.scope, "scope")
        text(self.token, "token")
        if self.operation not in (
            "lookup",
            "search",
            "enumerate_records",
            "assets",
            "browse",
        ):
            raise ValueError("Unknown cursor operation.")


@dataclass(frozen=True, slots=True)
class ProviderPage[T: SourceRecord | ExternalAssetDescriptor]:
    """
    Return a bounded page with explicit completion semantics.

    complete: the request is exhausted in this snapshot. more: a bound cursor
    continues it. truncated: results are incomplete with no continuation. A page
    without a stable snapshot may continue a live service query; it does not
    promise a stable record set across requests.

    Example:
        >>> page = ProviderPage("openlibrary", (), "complete")
        >>> page.items, page.next_cursor
        ((), None)
    """

    provider_id: str
    items: tuple[T, ...]
    status: PageStatus
    snapshot_id: str | None = None
    next_cursor: ProviderCursor | None = None
    total_hint: int | None = None

    def __post_init__(self) -> None:
        """
        Enforce the page invariants and freeze the items as a tuple.

        Items are records or asset descriptors of this provider, unique and at
        most MAX_PAGE_SIZE. Only a ``more`` page carries a cursor, and that cursor
        needs items and the page's provider and snapshot. ``total_hint`` is at
        least the number of items.

        Example:
            >>> ProviderPage("openlibrary", (), "more")
            Traceback (most recent call last):
            ValueError: Only a continuing page must carry a cursor.


        :return: None.
        :raises ValueError: If an invariant does not hold.
        """
        token(self.provider_id, "provider_id")
        values = tuple(self.items)
        if len(values) > MAX_PAGE_SIZE or any(
            not has_type(value, (SourceRecord, ExternalAssetDescriptor))
            for value in values
        ):
            raise ValueError("Invalid page items or page exceeds size bound.")
        if any(value.ref.provider_id != self.provider_id for value in values):
            raise ValueError("Page items must belong to its provider.")
        if len({value.ref for value in values}) != len(values):
            raise ValueError("A page must not contain duplicate identities.")
        object.__setattr__(self, "items", values)
        if self.status not in ("complete", "more", "truncated"):
            raise ValueError("Unknown page status.")
        if self.snapshot_id is not None:
            text(self.snapshot_id, "snapshot_id")
        if (self.status == "more") != (self.next_cursor is not None):
            raise ValueError("Only a continuing page must carry a cursor.")
        if self.next_cursor is not None and (
            not values
            or self.next_cursor.provider_id != self.provider_id
            or self.next_cursor.snapshot_id != self.snapshot_id
        ):
            raise ValueError(
                "Continuation needs progress and the same provider/snapshot."
            )
        if self.total_hint is not None and (
            type(self.total_hint) is not int or self.total_hint < len(values)
        ):
            raise ValueError(
                "total_hint must be an integer at least as large as the page."
            )

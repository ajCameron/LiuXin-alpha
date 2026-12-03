"""
Lossless JSON projections for source-owned indexes, not canonical catalogues.

Records and asset descriptors are stored as JSON without their provider ID, and
bound to the configured instance that reads them back.

Example:
    >>> from LiuXin_alpha.providers.api import ProviderRecordRef, SourceRecord
    >>> record = SourceRecord(ProviderRecordRef("old-name", "book", "1"))
    >>> read_record(record_data(record), "new-name").ref.provider_id
    'new-name'
"""

from dataclasses import asdict
from typing import Any, cast

from LiuXin_alpha.providers.api import (
    ExternalAssetDescriptor,
    ExternalDigest,
    ExternalIdentifier,
    ExternalLocation,
    MetadataClaim,
    PartialDate,
    ProviderAssetRef,
    ProviderRecordRef,
    RecordRelation,
    SourceRecord,
)


def record_data(record: SourceRecord) -> dict[str, Any]:
    """
    Project a record, preserving partial-date precision with an explicit tag.

    A PartialDate claim value becomes ``{"partial_date": {...}}``, so read_record
    can tell it from text.

    Example:
        >>> from LiuXin_alpha.providers.api import MetadataClaim, PartialDate, ProviderRecordRef
        >>> record = SourceRecord(ProviderRecordRef("x", "book", "1"), claims=[MetadataClaim("published", PartialDate(1813))])
        >>> record_data(record)["claims"][0]["value"]
        {'partial_date': {'year': 1813, 'month': None, 'day': None}}


    :param record: Record to project.
    :return: A JSON-serializable dict of the record.
    """
    result = asdict(record)
    for claim, data in zip(record.claims, result["claims"], strict=True):
        if isinstance(claim.value, PartialDate):
            data["value"] = {"partial_date": asdict(claim.value)}
    return result


def read_record(data: dict[str, Any], provider_id: str) -> SourceRecord:
    """
    Bind an indexed record to the configured instance reading the snapshot.

    The stored provider IDs are ignored; every reference, including relation
    targets, takes ``provider_id``.

    Example:
        >>> record = read_record(stored, "local-books")  # doctest: +SKIP


    :param data: Dict produced by record_data.
    :param provider_id: Configured ID of the instance reading the index.
    :return: The record, validated.
    :raises KeyError: If a required key is missing.
    :raises ValueError: If a value fails the record contract.
    """

    def ref(value: dict[str, Any]) -> ProviderRecordRef:
        """
        Rebuild a stored reference under the reading instance's provider ID.

        Example:
            >>> ref({"kind": "book", "external_id": "1"})  # doctest: +SKIP


        :param value: Stored reference with ``kind`` and ``external_id``.
        :return: The reference.
        """
        return ProviderRecordRef(provider_id, value["kind"], value["external_id"])

    claims: list[MetadataClaim] = []
    for item in data["claims"]:
        claim = dict(item)
        if isinstance(claim["value"], dict):
            claim["value"] = PartialDate(
                **cast(dict[str, Any], claim["value"]["partial_date"])
            )
        claims.append(MetadataClaim(**claim))
    return SourceRecord(
        ref(data["ref"]),
        tuple(claims),
        tuple(ExternalIdentifier(**item) for item in data["identifiers"]),
        tuple(
            RecordRelation(item["predicate"], ref(item["target"]))
            for item in data["relations"]
        ),
        data.get("revision"),
        data.get("source_uri"),
    )


def read_asset(data: dict[str, Any], provider_id: str) -> ExternalAssetDescriptor:
    """
    Restore a typed advertisement without interpreting its retrieval hints.

    Like read_record, it binds both references to ``provider_id``.

    Example:
        >>> descriptor = read_asset(stored, "local-books")  # doctest: +SKIP


    :param data: Dict of a stored ExternalAssetDescriptor (from ``asdict``).
    :param provider_id: Configured ID of the instance reading the index.
    :return: The descriptor, validated.
    :raises KeyError: If a required key is missing.
    :raises ValueError: If a value fails the descriptor contract.
    """
    values = dict(data)
    values["ref"] = ProviderAssetRef(provider_id, data["ref"]["external_id"])
    values["record_ref"] = ProviderRecordRef(
        provider_id, data["record_ref"]["kind"], data["record_ref"]["external_id"]
    )
    values["digests"] = tuple(ExternalDigest(**d) for d in data.get("digests", ()))
    values["locations"] = tuple(
        ExternalLocation(**d) for d in data.get("locations", ())
    )
    values["roles"] = tuple(data.get("roles", ()))
    return ExternalAssetDescriptor(**values)

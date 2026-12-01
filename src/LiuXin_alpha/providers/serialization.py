"""Lossless JSON projections for source-owned indexes, not canonical catalogues."""

from dataclasses import asdict
from typing import Any, cast

from .api import (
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
    """Project a record, preserving partial-date precision with an explicit tag."""
    result = asdict(record)
    for claim, data in zip(record.claims, result["claims"], strict=True):
        if isinstance(claim.value, PartialDate):
            data["value"] = {"partial_date": asdict(claim.value)}
    return result


def read_record(data: dict[str, Any], provider_id: str) -> SourceRecord:
    """Bind an indexed record to the configured instance reading the snapshot."""

    def ref(value: dict[str, Any]) -> ProviderRecordRef:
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
    """Restore a typed advertisement without interpreting its retrieval hints."""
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

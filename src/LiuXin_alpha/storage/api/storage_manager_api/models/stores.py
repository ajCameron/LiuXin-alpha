"""
Represent configured Store endpoints and bootstrap/reconciliation observations.

These passive values apply selected local validation and factory normalization.
They do not construct Stores, persist configuration, establish inventory truth,
or perform recovery; manager implementations own those operations.
"""

from __future__ import annotations

import dataclasses
import os as os
from collections.abc import Iterable as Iterable
from collections.abc import Mapping as Mapping
from enum import StrEnum
from pathlib import Path as Path
from typing import Self as Self
from typing import cast as cast
from urllib.parse import urlparse as urlparse
from uuid import UUID
from uuid import uuid4 as uuid4

from LiuXin_alpha_plugins.api.storage.configuration import (
    StoreBackingReference as StoreBackingReference,
)
from LiuXin_alpha_plugins.api.storage.configuration import (
    StoreConfiguration as StoreConfiguration,
)
from LiuXin_alpha_plugins.api.storage.configuration import (
    _endpoint_text as _endpoint_text,
)
from LiuXin_alpha_plugins.api.storage.configuration import (
    _filesystem_root_uri as _filesystem_root_uri,
)
from LiuXin_alpha_plugins.api.storage.configuration import (
    _option_pairs as _option_pairs,
)
from LiuXin_alpha_plugins.api.storage.identifiers import (
    BackupPolicyID as BackupPolicyID,
)
from LiuXin_alpha_plugins.api.storage.identifiers import (
    DigitalAssetID as DigitalAssetID,
)
from LiuXin_alpha_plugins.api.storage.identifiers import ReplicaID
from LiuXin_alpha_plugins.api.storage.identifiers import (
    ReplicationPolicyID as ReplicationPolicyID,
)
from LiuXin_alpha_plugins.api.storage.models import (
    EnumerationCompleteness,
    Location,
    StoreStatus,
    StoreUUID,
)
from LiuXin_alpha_plugins.api.storage.replica_mode import ReplicaMode as ReplicaMode


class TopologyRelation(StrEnum):
    """
    Classify equality of declared Store host or device identities.

    UNKNOWN represents missing topology evidence and must not be interpreted as physical separation.
    Values describe configuration comparisons rather than a hardware probe.

    Example:
        >>> TopologyRelation.SAME.value
        'same'
    """

    SAME = "same"
    DIFFERENT = "different"
    UNKNOWN = "unknown"












@dataclasses.dataclass(slots=True, frozen=True)
class StorageBootstrapIssue:
    """
    Retain attribution and an explanation for a skipped or failed configuration load.

    The record performs no validation and can describe a skipped offline Store as well as a failed
    construction.

    Example:
        >>> issue = StorageBootstrapIssue(
        ...     store_ref=UUID(int=1), store_name="archive", reason="offline",
        ... )
        >>> issue.reason
        'offline'


    :ivar store_ref: Optional configured Store UUID supplied by the producer.
    :ivar store_name: Optional display name supplied by the producer.
    :ivar reason: Producer explanation, retained without nonempty/type checks.
    """

    store_ref: StoreUUID | None
    store_name: str | None
    reason: str


@dataclasses.dataclass(slots=True, frozen=True)
class StorageBootstrapReport:
    """
    Summarize attempted Store-registry reconstruction using supplied counters and issues. Counter
    checks reject negativity and handled totals above discovered; they do not require every
    configuration to be handled or each issue to match a counter. ok describes only the absence of
    counted failures and completion of enumeration.

    Example:
        >>> report = StorageBootstrapReport(
        ...     discovered_configurations=2, loaded_stores=2,
        ... )
        >>> report.ok
        True


    :ivar discovered_configurations: Number of configurations discovered by the producer.
    :ivar loaded_stores: Number counted as loaded; this does not independently establish availability.
    :ivar skipped_configurations: Number intentionally skipped, including existing or offline cases.
    :ivar failed_configurations: Number counted as failed by the producer.
    :ivar issues: Ordered explanations retained without count or type validation.
    :ivar completed: False when bootstrap failed before reliable counts were available.
    """

    discovered_configurations: int = 0
    loaded_stores: int = 0
    skipped_configurations: int = 0
    failed_configurations: int = 0
    issues: tuple[StorageBootstrapIssue, ...] = ()
    completed: bool = True

    def __post_init__(self) -> None:
        """
        Reject negative counters and a loaded-plus-skipped-plus-failed sum exceeding discovered.
        Integer/finiteness checks, exact total equality, and issue-count consistency are not
        enforced.

        Example:
            >>> StorageBootstrapReport(discovered_configurations=-1)
            Traceback (most recent call last):
            ...
            ValueError: bootstrap counts must not be negative.


        :return: None after count comparisons pass; inconsistent counts raise ValueError.
        """

        counts = (
            self.discovered_configurations,
            self.loaded_stores,
            self.skipped_configurations,
            self.failed_configurations,
        )
        if any(count < 0 for count in counts):
            raise ValueError("bootstrap counts must not be negative.")
        handled = (
            self.loaded_stores
            + self.skipped_configurations
            + self.failed_configurations
        )
        if handled > self.discovered_configurations:
            raise ValueError(
                "handled Store configurations exceed those discovered."
            )

    @property
    def ok(self) -> bool:
        """
        Require completed enumeration and no counted failures. Skips, unhandled
        discovered configurations and populated issues alone do not make this false.

        Example:
            >>> StorageBootstrapReport(discovered_configurations=2, skipped_configurations=1).ok
            True


        :return: True when enumeration completed and no failures were counted.
        """

        return self.completed and self.failed_configurations == 0


@dataclasses.dataclass(slots=True, frozen=True)
class StoreStatusObservation:
    """
    Pair a configured Store identity with a supplied dynamic status value. The wrapper preserves
    attribution during enumeration; it validates the UUID but neither probes a Store nor
    validates/copies the status object.

    Example:
        >>> observation = StoreStatusObservation(
        ...     UUID(int=1), StoreStatus(available=True, writable=False),
        ... )
        >>> observation.store_ref
        UUID('00000000-0000-0000-0000-000000000001')


    :ivar store_ref: Configured Store UUID identifying the observation.
    :ivar status: Supplied StoreStatus, retained by reference without validation.
    """

    store_ref: StoreUUID
    status: StoreStatus

    def __post_init__(self) -> None:
        """
        Require store_ref to be a UUID instance without checking status shape or current Store
        registration.

        Example:
            >>> StoreStatusObservation(
            ...     "archive", StoreStatus(available=True, writable=False),
            ... )
            Traceback (most recent call last):
            ...
            TypeError: store_ref must be a UUID.


        :return: None for a UUID reference; other reference types raise TypeError.
        """

        if not isinstance(self.store_ref, UUID):  # pyright: ignore[reportUnnecessaryIsInstance]
            raise TypeError("store_ref must be a UUID.")


@dataclasses.dataclass(slots=True, frozen=True)
class StoreReconciliationPlan:
    """
    Retain a comparison of Replica claims and observed Store inventory for later application.
    UUID/count checks do not establish snapshot freshness, ownership of every member, complete
    verification, or consistency among classification lists. The applying manager owns revision
    checks and mutations.

    Example:
        >>> plan = StoreReconciliationPlan(
        ...     UUID(int=2), UUID(int=1), True,
        ...     EnumerationCompleteness.COMPLETE,
        ... )
        >>> plan.conclusive
        True


    :ivar plan_id: UUID identifying this plan value.
    :ivar store_ref: UUID of the configured Store being compared.
    :ivar verify_digests: Producer flag describing requested digest comparison, not proof it occurred.
    :ivar enumeration: Enumeration claim retained without enum coercion.
    :ivar expected_replicas: Declared count of expected catalogue Replicas.
    :ivar observed_locations: Declared count of observed Store addresses.
    :ivar matched_replicas: Declared matched count, bounded by both totals.
    :ivar missing_replica_ids: Replica identities classified missing by the producer.
    :ivar unexpected_locations: Observed addresses without expected claims.
    :ivar corrupt_replica_ids: Replica identities classified corrupt.
    :ivar unavailable_replica_ids: Replica identities whose state could not be conclusively checked.
    :ivar repository_revision: Optional opaque revision used by the applying implementation.
    :ivar warnings: Producer warning strings, retained without validation.
    :ivar errors: Producer errors that make conclusive false.
    """

    plan_id: UUID
    store_ref: StoreUUID
    verify_digests: bool
    enumeration: EnumerationCompleteness
    expected_replicas: int = 0
    observed_locations: int = 0
    matched_replicas: int = 0
    missing_replica_ids: tuple[ReplicaID, ...] = ()
    unexpected_locations: tuple[Location, ...] = ()
    corrupt_replica_ids: tuple[ReplicaID, ...] = ()
    unavailable_replica_ids: tuple[ReplicaID, ...] = ()
    repository_revision: str | None = None
    warnings: tuple[str, ...] = ()
    errors: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        """
        Require UUID plan/Store identities, nonnegative counts, and matched count no greater than
        either total. Counts are compared without integer/finiteness validation; enum values, lists,
        revisions, and their mutual consistency are not checked.

        Example:
            >>> StoreReconciliationPlan(
            ...     UUID(int=2), UUID(int=1), False,
            ...     EnumerationCompleteness.COMPLETE,
            ...     expected_replicas=1, matched_replicas=2,
            ... )
            Traceback (most recent call last):
            ...
            ValueError: matched_replicas exceeds a reconciliation total.


        :return: None after the identity/count checks; invalid identities raise TypeError and rejected counts raise ValueError.
        """

        if not isinstance(self.plan_id, UUID):  # pyright: ignore[reportUnnecessaryIsInstance]
            raise TypeError("plan_id must be a UUID.")
        if not isinstance(self.store_ref, UUID):  # pyright: ignore[reportUnnecessaryIsInstance]
            raise TypeError("store_ref must be a UUID.")
        counts = (
            self.expected_replicas,
            self.observed_locations,
            self.matched_replicas,
        )
        if any(count < 0 for count in counts):
            raise ValueError("reconciliation counts must not be negative.")
        if self.matched_replicas > min(
            self.expected_replicas,
            self.observed_locations,
        ):
            raise ValueError(
                "matched_replicas exceeds a reconciliation total."
            )

    @property
    def conclusive(self) -> bool:
        """
        Require identity with the COMPLETE enumeration enum plus no unavailable Replica IDs and no
        errors. Missing/corrupt/unexpected evidence, warnings, and verify_digests do not affect this
        predicate.

        Example:
            >>> plan.conclusive  # doctest: +SKIP
            True


        :return: True only for the stated completeness and error conditions.
        """

        return (
            self.enumeration is EnumerationCompleteness.COMPLETE
            and not self.unavailable_replica_ids
            and not self.errors
        )


@dataclasses.dataclass(slots=True, frozen=True)
class StoreReconciliationReport:
    """
    Retain a preview or application result together with its original plan. Construction only
    forbids claimed updated IDs when applied is false. It does not independently verify mutations,
    plan freshness, or attribution; clean can be true for a preview.

    Example:
        >>> report = StoreReconciliationReport(
        ...     plan=StoreReconciliationPlan(
        ...         UUID(int=2), UUID(int=1), True,
        ...         EnumerationCompleteness.COMPLETE,
        ...         expected_replicas=2, observed_locations=2,
        ...         matched_replicas=2,
        ...     ),
        ...     applied=False,
        ... )
        >>> report.clean
        True


    :ivar plan: Original comparison plan retained by reference.
    :ivar applied: Producer flag indicating whether application was performed.
    :ivar updated_replica_ids: Identities reported updated; must be empty for a false applied flag.
    :ivar warnings: Additional producer warnings, not considered by clean.
    :ivar errors: Additional errors that make clean false.
    """

    plan: StoreReconciliationPlan
    applied: bool
    updated_replica_ids: tuple[ReplicaID, ...] = ()
    warnings: tuple[str, ...] = ()
    errors: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        """
        Reject nonempty updated_replica_ids when applied is false. Other result types,
        relationships, and claims are retained without validation.

        Example:
            >>> StoreReconciliationReport(
            ...     plan, applied=False,
            ...     updated_replica_ids=(ReplicaID(1),),
            ... )  # doctest: +SKIP


        :return: None when the preview/update rule holds; conflicting claims raise ValueError.
        """

        if not self.applied and self.updated_replica_ids:
            raise ValueError(
                "an unapplied reconciliation cannot update Replicas."
            )

    @property
    def clean(self) -> bool:
        """
        Require a conclusive plan with no missing, unexpected, or corrupt classifications and no
        report errors. applied, updated IDs, and plan/report warnings do not affect this result.

        Example:
            >>> report.clean  # doctest: +SKIP
            True


        :return: True when the compared evidence meets the stated cleanliness conditions, including for a preview.
        """

        return self.plan.conclusive and not (
            self.plan.missing_replica_ids
            or self.plan.unexpected_locations
            or self.plan.corrupt_replica_ids
            or self.errors
        )


__all__ = [
    "StoreReconciliationPlan", "StoreReconciliationReport",
    "StorageBootstrapIssue", "StorageBootstrapReport",
    "StoreConfiguration", "StoreStatusObservation", "TopologyRelation",
]

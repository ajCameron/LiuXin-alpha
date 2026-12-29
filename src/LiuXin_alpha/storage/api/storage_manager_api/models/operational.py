"""
Carry attributable storage conditions and suggested recovery operations.

Validation is local to text and timestamp requirements. Health predicates inspect
reported issues rather than probing Stores or performing recovery.
"""

from __future__ import annotations

import dataclasses
from collections import Counter
from collections.abc import Mapping
from datetime import datetime
from enum import StrEnum
from typing import cast
from uuid import UUID

from LiuXin_alpha_plugins.api.storage.models import StoreUUID
from LiuXin_alpha_plugins.api.storage.identifiers import DigitalAssetID, ReplicaID
from LiuXin_alpha.storage.api.storage_manager_api.models.stores import (
    StoreStatusObservation,
)


class StorageOperationalSeverity(StrEnum):
    """
    Classify an operator-visible condition as information, warning, or error.

    The enum does not itself schedule recovery or determine whether a particular Store can be read.

    Example:
        >>> StorageOperationalSeverity.ERROR.value
        'error'
    """

    INFO = "info"
    WARNING = "warning"
    ERROR = "error"


class StorageOperationalRecoverability(StrEnum):
    """Classify whether and how an observed issue can be recovered.

    Severity describes impact; this value independently distinguishes conditions whose recovery is
    unknown, expected automatically, safe to retry explicitly, requires operator intervention, or
    is terminal under the available evidence.

    Example:
        >>> StorageOperationalRecoverability.RETRYABLE.value
        'retryable'
    """

    UNKNOWN = "unknown"
    AUTOMATIC = "automatic"
    RETRYABLE = "retryable"
    MANUAL = "manual"
    TERMINAL = "terminal"


@dataclasses.dataclass(slots=True, frozen=True)
class StorageOperationalIssue:
    """
    Retain an attributable condition with a severity and explanation. Construction rejects blank
    code/message text but preserves their spelling. Severity and recoverability are normalized to
    their enums; attribution fields receive local identity validation.

    Example:
        >>> StorageOperationalIssue(
        ...     "store_unavailable",
        ...     StorageOperationalSeverity.ERROR,
        ...     "archive is offline",
        ... ).code
        'store_unavailable'


    :ivar code: Nonblank machine-readable condition name, retained without stripping.
    :ivar severity: Producer severity value, expected to be StorageOperationalSeverity.
    :ivar message: Nonblank operator explanation, retained without stripping.
    :ivar operation_id: Optional ingest operation UUID supplied for attribution.
    :ivar digital_asset_id: Optional affected Asset identity.
    :ivar replica_id: Optional affected Replica identity.
    :ivar store_ref: Optional affected configured Store UUID.
    :ivar recoverability: Recovery classification independent of issue severity.
    """

    code: str
    severity: StorageOperationalSeverity
    message: str
    operation_id: UUID | None = None
    digital_asset_id: DigitalAssetID | None = None
    replica_id: ReplicaID | None = None
    store_ref: StoreUUID | None = None
    recoverability: StorageOperationalRecoverability = (
        StorageOperationalRecoverability.UNKNOWN
    )

    def __post_init__(self) -> None:
        """
        Reject nonstring/blank code or message values, normalize the two enums, and validate
        optional UUID/positive-integer attribution. Original text spelling remains unchanged.

        Example:
            >>> StorageOperationalIssue("", StorageOperationalSeverity.ERROR, "bad")
            Traceback (most recent call last):
            ...
            ValueError: operational issue code must not be empty.


        :return: None for nonblank code/message; blank values raise ValueError.
        """

        if not isinstance(self.code, str):
            raise TypeError("operational issue code must be a string.")
        if not self.code.strip():
            raise ValueError("operational issue code must not be empty.")
        if not isinstance(self.message, str):
            raise TypeError("operational issue message must be a string.")
        if not self.message.strip():
            raise ValueError("operational issue message must not be empty.")
        object.__setattr__(
            self,
            "severity",
            StorageOperationalSeverity(self.severity),
        )
        object.__setattr__(
            self,
            "recoverability",
            StorageOperationalRecoverability(self.recoverability),
        )
        if self.operation_id is not None and not isinstance(self.operation_id, UUID):
            raise TypeError("operation_id must be a UUID or None.")
        if self.store_ref is not None and not isinstance(self.store_ref, UUID):
            raise TypeError("store_ref must be a UUID or None.")
        for field_name, identifier in (
            ("digital_asset_id", self.digital_asset_id),
            ("replica_id", self.replica_id),
        ):
            if identifier is not None and (
                isinstance(cast(object, identifier), bool)
                or not isinstance(identifier, int)
            ):
                raise TypeError(f"{field_name} must be an integer or None.")
            if identifier is not None and identifier <= 0:
                raise ValueError(f"{field_name} must be positive when supplied.")

    @property
    def can_recover(self) -> bool | None:
        """Return false for terminal issues, true for known routes, and None when unknown.

        :return: Tri-state recovery conclusion derived from the reported classification.
        """
        if self.recoverability is StorageOperationalRecoverability.UNKNOWN:
            return None
        return self.recoverability is not StorageOperationalRecoverability.TERMINAL


@dataclasses.dataclass(slots=True, frozen=True)
class StorageRecoveryAction:
    """
    Suggest a public operation with a rationale and optional attribution. The value performs no
    recovery, validates no operation registry, and does not guarantee that its suggested action is
    currently possible.

    Example:
        >>> StorageRecoveryAction("verify_replica", "integrity is unknown").action
        'verify_replica'


    :ivar action: Nonblank suggested operation name retained without stripping.
    :ivar reason: Nonblank explanation for the suggestion.
    :ivar operation_id: Optional ingest operation UUID supplied for attribution.
    :ivar digital_asset_id: Optional affected Asset identity.
    :ivar replica_id: Optional affected Replica identity.
    :ivar store_ref: Optional affected configured Store UUID.
    """

    action: str
    reason: str
    operation_id: UUID | None = None
    digital_asset_id: DigitalAssetID | None = None
    replica_id: ReplicaID | None = None
    store_ref: StoreUUID | None = None

    def __post_init__(self) -> None:
        """
        Reject blank action/reason text without normalizing it or validating attributed identities.
        Values are expected to support strip.

        Example:
            >>> StorageRecoveryAction("", "missing action")
            Traceback (most recent call last):
            ...
            ValueError: recovery action must not be empty.


        :return: None for nonblank action/reason; blank values raise ValueError.
        """

        if not self.action.strip():
            raise ValueError("recovery action must not be empty.")
        if not self.reason.strip():
            raise ValueError("recovery action reason must not be empty.")


@dataclasses.dataclass(slots=True, frozen=True)
class StorageIssueCount:
    """
    Count the issues of one kind, whether or not each of them is listed.

    Example:
        >>> StorageIssueCount(
        ...     "backup_policy_violation", StorageOperationalSeverity.WARNING, 16100
        ... ).count
        16100


    :ivar code: The issues' code.
    :ivar severity: Their severity.
    :ivar count: How many there are.
    :ivar store_ref: The Store they all concern, or None if they name no Store.
    """

    code: str
    severity: StorageOperationalSeverity
    count: int
    store_ref: StoreUUID | None = None


@dataclasses.dataclass(slots=True, frozen=True)
class StorageActionCount:
    """
    Count the suggested recovery actions of one name, whether or not each is listed.

    Example:
        >>> StorageActionCount("plan_backup", 16100).count
        16100


    :ivar action: The actions' name.
    :ivar count: How many there are.
    """

    action: str
    count: int


@dataclasses.dataclass(slots=True, frozen=True)
class StoreUsage:
    """
    Add up what the catalogue says one Store holds, leaving out deleted Replicas.

    Example:
        >>> StoreUsage(UUID(int=1), digital_assets=1, replicas=2, replica_bytes=14).replicas
        2


    :ivar store_ref: The Store, which may no longer be configured.
    :ivar digital_assets: Different Assets with a Replica there.
    :ivar replicas: Replicas there.
    :ivar logical_bytes: Size of those Assets, each counted once.
    :ivar replica_bytes: Size of those Replicas, by their Assets' recorded sizes.
    :ivar unaccounted_replicas: Replicas whose Asset has no recorded size.
    :ivar replica_states: Replicas in each state.
    :ivar replica_modes: Replicas in each mode.
    """

    store_ref: StoreUUID
    digital_assets: int = 0
    replicas: int = 0
    logical_bytes: int = 0
    replica_bytes: int = 0
    unaccounted_replicas: int = 0
    replica_states: Mapping[str, int] = dataclasses.field(default_factory=dict)
    replica_modes: Mapping[str, int] = dataclasses.field(default_factory=dict)


@dataclasses.dataclass(slots=True, frozen=True)
class StorageUsage:
    """
    Add up every Asset in the catalogue, and what each Store holds.

    Example:
        >>> StorageUsage().digital_assets
        0


    :ivar digital_assets: Assets, with or without a Replica.
    :ivar logical_bytes: Their size, each counted once.
    :ivar stores: What each Store with a Replica holds.
    """

    digital_assets: int = 0
    logical_bytes: int = 0
    stores: tuple[StoreUsage, ...] = ()


@dataclasses.dataclass(slots=True, frozen=True)
class StorageOperationalStatus:
    """
    Retain a timestamp, Store observations, issues, and suggested recovery actions.

    A library can have a problem with every file it holds, so a manager lists only the first of
    each kind. ``issue_counts`` and ``action_counts`` count all of them, and ``healthy`` goes by
    the counts. Left out, they are counted from the lists.

    The timestamp must be aware; supplied collections are not copied, coerced, or cross-validated.
    ``healthy`` derives only from the counted severities and does not independently inspect Store status
    or execute suggested actions. Managers retain bounded history separately so an immutable status
    snapshot does not recursively contain earlier snapshots.

    Example:
        >>> from datetime import UTC, datetime
        >>> StorageOperationalStatus(datetime.now(UTC)).healthy
        True


    :ivar checked_at: Timezone-aware producer observation time, retained in its original zone.
    :ivar store_statuses: Attributable Store observations retained as supplied.
    :ivar issues: Ordered condition records used by healthy and issues_for.
    :ivar recovery_actions: Suggested operations, without automatic execution or deduplication here.
    :ivar issue_counts: How many issues there are of each code, severity and Store.
    :ivar action_counts: How many suggestions there are of each name.
    :ivar usage: What the catalogue holds, or None if it was not added up.
    """

    checked_at: datetime
    store_statuses: tuple[StoreStatusObservation, ...] = ()
    issues: tuple[StorageOperationalIssue, ...] = ()
    recovery_actions: tuple[StorageRecoveryAction, ...] = ()
    issue_counts: tuple[StorageIssueCount, ...] = ()
    action_counts: tuple[StorageActionCount, ...] = ()
    usage: StorageUsage | None = None

    def __post_init__(self) -> None:
        """
        Require timestamp timezone information and a non-None UTC offset, and count the listed
        issues and actions if no counts were given. No datetime isinstance check or UTC
        conversion occurs, and collection contents remain unchecked.

        Example:
            >>> from datetime import datetime
            >>> StorageOperationalStatus(datetime.now())
            Traceback (most recent call last):
            ...
            ValueError: checked_at must be timezone-aware.


        :return: None for an aware timestamp; missing timezone/offset raises ValueError and attribute errors can propagate.
        """

        if self.checked_at.tzinfo is None or self.checked_at.utcoffset() is None:
            raise ValueError("checked_at must be timezone-aware.")
        if not self.issue_counts:
            issues = Counter(
                (issue.code, issue.severity, issue.store_ref) for issue in self.issues
            )
            object.__setattr__(
                self,
                "issue_counts",
                tuple(
                    StorageIssueCount(code, severity, count, store_ref)
                    for (code, severity, store_ref), count in issues.items()
                ),
            )
        if not self.action_counts:
            actions = Counter(action.action for action in self.recovery_actions)
            object.__setattr__(
                self,
                "action_counts",
                tuple(StorageActionCount(*counted) for counted in actions.items()),
            )

    @property
    def healthy(self) -> bool:
        """
        Return false when any counted severity compares equal to WARNING or ERROR. Store availability,
        suggested actions, and issue codes are ignored. Severity is not coerced here; string values
        equal to the StrEnum members also match.

        Example:
            >>> from datetime import UTC, datetime
            >>> StorageOperationalStatus(datetime.now(UTC)).healthy
            True


        :return: True when no counted issue has warning/error severity.
        """

        return not any(
            counted.severity
            in {
                StorageOperationalSeverity.WARNING,
                StorageOperationalSeverity.ERROR,
            }
            for counted in self.issue_counts
        )

    def issues_for(self, code: str) -> tuple[StorageOperationalIssue, ...]:
        """
        Collect all issues whose retained code exactly equals the query, preserving order and
        duplicate records. The query is not stripped or case-normalized.

        Example:
            >>> from datetime import UTC, datetime
            >>> status = StorageOperationalStatus(datetime.now(UTC))
            >>> status.issues_for("store_unavailable")
            ()


        :param code: Exact machine-readable code to compare against each issue.
        :return: New tuple of matching retained issue objects.
        """

        return tuple(issue for issue in self.issues if issue.code == code)


__all__ = [
    "StorageActionCount",
    "StorageIssueCount",
    "StorageOperationalIssue",
    "StorageOperationalRecoverability",
    "StorageOperationalSeverity",
    "StorageOperationalStatus",
    "StorageRecoveryAction",
    "StorageUsage",
    "StoreUsage",
]

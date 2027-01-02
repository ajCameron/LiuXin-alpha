"""
Aggregate manager observations into issues and suggested recovery actions.

The default recovery methods model a transient manager without a durable journal.
Application overrides own publication recovery and retry; inspection remains
separate from those actions.
"""

from __future__ import annotations

from collections import Counter
from collections.abc import Callable, Mapping
from datetime import UTC, datetime
from typing import TypedDict, override
from uuid import UUID

from LiuXin_alpha.storage.api import errors as storage_errors
from LiuXin_alpha.storage.api import storage_manager_api as manager_api
from LiuXin_alpha.storage.api import store_api
from LiuXin_alpha.storage.api.models import Location
from LiuXin_alpha.storage.operation_context import aside
from LiuXin_alpha.storage.storage_manager.file_tally import (
    FIRST_FILES,
    File,
    FileTally,
    PolicyReport,
    Situation,
    Standing,
    record_files,
    situation_of,
    tally_records,
)
from LiuXin_alpha.storage.storage_manager.mixins._state import _StorageManagerState

# Files which one page of problems looks through at most.
FILES_A_PAGE = 20_000
_SEVERITY = manager_api.StorageOperationalSeverity
_STATE = manager_api.ReplicaState
# Issue code, severity and suggested action for a Replica recorded in each of these states.
_REPLICA_FINDINGS = {
    _STATE.MISSING.value: (
        "replica_unavailable",
        _SEVERITY.ERROR,
        "replicate_digital_asset",
    ),
    _STATE.UNAVAILABLE.value: (
        "replica_unavailable",
        _SEVERITY.WARNING,
        "replicate_digital_asset",
    ),
    _STATE.CORRUPT.value: (
        "replica_corrupt",
        _SEVERITY.ERROR,
        "replicate_digital_asset",
    ),
    _STATE.DELETING.value: (
        "replica_deletion_pending",
        _SEVERITY.WARNING,
        "inspect_replica_deletion",
    ),
}


class _Attribution(TypedDict):
    """Name what a finding about one Replica concerns."""

    digital_asset_id: manager_api.DigitalAssetID
    replica_id: manager_api.ReplicaID
    store_ref: UUID


# Issue code, severity, suggested action if there is one, and the reason for either.
_Violation = tuple[str, manager_api.StorageOperationalSeverity, str | None, str]


def _file_finding(
    asset_id: int,
    code: str,
    severity: manager_api.StorageOperationalSeverity,
    action: str | None,
    reason: str,
) -> tuple[
    manager_api.StorageOperationalIssue, manager_api.StorageRecoveryAction | None
]:
    """Describe one file's problem with a policy, and what to do about it."""
    asset = manager_api.DigitalAssetID(asset_id)
    recoverability = manager_api.StorageOperationalRecoverability
    if action is None:
        message = f"Could not assess Digital Asset {asset_id}: {reason}"
        suggested = None
    else:
        message = f"Digital Asset {asset_id} does not meet its {code.removesuffix('_violation').replace('_', ' ')}."
        suggested = manager_api.StorageRecoveryAction(
            action, reason, digital_asset_id=asset
        )
    return (
        manager_api.StorageOperationalIssue(
            code,
            severity,
            message,
            digital_asset_id=asset,
            recoverability=recoverability.RETRYABLE
            if action is None
            else recoverability.MANUAL,
        ),
        suggested,
    )


def _replica_finding(
    replica: manager_api.ReplicaRecord,
) -> tuple[manager_api.StorageOperationalIssue, manager_api.StorageRecoveryAction]:
    """Describe one copy which is recorded as lost, damaged or being deleted."""
    code, severity, action = _REPLICA_FINDINGS[replica.state.value]
    attributed: _Attribution = {
        "digital_asset_id": replica.digital_asset_id,
        "replica_id": replica.replica_id,
        "store_ref": replica.location.store_ref,
    }
    if replica.state is _STATE.DELETING:
        message = (
            f"Replica {replica.replica_id} has deletion reservation {replica.revision};"
            " byte outcome may be unknown."
        )
        reason = (
            "Stop the original operation; inspect bytes and exact reservation revision"
            " before privileged metadata repair."
        )
    else:
        message = (
            f"Replica {replica.replica_id} for Digital Asset {replica.digital_asset_id}"
            f" is {replica.state.value}."
        )
        reason = "Create and verify another Replica from a healthy source."
    return (
        manager_api.StorageOperationalIssue(
            code,
            severity,
            message,
            recoverability=manager_api.StorageOperationalRecoverability.MANUAL,
            **attributed,
        ),
        manager_api.StorageRecoveryAction(action, reason, **attributed),
    )


def _shares_reads(store: store_api.StoreAPI) -> bool:
    """Trust only a Store's own claim that it can be read beside other work."""
    try:
        claim = store.capabilities.concurrency
        return bool(claim.thread_safe and claim.concurrent_reads)
    except Exception:
        return False


class _Findings:
    """
    Count every finding, and list the first of each kind.

    Example:
        >>> findings = _Findings()
        >>> findings.count("backup_policy_violation", _SEVERITY.WARNING, "plan_backup", 5)
        >>> status = findings.status((), None)
        >>> status.healthy, status.issue_counts[0].count, status.issues
        (False, 5, ())
    """

    def __init__(self) -> None:
        """
        Start with no findings.

        Example:
            >>> _Findings().status((), None).healthy
            True


        :return: None.
        """
        self._issues: list[manager_api.StorageOperationalIssue] = []
        self._actions: dict[manager_api.StorageRecoveryAction, None] = {}
        self._listed: Counter[str] = Counter()
        self._issue_counts: Counter[
            tuple[str, manager_api.StorageOperationalSeverity, UUID | None]
        ] = Counter()
        self._action_counts: Counter[str] = Counter()

    def count(
        self,
        code: str,
        severity: manager_api.StorageOperationalSeverity,
        action: str | None,
        number: int,
        store_ref: UUID | None = None,
    ) -> None:
        """
        Count some issues of one kind, and the action suggested for each.

        Example:
            >>> _Findings().count("replica_corrupt", _SEVERITY.ERROR, None, 1)


        :param code: Issue code.
        :param severity: The issues' severity.
        :param action: Name of the action suggested for each of them, if any.
        :param number: How many there are.
        :param store_ref: The Store they all concern, if they concern one.
        :return: None.
        """
        self._issue_counts[code, severity, store_ref] += number
        if action is not None:
            self._action_counts[action] += number

    def list_issue(self, issue: manager_api.StorageOperationalIssue) -> None:
        """
        List an issue which is counted elsewhere, unless enough of its kind are.

        Example:
            >>> findings.list_issue(issue)  # doctest: +SKIP


        :param issue: The issue.
        :return: None.
        """
        self._listed[issue.code] += 1
        if self._listed[issue.code] <= FIRST_FILES:
            self._issues.append(issue)

    def list_action(self, action: manager_api.StorageRecoveryAction) -> None:
        """
        List an action which is counted elsewhere, unless enough of its kind are.

        Example:
            >>> findings.list_action(action)  # doctest: +SKIP


        :param action: The suggested action.
        :return: None.
        """
        self._listed[action.action] += 1
        if self._listed[action.action] <= FIRST_FILES:
            self._actions[action] = None

    def issue(self, issue: manager_api.StorageOperationalIssue) -> None:
        """
        Count one issue, and list it if there is room.

        Example:
            >>> findings.issue(issue)  # doctest: +SKIP


        :param issue: The issue.
        :return: None.
        """
        self.count(issue.code, issue.severity, None, 1, issue.store_ref)
        self.list_issue(issue)

    def action(self, action: manager_api.StorageRecoveryAction) -> None:
        """
        Count one action and list it if there is room, unless it is listed already.

        Example:
            >>> findings.action(action)  # doctest: +SKIP


        :param action: The suggested action.
        :return: None.
        """
        if action not in self._actions:
            self._action_counts[action.action] += 1
            self.list_action(action)

    def status(
        self,
        store_statuses: tuple[manager_api.StoreStatusObservation, ...],
        usage: manager_api.StorageUsage | None,
    ) -> manager_api.StorageOperationalStatus:
        """
        Put the findings together, stamped with the time now.

        Example:
            >>> _Findings().status((), None).issues
            ()


        :param store_statuses: What was observed of each Store.
        :param usage: What the catalogue holds.
        :return: The status.
        """
        return manager_api.StorageOperationalStatus(
            checked_at=datetime.now(UTC),
            store_statuses=store_statuses,
            issues=tuple(self._issues),
            recovery_actions=tuple(self._actions),
            issue_counts=tuple(
                manager_api.StorageIssueCount(code, severity, number, store_ref)
                for (code, severity, store_ref), number in self._issue_counts.items()
            ),
            action_counts=tuple(
                manager_api.StorageActionCount(name, number)
                for name, number in self._action_counts.items()
            ),
            usage=usage,
        )


class StorageOperationalStatusMixin(_StorageManagerState):
    """
    Aggregate Store, journal, Replica, policy, and deferred-recovery findings from shared manager
    hooks. Inspection does not itself repair publications or replace Replica observations, though
    delegated Store/profile hooks may perform fresh reads. This base has no durable recovery: its
    recover method returns empty and retry raises; the application manager overrides those
    operations.

    Example:
        >>> status = manager.get_operational_status()  # doctest: +SKIP
    """

    @override
    def get_operational_status(
        self,
        *,
        refresh_stores: bool = False,
    ) -> manager_api.StorageOperationalStatus:
        """
        Materialize attributable Store status, then collect Store, ingest, Replica, and policy
        findings in that order and append deferred-recovery issues. Every finding is counted, and
        the first 100 of each code are listed. checked_at is UTC time sampled after collection.

        Files are judged by what the catalogue last recorded about them, and by whether their
        Stores answer now. Only 20 files spread over each Store are looked at, which finds an
        unmounted or emptied one. A single lost file in a larger Store may only show up once an
        audit has recorded that.

        Separate reads do not form one atomic snapshot. Helper/iteration errors propagate except
        where an individual helper explicitly translates them; this method applies no recovery or
        verification itself.

        Example:
            >>> status = manager.get_operational_status(refresh_stores=True)  # doctest: +SKIP


        :param refresh_stores: Flag forwarded to Store status enumeration.
        :return: New aggregate status with complete counts, and the first issues and actions of each kind.
        """

        count, finish = self.operational_status_steps(refresh_stores=refresh_stores)
        with aside():
            files = count()
        return finish(files)

    def operational_status_steps(
        self,
        *,
        refresh_stores: bool = False,
    ) -> tuple[
        Callable[[], FileTally],
        Callable[[FileTally], manager_api.StorageOperationalStatus],
    ]:
        """
        Observe the Stores now, and leave counting the files and judging them as two more steps.

        Counting takes seconds in a very large library. It uses only Stores which allow it beside
        others, and nothing else of the manager's, so a caller with other clients waiting can let
        them in meanwhile.

        Example:
            >>> count, finish = manager.operational_status_steps()  # doctest: +SKIP
            >>> status = finish(count())  # doctest: +SKIP


        :param refresh_stores: Flag forwarded to Store status enumeration.
        :return: The counting, and the step which turns its result into a status.
        """
        store_statuses = tuple(self.iter_store_statuses(refresh=refresh_stores))
        with self._lock:
            stores = {
                observation.store_ref: self._stores[observation.store_ref]
                for observation in store_statuses
                if observation.status.available
                and observation.store_ref in self._stores
            }

        def finish(files: FileTally) -> manager_api.StorageOperationalStatus:
            """Judge the counted files, and keep the status in the history."""
            for store_ref in stores.keys() - files.looks.keys():
                files.look_at(store_ref, stores[store_ref])
            findings = _Findings()
            for issues, actions in (
                self._store_operational_findings(store_statuses),
                self._ingest_operational_findings(),
            ):
                for issue in issues:
                    findings.issue(issue)
                for action in actions:
                    findings.action(action)
            self._look_operational_findings(files, findings)
            self._replica_operational_findings(files, findings)
            self._policy_operational_findings(files, store_statuses, findings)
            for issue in self._deferred_recovery_issues():
                findings.issue(issue)
            status = findings.status(store_statuses, files.usage())
            with self._lock:
                self._operational_status_history.append(status)
            return status

        shared = {
            store_ref: store
            for store_ref, store in stores.items()
            if _shares_reads(store)
        }
        count_files = self._file_counter()

        def count() -> FileTally:
            """Count the files, and look at a few in Stores which others may be using."""
            files = count_files()
            for store_ref, store in shared.items():
                files.look_at(store_ref, store)
            return files

        return count, finish

    def file_problems(
        self, *, after: int = 0, limit: int = FIRST_FILES, code: str | None = None
    ) -> tuple[tuple[manager_api.StorageOperationalIssue, ...], int | None]:
        """
        List files' problems a page at a time, by the rules of get_operational_status.

        A page looks through at most 20,000 files, so it can come back short, or empty, with more
        to follow. A file's problems are never split over two pages.

        Example:
            >>> issues, after = manager.file_problems(limit=100)  # doctest: +SKIP


        :param after: The last file already looked at, or 0 to start.
        :param limit: Problems after which to stop.
        :param code: The one kind of problem to list, or None for all.
        :return: The problems in file order, and what to pass as after next, or None at the end.
        """
        available = self._answering_stores()
        judged: dict[Situation, list[_Violation]] = {}
        problems: list[manager_api.StorageOperationalIssue] = []
        files = self._files_after(after, FILES_A_PAGE)
        for asset_id, size_bytes, replication, backup, copies in files:
            if len(problems) >= limit:
                return tuple(problems), after
            after = asset_id
            for replica_id, _store, _mode, state in copies:
                replica = (
                    self._replicas.get(manager_api.ReplicaID(replica_id))
                    if state in _REPLICA_FINDINGS
                    else None
                )
                if replica is not None and replica.state.value in _REPLICA_FINDINGS:
                    issue, _suggested = _replica_finding(replica)
                    if code in (None, issue.code):
                        problems.append(issue)
            situation = situation_of(size_bytes, replication, backup, copies)
            if situation is None or not situation.recorded:
                continue
            violations = judged.get(situation)
            if violations is None:
                violations = self._judge(situation, available)
                judged[situation] = violations
            problems.extend(
                _file_finding(asset_id, *violation)[0]
                for violation in violations
                if code in (None, violation[0])
            )
        return tuple(problems), after if len(files) == FILES_A_PAGE else None

    def _files_after(self, after: int, limit: int) -> list[File]:
        """
        Give the next files, in ID order. A manager with a catalogue reads them there.

        Example:
            >>> manager._files_after(0, 100)  # doctest: +SKIP
            []


        :param after: The last Asset ID already given.
        :param limit: Most files to give.
        :return: The files, with their copies' Stores named by UUID.
        """
        files = record_files(
            tuple(self.iter_digital_asset_records()), self.iter_replica_records()
        )
        return sorted(
            (file for file in files if file[0] > after), key=lambda file: file[0]
        )[:limit]

    def _file_counter(self, first: int = FIRST_FILES) -> Callable[[], FileTally]:
        """
        Capture the records in memory, and offer to count them. A manager with a catalogue
        overrides this to count there.

        Example:
            >>> manager._file_counter()().groups  # doctest: +SKIP
            {}


        :param first: Files to remember in each situation.
        :return: The counting, which needs no manager state.
        """
        assets = tuple(self.iter_digital_asset_records())
        replicas = tuple(self.iter_replica_records())
        return lambda: tally_records(assets, replicas, first=first)

    def get_operational_status_history(
        self,
        *,
        limit: int | None = None,
    ) -> tuple[manager_api.StorageOperationalStatus, ...]:
        """Return bounded process-local observations in chronological order.

        The manager retains at most the newest 100 snapshots created by
        ``get_operational_status``. Reading does not refresh Stores, append a snapshot, or expose the
        mutable deque. A zero limit returns no values; negative, boolean, or noninteger limits are
        rejected.

        :param limit: Optional maximum number of newest retained observations.
        :return: Immutable oldest-to-newest snapshot tuple.
        """
        if limit is not None:
            if isinstance(limit, bool) or not isinstance(limit, int):
                raise TypeError(
                    "operational status history limit must be an integer or None."
                )
            if limit < 0:
                raise ValueError(
                    "operational status history limit must not be negative."
                )
        with self._lock:
            history = tuple(self._operational_status_history)
        if limit is None:
            return history
        if limit == 0:
            return ()
        return history[-limit:]

    def _store_operational_findings(
        self,
        store_statuses: tuple[manager_api.StoreStatusObservation, ...],
    ) -> tuple[
        list[manager_api.StorageOperationalIssue],
        list[manager_api.StorageRecoveryAction],
    ]:
        """
        Turn every plugin warning into an attributed warning issue, then add an unavailable issue
        and reload suggestion for each false availability flag. Message fallback applies only to
        false message values. Warning/issue construction failures propagate; writability alone
        produces no issue here.

        Example:
            >>> issues, actions = manager._store_operational_findings(())  # doctest: +SKIP


        :param store_statuses: Ordered observations already collected from configured Stores.
        :return: Pair of mutable issue/action lists in observation order.
        """

        issues: list[manager_api.StorageOperationalIssue] = []
        actions: list[manager_api.StorageRecoveryAction] = []
        for observation in store_statuses:
            issues.extend(
                manager_api.StorageOperationalIssue(
                    "store_warning",
                    manager_api.StorageOperationalSeverity.WARNING,
                    warning,
                    store_ref=observation.store_ref,
                    recoverability=manager_api.StorageOperationalRecoverability.UNKNOWN,
                )
                for warning in observation.status.warnings
            )
            if observation.status.available:
                continue
            message = (
                observation.status.message
                or f"Store {observation.store_ref} is unavailable."
            )
            issues.append(
                manager_api.StorageOperationalIssue(
                    "store_unavailable",
                    manager_api.StorageOperationalSeverity.WARNING,
                    message,
                    store_ref=observation.store_ref,
                    recoverability=manager_api.StorageOperationalRecoverability.RETRYABLE,
                )
            )
            actions.append(
                manager_api.StorageRecoveryAction(
                    "reload_stores",
                    "Reload the Store after its endpoint becomes available.",
                    store_ref=observation.store_ref,
                )
            )
        return issues, actions

    def _ingest_operational_findings(
        self,
    ) -> tuple[
        list[manager_api.StorageOperationalIssue],
        list[manager_api.StorageRecoveryAction],
    ]:
        """
        Read journal summaries, skip committed state, and classify failed entries as errors with
        retry suggestions. Other states become pending warnings with recovery suggestions.
        Missing/false state becomes unknown; operation attribution is retained only for UUID
        instances. Getter, mapping, and string-conversion failures are not generally suppressed.

        Example:
            >>> issues, actions = manager._ingest_operational_findings()  # doctest: +SKIP


        :return: Pair of journal issue/action lists in supplied journal order.
        """

        issues: list[manager_api.StorageOperationalIssue] = []
        actions: list[manager_api.StorageRecoveryAction] = []
        for journal in self._ingest_journal_statuses(unfinished=True):
            state = str(journal.get("state") or "unknown")
            if state == "committed":
                continue
            operation_id = journal.get("operation_id")
            if not isinstance(operation_id, UUID):
                operation_id = None
            last_error = journal.get("last_error")
            if state == "failed":
                message = f"Ingest {operation_id} failed"
                if last_error:
                    message += f": {last_error}"
                issues.append(
                    manager_api.StorageOperationalIssue(
                        "ingest_failed",
                        manager_api.StorageOperationalSeverity.ERROR,
                        message,
                        operation_id=operation_id,
                        recoverability=manager_api.StorageOperationalRecoverability.RETRYABLE,
                    )
                )
                actions.append(
                    manager_api.StorageRecoveryAction(
                        "retry_ingest",
                        "Retry with the same operation UUID after correcting the failure.",
                        operation_id=operation_id,
                    )
                )
                continue
            issues.append(
                manager_api.StorageOperationalIssue(
                    "ingest_pending",
                    manager_api.StorageOperationalSeverity.WARNING,
                    f"Ingest {operation_id} remains in journal state {state!r}.",
                    operation_id=operation_id,
                    recoverability=manager_api.StorageOperationalRecoverability.AUTOMATIC,
                )
            )
            actions.append(
                manager_api.StorageRecoveryAction(
                    "recover_pending_ingests",
                    "Run pending-ingest recovery after required Stores are online.",
                    operation_id=operation_id,
                )
            )
        return issues, actions

    def _look_operational_findings(self, files: FileTally, findings: _Findings) -> None:
        """
        Report each Store where some of the files looked at weren't as recorded, and suggest
        verifying those.

        Example:
            >>> manager._look_operational_findings(files, findings)  # doctest: +SKIP


        :param files: The counted files, with what was found of the few looked at.
        :param findings: Receives an error for each such Store, and a suggestion for each file.
        :return: None.
        """
        for store_ref, look in files.looks.items():
            if not look.lost:
                continue
            findings.issue(
                manager_api.StorageOperationalIssue(
                    "store_files_missing",
                    _SEVERITY.ERROR,
                    f"{len(look.lost)} of {look.looked_at} files looked at in Store {store_ref} are missing, unreadable or of another size. Check that its disk is mounted, then audit it.",
                    store_ref=store_ref,
                    recoverability=manager_api.StorageOperationalRecoverability.MANUAL,
                )
            )
            for replica_id in look.lost:
                findings.action(
                    manager_api.StorageRecoveryAction(
                        "verify_replica",
                        "Verify the file, which was not found as recorded.",
                        replica_id=manager_api.ReplicaID(replica_id),
                        store_ref=store_ref,
                    )
                )

    def _replica_operational_findings(
        self, files: FileTally, findings: _Findings
    ) -> None:
        """
        Report Replicas recorded as missing, corrupt, unavailable or being deleted, reading no
        bytes. MISSING and CORRUPT are errors, UNAVAILABLE is a warning. Corruption has its own
        issue code, while missing/unavailable share replica_unavailable. Each receives a
        replication suggestion. DELETING produces a pending-deletion warning and a manual
        inspection action; it must not trigger automatic repair while the byte operation may
        still be running.

        Example:
            >>> manager._replica_operational_findings(files, findings)  # doctest: +SKIP


        :param files: The counted files.
        :param findings: Receives a count for each state and Store, and the first Replicas by ID.
        :return: None.
        """
        for situation, group in files.groups.items():
            for store_ref, _mode, state in situation.claims:
                kind = _REPLICA_FINDINGS.get(state)
                if kind is not None:
                    code, severity, action = kind
                    findings.count(code, severity, action, group.files, store_ref)
        first = sorted(
            replica_id
            for state in files.troubled
            for replica_id in sorted(files.troubled[state])[:FIRST_FILES]
        )
        for replica_id in first:
            replica = self._replicas.get(manager_api.ReplicaID(replica_id))
            # It may have been mended since it was counted.
            if replica is None or replica.state.value not in _REPLICA_FINDINGS:
                continue
            issue, suggested = _replica_finding(replica)
            findings.list_issue(issue)
            findings.list_action(suggested)

    def _policy_operational_findings(
        self,
        files: FileTally,
        store_statuses: tuple[manager_api.StoreStatusObservation, ...],
        findings: _Findings,
    ) -> None:
        """
        Judge each situation once, and report the files in those which miss the minimum of their
        replication or backup policy. A policy which can't be read or applied becomes a
        policy_assessment_failed error for each of its files. Violations are errors when no copy
        is readable, otherwise warnings.

        Example:
            >>> manager._policy_operational_findings(files, (), findings)  # doctest: +SKIP


        :param files: The counted files.
        :param store_statuses: Which Stores answer now.
        :param findings: Receives a count for each situation, and the first files by ID.
        :return: None.
        """
        available = {
            observation.store_ref
            for observation in store_statuses
            if observation.status.available
        }
        first: list[
            tuple[
                int,
                manager_api.StorageOperationalIssue,
                manager_api.StorageRecoveryAction | None,
            ]
        ] = []
        for situation, group in files.groups.items():
            if not situation.recorded:
                continue
            violations = self._judge(situation, available)
            for code, severity, action, _why in violations:
                findings.count(code, severity, action, group.files)
            first.extend(
                (asset_id, *_file_finding(asset_id, *violation))
                for violation in violations
                for asset_id in group.first
            )
        for _asset_id, issue, suggested in sorted(first, key=lambda found: found[0]):
            findings.list_issue(issue)
            if suggested is not None:
                findings.list_action(suggested)

    def _judge(self, situation: Situation, available: set[UUID]) -> list[_Violation]:
        """
        Find what is wrong with files in one situation, which may be that nobody can tell.

        Example:
            >>> manager._judge(situation, set())  # doctest: +SKIP


        :param situation: Policies and copies which some files have in common.
        :param available: Stores which answer now.
        :return: Unmet policies, or the reason why they couldn't be read or applied.
        """
        try:
            return self._situation_violations(situation, available)
        except Exception as error:
            reason = str(error) or type(error).__name__
            return [("policy_assessment_failed", _SEVERITY.ERROR, None, reason)]

    def _situation_violations(
        self, situation: Situation, available: set[UUID]
    ) -> list[_Violation]:
        """
        Apply both policies to one situation, by the rules which assess a single Asset, except
        that recorded copies in a Store which answers count as readable without being looked at.

        Example:
            >>> manager._situation_violations(situation, set())  # doctest: +SKIP


        :param situation: Policies and copies which some files have in common.
        :param available: Stores which answer now.
        :return: Issue code, severity, suggested action and its reason for each unmet policy.
        """
        report = self._policy_report(situation, available)
        severity = _SEVERITY.WARNING if report.readable else _SEVERITY.ERROR
        return [
            (code, severity, action, reason)
            for standing, code, action, reason in (
                (
                    report.replication,
                    "replication_policy_violation",
                    "plan_replication",
                    "Plan or execute additional live Replica placement.",
                ),
                (
                    report.backup,
                    "backup_policy_violation",
                    "plan_backup",
                    "Plan or execute an additional backup/archive Replica.",
                ),
            )
            if standing is not None and not standing.meets_minimum
        ]

    def _policy_report(
        self, situation: Situation, available: set[UUID]
    ) -> PolicyReport:
        """
        Count the copies which each policy of one situation accepts. Every answer about whether
        recorded files keep to their policies comes from here.

        Example:
            >>> manager._policy_report(situation, set())  # doctest: +SKIP


        :param situation: Policies and copies which some files have in common.
        :param available: Stores which answer now.
        :return: Where the files stand. A policy which can't be read or applied raises its error.
        """
        readable = [
            manager_api.ReplicaRecord(
                manager_api.ReplicaID(number),
                manager_api.DigitalAssetID(1),
                Location(store_ref, "any"),
                manager_api.ReplicaMode(mode),
                manager_api.ReplicaObservation(_STATE(state)),
            )
            for number, (store_ref, mode, state) in enumerate(situation.claims, 1)
            if state in manager_api.READABLE_REPLICA_STATES and store_ref in available
        ]
        verified = [copy for copy in readable if copy.state is _STATE.VERIFIED]
        replication: manager_api.ReplicationPolicy = self._default_replication_policy
        backup: manager_api.BackupPolicy = self.default_backup_policy
        if situation.replication_policy_id is not None:
            replication = self.get_replication_policy_record(
                manager_api.ReplicationPolicyID(situation.replication_policy_id)
            ).policy
        if situation.backup_policy_id is not None:
            backup = self.get_backup_policy_record(
                manager_api.BackupPolicyID(situation.backup_policy_id)
            ).policy

        def standing(
            policy_id: int | None,
            policy: manager_api.ReplicationPolicy | manager_api.BackupPolicy,
        ) -> Standing:
            """Count the copies which one policy accepts."""
            healthy = [
                copy
                for copy in verified
                if copy.mode is policy.mode
                and self._store_satisfies_policy(copy.location.store_ref, policy)
            ]
            return Standing(
                policy_id,
                policy.min_copies,
                policy.effective_target_copies,
                len(healthy),
                self._separated_copy_capacity(healthy, policy),
            )

        return PolicyReport(
            standing(situation.replication_policy_id, replication),
            standing(situation.backup_policy_id, backup),
            len(situation.claims),
            len(readable),
            len(verified),
        )

    def _reported(self, situation: Situation, available: set[UUID]) -> PolicyReport:
        """
        Give a situation's report, or one which says why there is none.

        Example:
            >>> manager._reported(situation, set())  # doctest: +SKIP


        :param situation: Policies and copies which some files have in common.
        :param available: Stores which answer now.
        :return: Where the files stand.
        """
        try:
            return self._policy_report(situation, available)
        except Exception as error:
            reason = str(error) or type(error).__name__
            return PolicyReport(None, None, len(situation.claims), 0, 0, reason)

    def file_policies(self, asset_id: int) -> PolicyReport:
        """
        Say where one file stands with its policies, by the rules of get_operational_status.

        It goes by what was last recorded. assess_digital_asset also looks at the file's copies.

        Example:
            >>> manager.file_policies(7).kept  # doctest: +SKIP
            True


        :param asset_id: The file's Asset ID.
        :return: Where it stands, which is nowhere good for a file nobody has recorded.
        """
        situation = Situation(None, None, ())
        for found, size_bytes, replication, backup, copies in self._files_after(
            asset_id - 1, 1
        ):
            if found == asset_id:
                situation = situation_of(
                    size_bytes, replication, backup, copies
                ) or Situation(replication, backup, ())
        return self._reported(situation, self._answering_stores())

    def policy_violation_steps(
        self, *, offset: int = 0, limit: int = FIRST_FILES
    ) -> tuple[
        Callable[[], FileTally],
        Callable[[FileTally], tuple[list[tuple[int, PolicyReport]], int]],
    ]:
        """
        Offer to list the files which break a policy, by the rules of get_operational_status.

        As with operational_status_steps, counting needs nothing else of the manager's, so others
        can be let in meanwhile. It goes through the whole library for every page.

        Example:
            >>> count, finish = manager.policy_violation_steps(limit=100)  # doctest: +SKIP
            >>> violations, total = finish(count())  # doctest: +SKIP


        :param offset: Files to skip.
        :param limit: Most files to list.
        :return: The counting, and the step which gives the files in ID order, and how many there are.
        """
        available = self._answering_stores()

        def finish(files: FileTally) -> tuple[list[tuple[int, PolicyReport]], int]:
            """Judge each situation once."""
            found: list[tuple[int, PolicyReport]] = []
            total = 0
            for situation, group in files.groups.items():
                if not situation.recorded:
                    continue
                report = self._reported(situation, available)
                if not report.kept:
                    total += group.files
                    found.extend((asset_id, report) for asset_id in group.first)
            found.sort(key=lambda file: file[0])
            return found[offset : offset + limit], total

        return self._file_counter(offset + limit), finish

    def _answering_stores(self) -> set[UUID]:
        """
        Name the Stores which answer now.

        Example:
            >>> manager._answering_stores()  # doctest: +SKIP
            set()


        :return: Their UUIDs.
        """
        return {
            observation.store_ref
            for observation in self.iter_store_statuses()
            if observation.status.available
        }

    def _deferred_recovery_issues(self) -> list[manager_api.StorageOperationalIssue]:
        """
        Snapshot an optional ingest_recovery_issues attribute and stringify every message into a
        warning. Missing attributes yield no warnings. No messages are cleared and no recovery runs;
        iteration/string/blank-message validation errors propagate.

        Example:
            >>> issues = manager._deferred_recovery_issues()  # doctest: +SKIP


        :return: New list of deferred-ingest recovery warning issues.
        """

        return [
            manager_api.StorageOperationalIssue(
                "ingest_recovery_deferred",
                manager_api.StorageOperationalSeverity.WARNING,
                str(message),
                recoverability=manager_api.StorageOperationalRecoverability.AUTOMATIC,
            )
            for message in tuple(getattr(self, "ingest_recovery_issues", ()))
        ]

    def list_ingest_operations(self) -> tuple[Mapping[str, object], ...]:
        """
        Return the journal-status hook result unchanged. The transient hook supplies an empty tuple;
        application overrides can expose durable summaries. This wrapper adds no filtering, copying,
        or redaction.

        Example:
            >>> operations = manager.list_ingest_operations()  # doctest: +SKIP


        :return: Tuple of mappings returned by _ingest_journal_statuses.
        """

        return self._ingest_journal_statuses()

    def recover_pending_ingests(
        self,
        operation_id: UUID | None = None,
    ) -> tuple[str, ...]:
        """
        Return an empty result because this base implements no durable journal recovery. The
        operation UUID is ignored without validation; no issue state is cleared or publication
        inspected here.

        Example:
            >>> messages = manager.recover_pending_ingests()  # doctest: +SKIP


        :param operation_id: Unused optional UUID accepted for interface conformance.
        :return: Empty tuple for every call to this base implementation.
        """

        del operation_id
        return ()

    def retry_ingest_operation(
        self,
        operation_id: UUID,
    ) -> manager_api.DigitalAssetIngestResult:
        """
        Reject retry because this base has no durable ingest journal. The supplied UUID is discarded
        without lookup or replay; the application manager can override this behavior.

        Example:
            >>> result = manager.retry_ingest_operation(operation_id)  # doctest: +SKIP


        :param operation_id: Unused UUID accepted for interface conformance.
        :return: Never returns; raises StoragePreconditionFailed explaining the absent durable journal.
        """

        del operation_id
        raise storage_errors.StoragePreconditionFailed(
            "transient storage managers have no durable ingest journal."
        )


__all__ = ["StorageOperationalStatusMixin"]

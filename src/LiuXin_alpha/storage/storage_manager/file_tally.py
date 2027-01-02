"""
Count a library's files by the situation they are in, instead of one by one.

A library of a million books has millions of files, but only a few situations: a verified copy
in one Store, say, and an unverified one in another, under the default policies. Whether that
satisfies the policies is worked out once for each situation, by the storage manager. All that
grows with the library is the counting done here.

The counting reads catalogue columns, so it says what was last recorded about each file. Only a
few files in each Store are looked at, whatever its size. That finds a disk which isn't mounted
or a folder which was emptied; finding every lost file is the audit's work.

Example:
    >>> tally = FileTally()
    >>> tally.add(1, 4096, None, None, [(7, "shelf", "active", "verified")])
    >>> tally.add(2, 1024, None, None, [(8, "shelf", "active", "verified")])
    >>> [(situation.claims, group.files) for situation, group in tally.groups.items()]
    [((('shelf', 'active', 'verified'),), 2)]
"""

from __future__ import annotations

import dataclasses
from collections.abc import Callable, Iterable, Iterator, Mapping, Sequence
from contextlib import closing, contextmanager
from typing import Any, NamedTuple
from uuid import UUID

from LiuXin_alpha.storage.api import errors as storage_errors
from LiuXin_alpha.storage.api import storage_manager_api as manager_api
from LiuXin_alpha.storage.api.models import Location
from LiuXin_alpha.storage.api.store_api import StoreAPI

# A manager lists this many problems of each kind, so this many files are remembered for each.
FIRST_FILES = 100
# Files to look at in each Store.
LOOKED_AT = 20
# Short reads, as a SQLite writer waits until one ends.
PAGE = 2_000

# One copy: its Store, mode and state. The database names a Store by its row's number.
Claim = tuple[Any, str, str]
# The same, after its Replica ID.
Copy = tuple[int, Any, str, str]
# Asset ID, size (None if the catalogue doesn't describe the file), the file's own replication
# and backup policies, and its copies.
File = tuple[int, int | None, int | None, int | None, list[Copy]]
_MODES = frozenset(mode.value for mode in manager_api.ReplicaMode)
_STATES = frozenset(state.value for state in manager_api.ReplicaState)
_DELETED = manager_api.ReplicaState.DELETED.value
# States which a manager reports for the copy itself, whatever the policies say.
_TROUBLED = frozenset(
    state.value
    for state in (
        manager_api.ReplicaState.MISSING,
        manager_api.ReplicaState.UNAVAILABLE,
        manager_api.ReplicaState.CORRUPT,
        manager_api.ReplicaState.DELETING,
    )
)


class Situation(NamedTuple):
    """
    Hold everything a policy looks at, which many files have in common.

    Example:
        >>> Situation(None, None, (("shelf", "active", "verified"),)).claims[0][2]
        'verified'


    :ivar replication_policy_id: The files' own replication policy, or None for the default.
    :ivar backup_policy_id: The files' own backup policy, or None for the default.
    :ivar claims: Store, mode and state of each copy which isn't deleted, in order.
    :ivar recorded: False if the catalogue has copies of a file it doesn't describe.
    """

    replication_policy_id: int | None
    backup_policy_id: int | None
    claims: tuple[Claim, ...]
    recorded: bool = True


def situation_of(
    size_bytes: int | None,
    replication_policy_id: int | None,
    backup_policy_id: int | None,
    copies: Iterable[Copy],
) -> Situation | None:
    """
    Keep what a policy looks at in one file.

    Example:
        >>> situation_of(4096, None, None, [(7, "shelf", "active", "deleted")]).claims
        ()


    :param size_bytes: The file's size, or None if the catalogue doesn't describe it.
    :param replication_policy_id: Its own replication policy, if it has one.
    :param backup_policy_id: Its own backup policy, if it has one.
    :param copies: Its copies.
    :return: Its situation, or None if there is no file: no description, and no copy.
    """
    claims = sorted(copy[1:] for copy in copies if copy[3] != _DELETED)
    if size_bytes is None and not claims:
        return None
    return Situation(
        replication_policy_id,
        backup_policy_id,
        tuple(claims),
        size_bytes is not None,
    )


class Standing(NamedTuple):
    """
    Say how many copies a policy wants of a file, and how many it has.

    Example:
        >>> standing = Standing(None, minimum=2, target=2, healthy=2, counted=1)
        >>> standing.meets_minimum
        False


    :ivar policy_id: The file's own policy, or None for the default.
    :ivar minimum: Copies without which the policy is broken.
    :ivar target: Copies it asks for.
    :ivar healthy: Verified copies of the policy's kind, in Stores which answer and which it allows.
    :ivar counted: Those of them which are far enough apart for the policy, up to its target.
    """

    policy_id: int | None
    minimum: int
    target: int
    healthy: int
    counted: int

    @property
    def meets_minimum(self) -> bool:
        """
        Tell whether the policy is kept.

        Example:
            >>> Standing(None, 1, 2, 1, 1).meets_minimum
            True


        :return: True if enough copies count.
        """
        return self.counted >= self.minimum

    @property
    def meets_target(self) -> bool:
        """
        Tell whether the policy has all it asks for.

        Example:
            >>> Standing(None, 1, 2, 1, 1).meets_target
            False


        :return: True if as many copies count as it asks for.
        """
        return self.counted >= self.target


class PolicyReport(NamedTuple):
    """
    Say where a file stands with both of its policies.

    Example:
        >>> PolicyReport(None, None, 1, 0, 0, "unknown policy").kept
        False


    :ivar replication: Where it stands with its replication policy, or None if nobody can tell.
    :ivar backup: The same for its backup policy.
    :ivar copies: Copies which aren't deleted.
    :ivar readable: Those of them which can be read, in Stores which answer.
    :ivar healthy: Those of them which are verified.
    :ivar problem: Why nobody can tell, or None.
    """

    replication: Standing | None
    backup: Standing | None
    copies: int
    readable: int
    healthy: int
    problem: str | None = None

    @property
    def kept(self) -> bool:
        """
        Tell whether both policies are known to be kept.

        Example:
            >>> PolicyReport(Standing(None, 1, 1, 1, 1), Standing(None, 0, 0, 0, 0), 1, 1, 1).kept
            True


        :return: False if either is broken or can't be judged.
        """
        return all(
            standing is not None and standing.meets_minimum
            for standing in (self.replication, self.backup)
        )


@dataclasses.dataclass(slots=True)
class Group:
    """
    Count the files in one situation, and remember the first of them.

    Example:
        >>> Group(files=2, size_bytes=5120, first=[1, 2]).files
        2


    :ivar files: Number of files.
    :ivar size_bytes: Their size, each counted once.
    :ivar first: The lowest Asset IDs among them.
    """

    files: int = 0
    size_bytes: int = 0
    first: list[int] = dataclasses.field(default_factory=list)


class Spread:
    """
    Pick some numbers evenly from a list too long to keep.

    Example:
        >>> spread = Spread(2)
        >>> for number in range(100):
        ...     spread.add(number)
        >>> spread.picked()
        [0, 64]
    """

    def __init__(self, wanted: int = LOOKED_AT) -> None:
        """
        Start with nothing.

        Example:
            >>> Spread().picked()
            []


        :param wanted: How many to pick.
        :return: None.
        """
        self._wanted = wanted
        self._kept: list[int] = []
        self._step = 1
        self._seen = 0

    def add(self, number: int) -> None:
        """
        Offer the next number.

        Example:
            >>> spread = Spread()
            >>> spread.add(7)
            >>> spread.picked()
            [7]


        :param number: The number.
        :return: None.
        """
        if self._seen % self._step == 0:
            self._kept.append(number)
            if len(self._kept) == 2 * self._wanted:
                self._kept = self._kept[::2]
                self._step *= 2
        self._seen += 1

    def picked(self) -> list[int]:
        """
        Give the numbers picked so far.

        Example:
            >>> Spread().picked()
            []


        :return: At most as many as wanted, in the order they came.
        """
        kept = len(self._kept)
        if kept <= self._wanted:
            return list(self._kept)
        return [self._kept[n * kept // self._wanted] for n in range(self._wanted)]


class Look(NamedTuple):
    """
    Say how a few of one Store's files were found.

    Example:
        >>> Look(looked_at=20, lost=(7,)).lost
        (7,)


    :ivar looked_at: How many files were looked at.
    :ivar lost: Replica IDs of those which are missing, unreadable or of another size.
    """

    looked_at: int
    lost: tuple[int, ...]


class FileTally:
    """
    Count files by situation, and remember the first copies in trouble.

    Files are added in the order of their IDs.

    Example:
        >>> FileTally().groups
        {}
    """

    def __init__(self, first: int = FIRST_FILES) -> None:
        """
        Start with no files.

        Example:
            >>> FileTally().troubled
            {}


        :param first: Files to remember in each situation.
        :return: None.
        """
        self.first = first
        self.groups: dict[Situation, Group] = {}
        self.troubled: dict[str, list[int]] = {}
        self.spreads: dict[Any, Spread] = {}
        self.samples: dict[UUID, list[tuple[int, str, int]]] = {}
        self.looks: dict[UUID, Look] = {}

    def add(
        self,
        asset_id: int,
        size_bytes: int | None,
        replication_policy_id: int | None,
        backup_policy_id: int | None,
        copies: Sequence[Copy],
    ) -> None:
        """
        Count one file.

        Example:
            >>> tally = FileTally()
            >>> tally.add(1, 4096, None, None, [(7, "shelf", "active", "missing")])
            >>> tally.troubled
            {'missing': [7]}


        :param asset_id: The file's Asset ID.
        :param size_bytes: Its size, or None if the catalogue doesn't describe the file.
        :param replication_policy_id: Its own replication policy, if it has one.
        :param backup_policy_id: Its own backup policy, if it has one.
        :param copies: Replica ID, Store, mode and state of each copy.
        :return: None.
        """
        for replica_id, store, _mode, state in copies:
            if state in _TROUBLED:
                first = self.troubled.setdefault(state, [])
                first.append(replica_id)
                if len(first) > 2 * FIRST_FILES:
                    first.sort()
                    del first[FIRST_FILES:]
            elif (
                state in manager_api.READABLE_REPLICA_STATES and size_bytes is not None
            ):
                spread = self.spreads.get(store)
                if spread is None:
                    spread = self.spreads[store] = Spread()
                spread.add(replica_id)
        situation = situation_of(
            size_bytes, replication_policy_id, backup_policy_id, copies
        )
        if situation is None:
            return
        group = self.groups.get(situation)
        if group is None:
            group = self.groups[situation] = Group()
        group.files += 1
        group.size_bytes += size_bytes or 0
        if len(group.first) < self.first:
            group.first.append(asset_id)

    def look_at(self, store_ref: UUID, store: StoreAPI) -> None:
        """
        Look at the files picked from one Store, and note which aren't as recorded.

        A Store which stops answering is left at that: its own status reports it.

        Example:
            >>> tally.look_at(store_ref, store)  # doctest: +SKIP


        :param store_ref: The Store.
        :param store: The Store as opened, which the caller may use now.
        :return: None.
        """
        looked_at, lost = 0, []
        for replica_id, key, size_bytes in self.samples.get(store_ref, ()):
            try:
                found = store.stat(Location(store_ref, key)).size == size_bytes
            except (
                storage_errors.StorageTimeout,
                storage_errors.StorageUnavailable,
                storage_errors.StorageUnsupportedOperation,
            ):
                break
            except storage_errors.StorageError:
                found = False
            looked_at += 1
            if not found:
                lost.append(replica_id)
        self.looks[store_ref] = Look(looked_at, tuple(lost))

    def usage(self) -> manager_api.StorageUsage:
        """
        Add up what the catalogue holds, and what each Store does.

        Example:
            >>> shelf, tally = UUID(int=1), FileTally()
            >>> tally.add(1, 7, None, None, [(7, shelf, "active", "verified")] * 2)
            >>> [store] = tally.usage().stores
            >>> store.logical_bytes, store.replica_bytes
            (7, 14)


        :return: Totals, with the Stores in order of their UUIDs.
        """
        stores: dict[UUID, dict[str, Any]] = {}
        for situation, group in self.groups.items():
            for store_ref in {claim[0] for claim in situation.claims}:
                store = stores.setdefault(
                    store_ref,
                    {
                        "digital_assets": 0,
                        "replicas": 0,
                        "logical_bytes": 0,
                        "replica_bytes": 0,
                        "unaccounted_replicas": 0,
                        "replica_states": {},
                        "replica_modes": {},
                    },
                )
                store["digital_assets"] += group.files
                store["logical_bytes"] += group.size_bytes
            for store_ref, mode, state in situation.claims:
                store = stores[store_ref]
                store["replicas"] += group.files
                store["replica_bytes"] += group.size_bytes
                if not situation.recorded:
                    store["unaccounted_replicas"] += group.files
                for name, value in (("replica_states", state), ("replica_modes", mode)):
                    store[name][value] = store[name].get(value, 0) + group.files
        recorded = [
            group for situation, group in self.groups.items() if situation.recorded
        ]
        return manager_api.StorageUsage(
            sum(group.files for group in recorded),
            sum(group.size_bytes for group in recorded),
            tuple(
                manager_api.StoreUsage(store_ref, **values)
                for store_ref, values in sorted(stores.items())
            ),
        )


def record_files(
    assets: Sequence[manager_api.DigitalAssetRecord],
    replicas: Iterable[manager_api.ReplicaRecord],
) -> list[File]:
    """
    Give files from records, for a manager which keeps them in memory.

    Example:
        >>> record_files([], [])
        []


    :param assets: Asset records, in ID order.
    :param replicas: Replica records, of these or other Assets.
    :return: The files, then those which have copies and no Asset record.
    """
    copies: dict[int, list[Copy]] = {}
    for replica in replicas:
        copies.setdefault(int(replica.digital_asset_id), []).append(
            (
                int(replica.replica_id),
                replica.location.store_ref,
                replica.mode.value,
                replica.state.value,
            )
        )
    files: list[File] = [
        (
            int(asset.digital_asset_id),
            int(asset.size_bytes),
            asset.replication_policy_id,
            asset.backup_policy_id,
            copies.pop(int(asset.digital_asset_id), []),
        )
        for asset in assets
    ]
    files += [(asset_id, None, None, None, copies[asset_id]) for asset_id in copies]
    return files


def tally_records(
    assets: Sequence[manager_api.DigitalAssetRecord],
    replicas: Sequence[manager_api.ReplicaRecord],
    *,
    first: int = FIRST_FILES,
) -> FileTally:
    """
    Count files from records, for a manager which keeps them in memory.

    Example:
        >>> tally_records([], []).groups
        {}


    :param assets: Every Asset record, in ID order.
    :param replicas: Every Replica record.
    :param first: Files to remember in each situation.
    :return: The files by situation.
    """
    tally = FileTally(first)
    for file in record_files(assets, replicas):
        tally.add(*file)
    sizes = {asset.digital_asset_id: int(asset.size_bytes) for asset in assets}
    known = {int(replica.replica_id): replica for replica in replicas}
    for store_ref, spread in tally.spreads.items():
        tally.samples[store_ref] = [
            (n, known[n].location.key, sizes[known[n].digital_asset_id])
            for n in spread.picked()
        ]
    return tally


def catalogue_tables(macros: Any) -> tuple[str, ...]:
    """
    Name the tables which describe files, as they are written in SQL.

    Finding them uses the connection which everybody shares. So whoever counts files beside
    others has to do this first, while nobody else can use the library.

    Example:
        >>> catalogue_tables(database.macros)  # doctest: +SKIP
        ('"digital_assets"', '"asset_replicas"', '"stores"')


    :param macros: The database's portable SQL macros.
    :return: The tables of files, of their copies and of Stores.
    """
    return tuple(
        macros._macro_table_sql(macros._physical_table(name))
        for name in ("digital_assets", "asset_replicas", "stores")
    )


class CatalogueFiles:
    """
    Read files from a catalogue's columns, decoding no records.

    Example:
        >>> with catalogue_files(database.macros) as files:  # doctest: +SKIP
        ...     files.after(0, 100)
    """

    def __init__(self, tables: tuple[str, ...], connection: Any) -> None:
        """
        Read through one connection.

        Example:
            >>> CatalogueFiles(catalogue_tables(database.macros), connection)  # doctest: +SKIP


        :param tables: What ``catalogue_tables`` answered.
        :param connection: An open connection, which stays the caller's.
        :return: None.
        """
        self._connection = connection
        self._assets, self._replicas, self._stores = tables

    def _read(self, sql: str, values: tuple[Any, ...] = ()) -> list[Any]:
        """Run one read to its end."""
        with closing(self._connection.execute(sql, values)) as cursor:
            return list(cursor.fetchall())

    def after(self, asset_id: int, limit: int) -> list[File]:
        """
        Read the next files, in ID order, as they are at one moment.

        Example:
            >>> files.after(0, 1)  # doctest: +SKIP
            [(1, 4096, None, None, [(7, 1, 'active', 'verified')])]


        :param asset_id: The last file already read, or 0 to start.
        :param limit: Most files to read.
        :return: The files, with Stores named by their rows' numbers.
        """
        # A row which doesn't describe a file is a placeholder, unless it has copies.
        rows = self._read(
            f"""
            SELECT id, size, replication, backup, asset_replica_id,
                asset_replica_store_id, asset_replica_mode,
                asset_replica_presence_status
            FROM (
                SELECT digital_asset_id AS id,
                    CASE WHEN digital_asset_hash_sha256 IS NULL
                        AND digital_asset_hash_blake3 IS NULL
                        AND digital_asset_scratch IS NULL
                        THEN NULL ELSE digital_asset_size_bytes END AS size,
                    digital_asset_replication_policy_id AS replication,
                    digital_asset_backup_policy_id AS backup
                FROM {self._assets} WHERE digital_asset_id > ?
                ORDER BY digital_asset_id LIMIT ?
            ) AS files LEFT JOIN {self._replicas}
                ON asset_replica_digital_asset_id = id
                AND asset_replica_store_id IS NOT NULL
                AND asset_replica_storage_key IS NOT NULL
            ORDER BY id, asset_replica_id
            """,
            (asset_id, limit),
        )
        files: list[File] = []
        for file_id, size, replication, backup, replica_id, *copy in rows:
            if not files or files[-1][0] != file_id:
                files.append((file_id, size, replication, backup, []))
            if replica_id is not None:
                store, mode, state = copy
                files[-1][4].append(
                    (replica_id, store, mode or "active", state or "unverified")
                )
        return files

    def store_refs(self) -> dict[int, UUID]:
        """
        Give each Store's UUID by its row's number.

        Example:
            >>> files.store_refs()  # doctest: +SKIP
            {1: UUID('5cfc4778-64ad-4ae7-8242-e2a719b9fc63')}


        :return: The Stores in the catalogue.
        """
        return {
            int(store_id): UUID(str(store_uuid))
            for store_id, store_uuid in self._read(
                f"SELECT store_id, store_uuid FROM {self._stores}"
            )
            if store_uuid
        }

    def places(self, replica_ids: Sequence[int]) -> dict[int, tuple[int, str, int]]:
        """
        Give the key and size of some copies, leaving out keys which are stored escaped.

        Example:
            >>> files.places([7])  # doctest: +SKIP
            {7: (7, 'shelf/frankenstein.epub', 4096)}


        :param replica_ids: The copies' Replica IDs.
        :return: Replica ID, key and recorded size, by Replica ID.
        """
        found = {}
        for start in range(0, len(replica_ids), 500):
            some = tuple(replica_ids[start : start + 500])
            for replica_id, key, size in self._read(
                "SELECT asset_replica_id, asset_replica_storage_key,"
                f" digital_asset_size_bytes FROM {self._replicas} JOIN {self._assets}"
                " ON digital_asset_id = asset_replica_digital_asset_id"
                f" WHERE asset_replica_id IN ({', '.join('?' * len(some))})",
                some,
            ):
                if size is not None and "\\" not in key:
                    found[int(replica_id)] = (int(replica_id), str(key), int(size))
        return found


@contextmanager
def catalogue_files(
    macros: Any, tables: tuple[str, ...] | None = None
) -> Iterator[CatalogueFiles]:
    """
    Read files on a connection of their own, or in the calling thread's open transaction.

    Example:
        >>> with catalogue_files(database.macros) as files:  # doctest: +SKIP
        ...     files.store_refs()


    :param macros: The database's portable SQL macros.
    :param tables: What ``catalogue_tables`` answered before, or None to ask it now.
    :return: The reads, until the block ends.
    """
    tables = tables or catalogue_tables(macros)
    active = macros.current_transaction_connection()
    if active is not None:
        yield CatalogueFiles(tables, active)
        return
    with closing(macros._macro_driver().get_connection()) as connection:
        yield CatalogueFiles(tables, connection)


def files_after(macros: Any, asset_id: int, limit: int) -> list[File]:
    """
    Read the next files from a catalogue, in ID order.

    Example:
        >>> files_after(database.macros, 0, 100)  # doctest: +SKIP


    :param macros: The database's portable SQL macros.
    :param asset_id: The last file already read, or 0 to start.
    :param limit: Most files to read.
    :return: The files, with their copies' Stores named by UUID.
    """
    with catalogue_files(macros) as catalogue:
        store_refs = catalogue.store_refs()
        return [
            (*file, known_copies(copies, store_refs))
            for *file, copies in catalogue.after(asset_id, limit)
        ]


def tally_catalogue(
    macros: Any,
    *,
    page: int = PAGE,
    first: int = FIRST_FILES,
    tables: tuple[str, ...] | None = None,
) -> FileTally:
    """
    Count files from a catalogue's columns.

    Each page is one short read, so other clients can write in between. The result may then mix
    moments, but each file is counted once and as it was at one of them.

    Example:
        >>> tally_catalogue(database.macros).groups  # doctest: +SKIP


    :param macros: The database's portable SQL macros.
    :param page: Files to read at a time.
    :param first: Files to remember in each situation.
    :param tables: What ``catalogue_tables`` answered, if others may use the library now.
    :return: The files by situation, with Stores named by their UUIDs.
    """
    counted = FileTally(first)
    with catalogue_files(macros, tables) as catalogue:
        last = 0
        while files := catalogue.after(last, page):
            for file in files:
                counted.add(*file)
            last = files[-1][0]
        named = _named(counted, catalogue.store_refs())
        chosen = [n for spread in named.spreads.values() for n in spread.picked()]
        places = catalogue.places(chosen)
    for store_ref, spread in named.spreads.items():
        named.samples[store_ref] = [places[n] for n in spread.picked() if n in places]
    return named


def catalogue_counter(
    macros: Any, *, first: int = FIRST_FILES
) -> Callable[[], FileTally]:
    """
    Prepare to count files while others may use the library.

    Example:
        >>> count = catalogue_counter(database.macros)  # doctest: +SKIP
        >>> count().groups  # doctest: +SKIP


    :param macros: The database's portable SQL macros, which nobody else is using now.
    :param first: Files to remember in each situation.
    :return: The counting, which uses a connection of its own.
    """
    tables = catalogue_tables(macros)
    return lambda: tally_catalogue(macros, first=first, tables=tables)


def known_copies(copies: Iterable[Copy], store_refs: Mapping[Any, UUID]) -> list[Copy]:
    """
    Name copies' Stores by UUID, leaving out those whose Store, mode or state means nothing.

    Example:
        >>> known_copies([(7, 1, "active", "verified"), (8, 2, "active", "lent")], {1: UUID(int=1)})
        [(7, UUID('00000000-0000-0000-0000-000000000001'), 'active', 'verified')]


    :param copies: The copies, with their Stores as the catalogue names them.
    :param store_refs: Each Store's UUID.
    :return: The copies which can be judged.
    """
    return [
        (replica_id, store_refs[store], mode, state)
        for replica_id, store, mode, state in copies
        if store in store_refs and mode in _MODES and state in _STATES
    ]


def _named(counted: FileTally, store_refs: Mapping[int, UUID]) -> FileTally:
    """Name Stores by UUID in a finished count, joining situations which turn out the same."""
    named = FileTally(counted.first)
    named.troubled = counted.troubled
    named.spreads = {
        store_refs[store]: spread
        for store, spread in counted.spreads.items()
        if store in store_refs
    }
    for situation, group in counted.groups.items():
        copies = known_copies([(0, *claim) for claim in situation.claims], store_refs)
        if not copies and not situation.recorded:
            continue
        same = named.groups.setdefault(
            situation._replace(claims=tuple(sorted(copy[1:] for copy in copies))),
            Group(),
        )
        same.files += group.files
        same.size_bytes += group.size_bytes
        same.first = sorted(same.first + group.first)[: named.first]
    return named


__all__ = [
    "FIRST_FILES",
    "CatalogueFiles",
    "File",
    "FileTally",
    "Group",
    "Look",
    "PolicyReport",
    "Situation",
    "Spread",
    "Standing",
    "catalogue_counter",
    "catalogue_files",
    "catalogue_tables",
    "files_after",
    "known_copies",
    "record_files",
    "situation_of",
    "tally_catalogue",
    "tally_records",
]

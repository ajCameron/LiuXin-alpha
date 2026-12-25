"""Same-account discovery and detached hosting for persistent Core sessions."""

from __future__ import annotations

import dataclasses
import hashlib
import json
import os
import secrets
import stat
import subprocess
import sys
import threading
import time
from pathlib import Path

from LiuXin_alpha.core.connections import is_sqlite, resolve_database_connection
from LiuXin_alpha.core.errors import CoreShutdownError
from LiuXin_alpha.core.lifecycle import CONTROL_OPERATIONS
from LiuXin_alpha.core.proxies.remote import RemoteCoreClient, RemoteProxyError

_PROTOCOL = 1
_IDLE_SECONDS = 300.0
_LEASE_SECONDS = 30.0
_HEARTBEAT_SECONDS = 10.0
_RECOVERY_SECONDS = 1.0
_MAX_RECOVERY_SECONDS = 10.0
# Things an owner either has or lacks. One which has more serves a client needing less.
_FACILITIES = (
    "enable_storage_manager",
    "strict_storage_manager_bootstrap",
    "storage_startup_on_add",
    "enable_maintenance",
    "repair_bootstrap_rows",
)


def _private_directory(path):
    path = Path(path).expanduser()
    if path.is_symlink():
        raise ValueError("Core discovery directory must not be a symbolic link")
    path.mkdir(mode=0o700, parents=True, exist_ok=True)
    if os.name == "nt":
        # Replace the DACL, rather than adding a grant to inherited permissions.
        import ctypes
        from ctypes import wintypes

        advapi = ctypes.WinDLL("advapi32", use_last_error=True)
        kernel = ctypes.WinDLL("kernel32", use_last_error=True)
        who = subprocess.check_output(
            ["whoami", "/user", "/fo", "csv", "/nh"], text=True
        )
        import csv

        sid = next(csv.reader([who.strip()]))[1]
        descriptor = wintypes.LPVOID()
        convert = advapi.ConvertStringSecurityDescriptorToSecurityDescriptorW
        convert.argtypes = [
            wintypes.LPCWSTR,
            wintypes.DWORD,
            ctypes.POINTER(wintypes.LPVOID),
            ctypes.POINTER(wintypes.DWORD),
        ]
        convert.restype = wintypes.BOOL
        if not convert(f"D:P(A;OICI;FA;;;{sid})", 1, ctypes.byref(descriptor), None):
            raise ctypes.WinError(ctypes.get_last_error())
        try:
            present, defaulted = wintypes.BOOL(), wintypes.BOOL()
            dacl = wintypes.LPVOID()
            get_dacl = advapi.GetSecurityDescriptorDacl
            get_dacl.argtypes = [
                wintypes.LPVOID,
                ctypes.POINTER(wintypes.BOOL),
                ctypes.POINTER(wintypes.LPVOID),
                ctypes.POINTER(wintypes.BOOL),
            ]
            if not get_dacl(
                descriptor,
                ctypes.byref(present),
                ctypes.byref(dacl),
                ctypes.byref(defaulted),
            ):
                raise ctypes.WinError(ctypes.get_last_error())
            set_acl = advapi.SetNamedSecurityInfoW
            set_acl.argtypes = [
                wintypes.LPWSTR,
                wintypes.DWORD,
                wintypes.DWORD,
                wintypes.LPVOID,
                wintypes.LPVOID,
                wintypes.LPVOID,
                wintypes.LPVOID,
            ]
            error = set_acl(str(path), 1, 0x80000004, None, None, dacl, None)
            if error:
                raise ctypes.WinError(error)
        finally:
            kernel.LocalFree.argtypes = [wintypes.LPVOID]
            kernel.LocalFree(descriptor)
    else:
        info = path.stat()
        if info.st_uid != os.getuid() or stat.S_IMODE(info.st_mode) & 0o077:
            raise PermissionError(
                "Core discovery directory must be private to this OS account (0700)"
            )
    return path.resolve()


def discovery_path(connection):
    if is_sqlite(connection["db_type"]):
        identity = ["sqlite", os.path.normcase(connection["database_path"])]
    else:
        from LiuXin_alpha.databases.database_driver_plugins.PostgreSQL.connection import (
            connect_postgres,
        )

        raw = connect_postgres(
            connection["database_metadata"], prompt_for_password=False
        )
        try:
            with raw.cursor() as cursor:
                cursor.execute(
                    "SELECT inet_server_addr()::text, inet_server_port(), current_database()"
                )
                address, port, database = cursor.fetchone()
            identity = [
                "postgresql",
                address or raw.info.host,
                port or raw.info.port,
                database,
                connection["database_metadata"]["schema"],
            ]
        finally:
            raw.close()
    key = hashlib.sha256(json.dumps(identity).encode()).hexdigest()
    root = os.environ.get("LIUXIN_CORE_RUNTIME_DIR")
    if root is None:
        root = (
            Path(os.environ.get("LOCALAPPDATA", Path.home() / ".cache"))
            / "LiuXin"
            / "core-owners"
        )
    return _private_directory(root) / (key + ".json")


def _json_value(value):
    if dataclasses.is_dataclass(value):
        return {
            key: _json_value(item) for key, item in dataclasses.asdict(value).items()
        }
    if isinstance(value, Path):
        return str(value)
    if isinstance(value, dict):
        return {key: _json_value(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [_json_value(item) for item in value]
    return value


def _facilities(options):
    """Name what these options turn on: a client's needs, or what an owner provides."""
    names = {name for name in _FACILITIES if options.get(name)}
    if options.get("cache_type") is not None:
        names.add(f"cache_type={options['cache_type']}")
    return names


def _fingerprint(options):
    """Identify the options on which a client and its owner must agree exactly."""
    from LiuXin_alpha.configuration import ConfigurationPaths

    # Creation is an action, not a lasting host option. The discovery name already
    # identifies the catalogue; driver aliases share the same physical owner.
    # Facilities are compared separately, because an owner may have more of them.
    ignored = {
        "create",
        "backup",
        "database_path",
        "db_type",
        "database_metadata",
        "cache_type",
        *_FACILITIES,
    }
    agreed = {k: v for k, v in options.items() if k not in ignored}
    if agreed.get("configuration_paths") is None:
        # Omitted paths mean the default ones, which another client may spell out.
        agreed["configuration_paths"] = _json_value(ConfigurationPaths.resolve())
    return hashlib.sha256(json.dumps(agreed, sort_keys=True).encode()).hexdigest()


class LeasedCoreClient(RemoteCoreClient):
    """Keep an owner lease; failed or closed clients allow only lifecycle controls."""

    def __init__(self, record, fingerprint, *, timeout_seconds):
        super().__init__(
            endpoint=record["endpoint"],
            bearer_token=record["token"],
            timeout_seconds=timeout_seconds,
        )
        self._lease_stop = threading.Event()
        self._lease_lock = threading.Lock()
        self._closed = False
        self._lease_id = secrets.token_hex(16)
        self._owner_instance = record["instance"]
        self._owner_fingerprint = fingerprint
        self._lease_error = None
        info = self.command(
            "owner.session",
            {
                "action": "attach",
                "lease": self._lease_id,
                "instance": self._owner_instance,
                "fingerprint": fingerprint,
                "protocol": _PROTOCOL,
            },
        )
        self._verify_owner(info)
        self._lease_client = RemoteCoreClient(
            endpoint=record["endpoint"], bearer_token=record["token"], timeout_seconds=2
        )
        self._lease_thread = threading.Thread(
            target=self._renew, name="core-client-lease", daemon=True
        )
        self._lease_thread.start()

    def _check_session(self, name):
        if str(name) in CONTROL_OPERATIONS:
            return
        with self._lease_lock:
            if self._closed:
                raise RemoteProxyError(
                    "Core session is closed; open a new session for application operations",
                    code="session_closed",
                )
            if self._lease_error is not None:
                raise RemoteProxyError(
                    "Core session failed; open a new session for application operations",
                    code="session_failed",
                ) from self._lease_error

    def _fail_lease(self, error):
        with self._lease_lock:
            if self._lease_error is None and not self._closed:
                self._lease_error = error
            self._lease_stop.set()

    def execute_command(self, command):
        self._check_session(command.name)
        try:
            return super().execute_command(command)
        except RemoteProxyError as error:
            if error.status_code in {401, 403}:
                self._fail_lease(error)
            raise

    def execute_query(self, query):
        self._check_session(query.name)
        try:
            return super().execute_query(query)
        except RemoteProxyError as error:
            if error.status_code in {401, 403}:
                self._fail_lease(error)
            raise

    def _verify_owner(self, info):
        if (
            info.get("instance") != self._owner_instance
            or info.get("fingerprint") != self._owner_fingerprint
            or info.get("protocol") != _PROTOCOL
        ):
            raise RuntimeError("Core owner instance or configuration changed")
        if info.get("state") != "RUNNING":
            raise RuntimeError("Core owner is stopping")

    def _renew(self):
        recovering = False
        delay = _HEARTBEAT_SECONDS
        backoff = _RECOVERY_SECONDS
        while not self._lease_stop.wait(delay):
            try:
                if recovering:
                    self._verify_owner(self._lease_client.query("owner.info"))
                    if self._lease_stop.is_set():
                        return
                info = self._lease_client.command(
                    "owner.session",
                    {
                        "action": "attach" if recovering else "heartbeat",
                        "lease": self._lease_id,
                        "instance": self._owner_instance,
                        "fingerprint": self._owner_fingerprint,
                        "protocol": _PROTOCOL,
                    },
                )
                self._verify_owner(info)
            except (RemoteProxyError, OSError) as error:
                if isinstance(error, RemoteProxyError) and error.status_code in {
                    401,
                    403,
                }:
                    self._fail_lease(error)
                    return
                recovering = True
                delay = backoff
                backoff = min(backoff * 2, _MAX_RECOVERY_SECONDS)
            except Exception as error:
                self._fail_lease(error)
                return
            else:
                recovering = False
                delay = _HEARTBEAT_SECONDS
                backoff = _RECOVERY_SECONDS

    def close(self):
        """Detach once and reject later application calls; lifecycle controls remain usable.

        Already admitted requests may finish. Closing does not shut down the owner
        or clear an earlier failure, and a failed detach is left to lease expiry.
        """
        with self._lease_lock:
            if self._closed:
                return
            self._closed = True
            self._lease_stop.set()
        self._lease_thread.join(timeout=3)
        try:
            self._lease_client.command(
                "owner.session",
                {
                    "action": "detach",
                    "lease": self._lease_id,
                    "instance": self._owner_instance,
                },
            )
        except Exception:
            pass  # A vanished owner or expired lease needs no remote cleanup.


def child_environment():
    """Use the same package checkout as the parent, including editable installs."""
    environment = dict(os.environ)
    root = str(Path(__file__).resolve().parents[2])
    environment["PYTHONPATH"] = os.pathsep.join(
        filter(None, (root, environment.get("PYTHONPATH")))
    )
    return environment


def connect_or_start(*, timeout_seconds=10, startup_timeout=60, **options):
    """Attach locally or start one detached owner; never replay user commands.

    A running owner is used when it provides everything these options turn on. One
    which does not is replaced if it is idle, and otherwise reported as a conflict.
    """
    connection = resolve_database_connection(
        database_path=options.get("database_path"),
        db_type=options.get("db_type", "SQLite"),
        database_metadata=options.get("database_metadata"),
        database_provider=options.get("database_provider"),
    )
    options.update(connection)
    options = _json_value(options)
    path = discovery_path(connection)
    if not is_sqlite(connection["db_type"]) and options.get("durable_job_path") is None:
        options["durable_job_path"] = str(path.with_suffix(".jobs.sqlite"))
    fingerprint, needs = _fingerprint(options), _facilities(options)
    deadline = time.monotonic() + startup_timeout
    retired = None
    child = None
    spawned_at = 0.0
    last_error = None
    log_path = path.with_suffix(".log")
    while time.monotonic() < deadline:
        try:
            record = json.loads(path.read_text())
            if record.get("protocol") != _PROTOCOL or record.get("key") != path.stem:
                raise ValueError(
                    "Core discovery protocol or catalogue identity mismatch"
                )
            missing = needs - set(record.get("provides", ()))
            agreed = record.get("fingerprint") == fingerprint
            if options.get("create") or missing or not agreed:
                # Verify liveness before treating a stale record as a conflict.
                probe = RemoteCoreClient(
                    endpoint=record["endpoint"],
                    bearer_token=record["token"],
                    timeout_seconds=2,
                )
                live = probe.query("owner.info")["instance"] == record["instance"]
                if live and options.get("create") and child is None:
                    raise FileExistsError(
                        "Catalogue already has an owner; creation was not performed"
                    )
                if live and (missing or not agreed):
                    if record["instance"] != retired:
                        answer = probe.command(
                            "owner.session",
                            {
                                "action": "retire",
                                "lease": secrets.token_hex(16),
                                "instance": record["instance"],
                            },
                        )
                        if not answer["retired"]:
                            lacking = ", ".join(sorted(missing)) or "other settings"
                            raise ValueError(
                                "Existing Core is in use with different ownership-time "
                                f"options ({lacking}); close it or use its configured endpoint"
                            )
                        retired = record["instance"]
                    # It removes this record once it has released the catalogue.
                    time.sleep(0.1)
                    continue
            return LeasedCoreClient(
                record, fingerprint, timeout_seconds=timeout_seconds
            )
        except (
            FileNotFoundError,
            json.JSONDecodeError,
            RemoteProxyError,
            OSError,
        ) as exc:
            if isinstance(exc, FileExistsError):
                raise
            last_error = exc
        if child is None:
            if (
                is_sqlite(connection["db_type"])
                and not options.get("create")
                and not Path(connection["database_path"]).exists()
            ):
                # Say so here; a child could only report it through its private log.
                raise FileNotFoundError(
                    f"Catalogue does not exist: {connection['database_path']!r}. "
                    "Use create=True to create one."
                )
            spawned_at = time.monotonic()
            # Clients differ in whether they need storage, and share this owner.
            hosted = {**options, "enable_storage_manager": True}
            flags = {}
            if os.name == "nt":
                flags["creationflags"] = (
                    subprocess.DETACHED_PROCESS | subprocess.CREATE_NEW_PROCESS_GROUP
                )
            else:
                flags["start_new_session"] = True
            fd = os.open(log_path, os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o600)
            with os.fdopen(fd, "ab", buffering=0) as log:
                child = subprocess.Popen(
                    [sys.executable, "-m", "LiuXin_alpha.core.owner_host"],
                    stdin=subprocess.PIPE,
                    stdout=log,
                    stderr=log,
                    close_fds=True,
                    env=child_environment(),
                    **flags,
                )
            try:
                child.stdin.write(
                    json.dumps({"options": hosted, "discovery": str(path)}).encode()
                )
                child.stdin.close()
            except BrokenPipeError:
                pass
        elif child.poll() == 0:
            # It served, then stopped before this client could attach.
            options["create"] = False
            child = None
        elif child.returncode is not None:
            # A racing starter may have lost to the owner now publishing readiness.
            # Other startup failures are kept in the private log without exposing DSNs.
            if child.returncode != 73:
                raise RuntimeError(f"Core owner startup failed; inspect {log_path}")
            # An owner may have been between stopping admission and releasing
            # exclusion. A later starter must still win the authoritative lock.
            if time.monotonic() - spawned_at >= 2.0:
                child = None
        time.sleep(0.1)
    raise TimeoutError(
        f"Core owner was not ready within {startup_timeout}s; it may be owned elsewhere. Configure its endpoint or inspect {log_path}"
    ) from last_error


class OwnerSessions:
    """Track client leases and decide when an unused owner may stop."""

    def __init__(
        self,
        instance,
        fingerprint,
        *,
        idle_seconds=_IDLE_SECONDS,
        clock=time.monotonic,
        shutdown_status=None,
        busy=lambda: False,
    ):
        self.instance, self.fingerprint = instance, fingerprint
        self.idle_seconds, self.clock = idle_seconds, clock
        self.leases = {}
        self.idle_since = clock()
        self.closing = False
        self._lock = threading.RLock()
        self._shutdown_status = shutdown_status
        self._busy = busy

    def info(self):
        with self._lock:
            status = (
                self._shutdown_status()
                if self._shutdown_status
                else {"state": "RUNNING"}
            )
            lifecycle = status["state"]
            if self.closing and lifecycle == "RUNNING":
                lifecycle = "DRAINING"
            return {
                "protocol": _PROTOCOL,
                "instance": self.instance,
                "fingerprint": self.fingerprint,
                "state": lifecycle,
            }

    def session(self, payload):
        with self._lock:
            return self._session(payload)

    def _session(self, payload):
        if (
            self.info()["state"] != "RUNNING"
            or payload.get("instance") != self.instance
        ):
            raise ValueError("Core owner is stopping or has changed")
        action, lease = payload.get("action"), payload.get("lease")
        if not isinstance(lease, str) or len(lease) != 32:
            raise ValueError("Invalid client lease")
        if action == "attach":
            if (
                payload.get("protocol") != _PROTOCOL
                or payload.get("fingerprint") != self.fingerprint
            ):
                raise ValueError("Core owner protocol or options mismatch")
            now = self.clock()
            self.leases = {
                key: expiry for key, expiry in self.leases.items() if expiry > now
            }
            if len(self.leases) >= 1024 and lease not in self.leases:
                raise ValueError("Core client lease capacity exhausted")
            self.leases[lease] = self.clock() + _LEASE_SECONDS
        elif action == "heartbeat":
            if lease not in self.leases or self.leases[lease] <= self.clock():
                raise ValueError("Core client lease expired; reopen the session")
            self.leases[lease] = self.clock() + _LEASE_SECONDS
        elif action == "detach":
            self.leases.pop(lease, None)
        elif action == "retire":
            # Stop early for a client this owner cannot serve, but only when idle.
            now = self.clock()
            in_use = any(expiry > now for expiry in self.leases.values())
            if not in_use and not self._busy():
                self.closing = True
            return {**self.info(), "retired": self.closing}
        else:
            raise ValueError("Unknown client lease action")
        self.idle_since = None
        return self.info()

    def should_stop(self, *, busy):
        with self._lock:
            return self._should_stop(busy=busy)

    def _should_stop(self, *, busy):
        if self.info()["state"] != "RUNNING":
            return True
        now = self.clock()
        self.leases = {
            key: expiry for key, expiry in self.leases.items() if expiry > now
        }
        if self.leases or busy:
            self.idle_since = None
            return False
        if self.idle_since is None:
            self.idle_since = now
        if now - self.idle_since >= self.idle_seconds:
            self.closing = True
        return self.closing


def _busy(runtime):
    if runtime._lifecycle.active or runtime._catalogue_owner._worker_count:
        return True
    manager = runtime.job_manager
    utility = getattr(manager, "utility", manager)
    if utility.list(states=("pending", "running")):
        return True
    from LiuXin_alpha.jobs.models import JobRunState
    from LiuXin_alpha.jobs.repository import now_ep_k

    durable = runtime._durable_jobs
    if durable is not None:
        offset = 0
        while True:
            runs, count = durable.repository.list_runs_page(
                limit=100,
                offset=offset,
                states=(JobRunState.QUEUED, JobRunState.LEASED, JobRunState.RUNNING),
            )
            for run in runs:
                if run.state != JobRunState.QUEUED or (
                    not run.admission_reason
                    and (
                        run.not_before_timestamp_ep_k is None
                        or run.not_before_timestamp_ep_k <= now_ep_k()
                    )
                ):
                    return True
            offset += len(runs)
            if not runs or offset >= count:
                break
    return False


def _wait_for_shutdown(runtime, state):
    while True:
        lifecycle = runtime.shutdown_status()["state"]
        if lifecycle == "CLOSED":
            return
        if lifecycle == "RUNNING" and state.should_stop(busy=_busy(runtime)):
            try:
                runtime.shutdown(timeout_seconds=0)
            except CoreShutdownError as error:
                if error.code not in {"shutdown_timeout", "shutdown_failed"}:
                    raise
        time.sleep(0.25)


def main():
    from LiuXin_alpha.core.authorization import KNOWN_CAPABILITIES, CoreTransportPolicy
    from LiuXin_alpha.core.factory import create_core
    from LiuXin_alpha.core.ownership import CatalogueOwnedError
    from LiuXin_alpha.core.transport.http import CoreHttpDaemon

    payload = json.load(sys.stdin)
    options = payload["options"]
    path = Path(payload["discovery"])
    _private_directory(path.parent)
    if options.get("configuration_paths") is not None:
        from LiuXin_alpha.configuration import ConfigurationPaths

        options["configuration_paths"] = ConfigurationPaths(
            **{
                key: Path(value)
                for key, value in options["configuration_paths"].items()
            }
        )
    fingerprint = _fingerprint(_json_value(options))
    instance, token = secrets.token_hex(16), secrets.token_urlsafe(32)
    try:
        runtime = create_core(**options)
    except CatalogueOwnedError:
        return 73
    state = OwnerSessions(
        instance,
        fingerprint,
        shutdown_status=runtime.shutdown_status,
        busy=lambda: _busy(runtime),
    )
    daemon = CoreHttpDaemon(
        runtime,
        policy=CoreTransportPolicy(capabilities=KNOWN_CAPABILITIES, bearer_token=token),
    )
    try:
        runtime.register_query_handler(
            "owner.info",
            lambda runtime, query: state.info(),
            remote_capabilities=("read",),
            serialized=False,
        )
        runtime.register_command_handler(
            "owner.session",
            lambda runtime, command: state.session(command.payload),
            remote_capabilities=("execute",),
            serialized=False,
        )
        daemon.start()
        record = {
            **state.info(),
            "provides": sorted(_facilities(options)),
            "key": path.stem,
            "endpoint": daemon.base_url,
            "token": token,
            "pid": os.getpid(),
        }
        temporary = path.with_name(path.name + "." + instance + ".tmp")
        fd = os.open(temporary, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        with os.fdopen(fd, "w") as stream:
            json.dump(record, stream)
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temporary, path)
        _wait_for_shutdown(runtime, state)
    finally:
        runtime.shutdown(timeout_seconds=30)
        server = daemon._server
        daemon.stop()
        if server is not None:
            server.drain_requests()
        try:
            if json.loads(path.read_text()).get("instance") == instance:
                path.unlink()
        except FileNotFoundError:
            pass
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

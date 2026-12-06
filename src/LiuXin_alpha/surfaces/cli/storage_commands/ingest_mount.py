"""Launch opted-in ingest in a private Linux namespace and relay cancellation.

Only the worker runs ingest and opens its catalogue. Namespace or mount failures
stop execution without a writable fallback. Mount evidence is attached to normal
run reports; resume replays the public option and establishes fresh protection.
"""

from __future__ import annotations

import argparse
import json
import os
import shutil
import signal
import subprocess
import sys
from types import FrameType

from LiuXin_alpha.ingest.source_mount import (
    SourceMountError,
    mount_namespace_id,
)
from LiuXin_alpha.surfaces.cli.storage_commands.constants import (
    EXIT_INTERRUPTED,
    EXIT_ISSUES,
    EXIT_OK,
    EXIT_TERMINATED,
    EXIT_USAGE,
)


def launch_mounted_ingest(args: argparse.Namespace) -> int:
    """Run the mount worker with inherited output and explicitly forwarded stop signals."""
    try:
        direct = bool(
            getattr(args, "source_image", None) or getattr(args, "source_device", None)
        )
        if direct != bool(getattr(args, "source_filesystem", None)):
            raise SourceMountError(
                "source-image/source-device requires --source-filesystem, and vice versa"
            )
        if getattr(args, "source_image", None) and getattr(args, "source_device", None):
            raise SourceMountError("select only one of source-image and source-device")
        namespace = mount_namespace_id()
        executable = shutil.which("unshare")
        if executable is None:
            raise SourceMountError(
                "--mount-source-read-only requires util-linux unshare"
            )
        values = {
            key: value
            for key, value in vars(args).items()
            if not key.startswith("_") and not callable(value)
        }
        payload = json.dumps(values, default=str).encode()
        # Block filesystems need privileges in the original user namespace.
        # Root also stays there for directory binds: a user namespace would
        # discard DAC override on private directories owned by other host users.
        # Ordinary users can establish directory binds via a new user namespace.
        command = [
            executable,
            *([] if direct or os.geteuid() == 0 else ["--user", "--map-root-user"]),
            "--mount",
            "--propagation",
            "private",
            "--",
            sys.executable,
            "-m",
            "LiuXin_alpha.surfaces.cli.storage_commands.ingest_mount_worker",
            str(namespace),
        ]
        with subprocess.Popen(
            command, stdin=subprocess.PIPE, start_new_session=True
        ) as process:
            return _wait_worker(process, payload)
    except (OSError, SourceMountError) as error:
        print(f"ERROR: read-only source mounting failed: {error}", file=sys.stderr)
        return 2


def _wait_worker(process: subprocess.Popen[bytes], payload: bytes) -> int:
    """Forward SIGINT/SIGTERM and reap the worker; exceptional exits also stop its process group."""

    def forward(number: int, _frame: FrameType | None) -> None:
        """Deliver cooperative cancellation to the ingest worker once per received signal."""
        if process.poll() is None:
            process.send_signal(number)

    previous = {
        number: signal.getsignal(number) for number in (signal.SIGINT, signal.SIGTERM)
    }
    try:
        for number in previous:
            signal.signal(number, forward)
        process.communicate(payload)
        code = process.returncode
        assert code is not None
        status = code if code >= 0 else 128 - code
        note = _exit_note(status)
        if note:
            print(note, file=sys.stderr)
        return status
    finally:
        for number, handler in previous.items():
            signal.signal(number, handler)
        if process.poll() is None:
            os.killpg(process.pid, signal.SIGKILL)
            process.wait()


def _exit_note(status: int) -> str | None:
    """
    Explain a worker exit status in one line, or return None for success.

    Exit 1 also means a run that completed with issues, so it isn't reported
    as a failure; "no writable fallback" matters only when the worker never
    started ingest.

    Example:
        >>> _exit_note(0) is None
        True
        >>> _exit_note(130).startswith("Read-only ingest was cancelled")
        True


    :param status: Worker exit status, signals already mapped to 128 + number.
    :return: The note to print on stderr, or None.
    """
    if status == EXIT_OK:
        return None
    if status == EXIT_ISSUES:
        return (
            "Read-only ingest ended with exit 1: it completed with issues, preflight "
            "was not ready, or the run failed. The report and the run log say which; "
            "`liuxin ingest runs issues RUN_UUID` lists a run's issues."
        )
    if status == EXIT_USAGE:
        return (
            "Read-only ingest did not run (exit 2): the configuration was refused or "
            "the source could not be mounted read-only. No writable fallback was run."
        )
    if status in (EXIT_INTERRUPTED, EXIT_TERMINATED):
        return (
            f"Read-only ingest was cancelled (exit {status}). Work already recorded is "
            "kept; `liuxin ingest runs resume RUN_UUID` continues the run."
        )
    return (
        f"Read-only ingest worker ended with status {status}; "
        "no writable fallback was run."
    )

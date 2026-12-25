"""Encode wire responses before headers, with bounded memory and temporary storage."""

from __future__ import annotations

import base64
import dataclasses
import datetime
import decimal
import enum
import json
import math
import pathlib
import tempfile
import uuid
from collections.abc import Mapping, Sequence
from contextlib import contextmanager

from LiuXin_alpha.core.transport.bounds import BufferCapacityError
from LiuXin_alpha.core.wire import CoreWireError

# Each string slice can expand to twelve ASCII bytes per Unicode code point.
_STRING_SLICE = 1024
_WORKSPACE = 64 * 1024


@contextmanager
def encoded_response(
    value, budget, *, max_bytes=8 * 1024 * 1024, max_depth=48, max_values=100_000
):
    """Yield (seekable binary file, length); never expose a partial encoding.

    Temporary files are private and deleted on every exit path. The HTTP server's
    admission limit bounds their aggregate size. Mapping index allocations and
    encoding scratch space are reserved before use; transmission borrows the same
    scratch reservation. Original application result objects are caller-owned.
    """
    active = set()
    remaining = max_values
    size = 0

    with budget.reserve(_WORKSPACE), tempfile.TemporaryFile(mode="w+b") as output:

        def emit(data):
            nonlocal size
            size += len(data)
            if size > max_bytes:
                raise CoreWireError("Core result exceeds the byte budget.")
            output.write(data)

        def string(text):
            if len(text) > max_bytes:
                raise CoreWireError("Core result exceeds the byte budget.")
            emit(b'"')
            for offset in range(0, len(text), _STRING_SLICE):
                encoded = json.dumps(
                    text[offset : offset + _STRING_SLICE], ensure_ascii=True
                )
                emit(encoded[1:-1].encode("ascii"))
            emit(b'"')

        def visit(item, depth):
            nonlocal remaining
            remaining -= 1
            if depth > max_depth or remaining < 0:
                raise CoreWireError("Core result exceeds the structural budget.")
            if item is None:
                emit(b"null")
            elif isinstance(item, bool):
                emit(b"true" if item else b"false")
            elif isinstance(item, int):
                emit(str(item).encode("ascii"))
            elif isinstance(item, str):
                string(item)
            elif isinstance(item, float):
                if not math.isfinite(item):
                    raise CoreWireError("Core result contains a non-finite float.")
                emit(json.dumps(item, allow_nan=False).encode("ascii"))
            elif isinstance(item, enum.Enum):
                visit(item.value, depth + 1)
            elif isinstance(item, bytes):
                if len(item) > max_bytes * 3 // 4:
                    raise CoreWireError("Core result exceeds the byte budget.")
                emit(b'{"$type": "bytes", "base64": "')
                for offset in range(0, len(item), 3072):
                    emit(base64.b64encode(item[offset : offset + 3072]))
                emit(b'"}')
            elif isinstance(item, (datetime.datetime, datetime.date, datetime.time)):
                emit(b'{"$type": ')
                string(type(item).__name__)
                emit(b', "iso": ')
                string(item.isoformat())
                emit(b"}")
            elif isinstance(item, decimal.Decimal):
                if not item.is_finite():
                    raise CoreWireError("Core result contains a non-finite decimal.")
                emit(b'{"$type": "decimal", "value": ')
                string(str(item))
                emit(b"}")
            elif isinstance(item, (pathlib.Path, uuid.UUID)):
                visit(str(item), depth + 1)
            else:
                identity = id(item)
                if identity in active:
                    raise CoreWireError("Core result contains a cycle.")
                active.add(identity)
                try:
                    if dataclasses.is_dataclass(item) and not isinstance(item, type):
                        pairs = (
                            (f.name, getattr(item, f.name))
                            for f in dataclasses.fields(item)
                        )
                    elif isinstance(item, Mapping):
                        pairs = item.items()
                    elif isinstance(getattr(item, "row_dict", None), Mapping):
                        visit(item.row_dict, depth + 1)
                        return
                    elif isinstance(item, (set, frozenset)):
                        if len(item) > remaining:
                            raise CoreWireError(
                                "Core result exceeds the structural budget."
                            )
                        # Match the shared wire contract's stable set ordering.
                        with budget.reserve(len(item) * 32):
                            values = sorted(item, key=repr)
                            sequence(values, depth)
                        return
                    elif isinstance(item, Sequence) and not isinstance(item, bytearray):
                        sequence(item, depth)
                        return
                    elif callable(getattr(item, "keys", None)) and callable(
                        getattr(item, "__getitem__", None)
                    ):
                        pairs = ((key, item[key]) for key in item.keys())
                    else:
                        raise CoreWireError(
                            f"Core result is not transport-safe: {type(item).__name__}"
                        )
                    with budget.growing() as reservations:
                        entries = {}
                        key_bytes = 0
                        for key, child in pairs:
                            if len(entries) >= remaining:
                                raise CoreWireError(
                                    "Core result exceeds the structural budget."
                                )
                            wire_key = str(key)
                            key_bytes += len(wire_key)
                            if key_bytes > max_bytes:
                                raise CoreWireError(
                                    "Core result exceeds the byte budget."
                                )
                            if wire_key in entries:
                                raise CoreWireError(
                                    "Core result has colliding mapping keys."
                                )
                            reservations.grow(160 + len(wire_key) * 4)
                            entries[wire_key] = child
                        emit(b"{")
                        for index, key in enumerate(sorted(entries)):
                            if index:
                                emit(b", ")
                            string(key)
                            emit(b": ")
                            visit(entries[key], depth + 1)
                        emit(b"}")
                finally:
                    active.remove(identity)

        def sequence(items, depth):
            emit(b"[")
            for index, child in enumerate(items):
                if index:
                    emit(b", ")
                visit(child, depth + 1)
            emit(b"]")

        try:
            visit(value, 0)
        except BufferCapacityError:
            raise
        except (ValueError, OverflowError, RecursionError) as exc:
            raise CoreWireError("Core result cannot be encoded.") from exc
        output.seek(0)
        yield output, size

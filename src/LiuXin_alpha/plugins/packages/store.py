"""Generation state shares the management journal and its command identity space."""

import hashlib
import json
import os
import sqlite3
from contextlib import closing, contextmanager
from pathlib import Path

from LiuXin_alpha.plugins.management.models import PluginManagementError
from LiuXin_alpha.plugins.management.policy import PluginPolicy


def digest(value):
    return hashlib.sha256(
        json.dumps(value, sort_keys=True, allow_nan=False).encode()
    ).hexdigest()


def sync_directory(path):
    """Persist renames on platforms providing directory fsync."""
    if os.name == "posix":
        fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)


def sync_tree(path):
    for root, _directories, files in os.walk(path, topdown=False):
        for name in files:
            with open(Path(root) / name, "rb") as stream:
                os.fsync(stream.fileno())
        sync_directory(root)


class Store:
    def __init__(self, components):
        self.root = Path(components).resolve() / "plugins" / "packages"
        self.policy = PluginPolicy(self.root.parent / "management.sqlite")

    @contextmanager
    def transaction(self):
        with self.policy.transaction() as db:
            db.execute(
                "CREATE TABLE IF NOT EXISTS package_state (id TEXT PRIMARY KEY, value TEXT NOT NULL)"
            )
            yield db

    def read(self, key, db=None):
        if db is not None:
            row = db.execute(
                "SELECT value FROM package_state WHERE id = ?", (key,)
            ).fetchone()
            return json.loads(row[0]) if row else None
        path = self.root.parent / "management.sqlite"
        if not path.exists():
            return None
        with closing(
            sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)
        ) as connection:
            if not connection.execute(
                "SELECT 1 FROM sqlite_master WHERE name='package_state'"
            ).fetchone():
                return None
            return self.read(key, connection)

    def write(self, db, key, value):
        db.execute(
            "INSERT OR REPLACE INTO package_state VALUES (?, ?)",
            (key, json.dumps(value, sort_keys=True)),
        )

    def state(self, db=None):
        return self.read("state", db) or {
            "revision": 0,
            "selected": None,
            "pending": None,
            "generations": [],
        }

    def generation(self, identity, db=None):
        value = self.read("generation:" + identity, db)
        if value is None:
            raise PluginManagementError(
                "Unknown package generation.", "plugin_unavailable"
            )
        return value

    def generation_path(self, generation):
        # Generation identities are service-generated hashes, never caller paths.
        identity = generation["generation_id"]
        if len(identity) != 64 or any(c not in "0123456789abcdef" for c in identity):
            raise PluginManagementError(
                "Invalid package generation.", "plugin_unavailable"
            )
        return self.root / "generations" / identity

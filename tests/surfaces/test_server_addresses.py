"""Check that an address of a server is never taken for the name of a file."""

from __future__ import annotations

from contextlib import nullcontext
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from LiuXin_alpha.core.connections import resolve_database_connection
from LiuXin_alpha.surfaces.core import SurfaceCoreSession
from LiuXin_alpha.surfaces.terminal import app

ADDRESS = "postgresql://reader:hunter2@localhost/library"


def test_the_terminal_opens_what_an_address_says(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """It made an empty library instead, in a folder named after the password."""
    opened: list[Any] = []

    def open_core(args: Any, *, create: bool, **_options: Any) -> Any:
        opened.append((args.database, create))
        return nullcontext(SimpleNamespace(client=None))

    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(app, "open_surface_core_from_args", open_core)
    monkeypatch.setattr(
        app, "TextDatabaseBrowser", lambda *_a, **_k: SimpleNamespace(run_commands=len)
    )
    app.main(["--database", ADDRESS, "--command", "tables"])
    assert opened == [(ADDRESS, False)]
    assert list(tmp_path.glob("postgresql*")) == []


def test_other_surfaces_do_too(monkeypatch: pytest.MonkeyPatch) -> None:
    """They all open their Core here."""
    from LiuXin_alpha.core import owner_host

    asked: list[dict[str, Any]] = []

    def connect(**options: Any) -> Any:
        asked.append(options)
        return SimpleNamespace()

    monkeypatch.setattr(owner_host, "connect_or_start", connect)
    SurfaceCoreSession.open(database_path=ADDRESS)
    assert [(o["database_path"], o["db_type"]) for o in asked] == [
        (ADDRESS, "PostgreSQL")
    ]


def test_core_makes_no_file_of_an_address() -> None:
    """Whoever asks for SQLite is told, without the password."""
    with pytest.raises(ValueError, match="PostgreSQL") as refused:
        resolve_database_connection(database_path=ADDRESS, db_type="SQLite")
    assert "hunter2" not in str(refused.value)

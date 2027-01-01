"""Check that an address is shown, logged and saved without its password."""

from __future__ import annotations

import pytest

from LiuXin_alpha.databases.database import Database
from LiuXin_alpha.databases.hidden_passwords import (
    fill_in_connection,
    hide_connection,
    name_for_address,
    without_passwords,
)
from LiuXin_alpha.ingest.embedded_metadata.covers import cover_folder
from LiuXin_alpha.ingest.embedded_metadata.runner import (
    default_plan_path,
    stream_batch_path,
)

SECRET = "hunter2"


@pytest.mark.parametrize(
    "address",
    [
        f"postgresql://reader:{SECRET}@localhost:5432/library",
        f" POSTGRES://reader:{SECRET}@localhost/library",
        f"postgresql://localhost/library?user=reader&password={SECRET}",
        f"postgresql:///library?host=/run/postgresql&password={SECRET}",
        f"postgresql:/library?sslpassword={SECRET}",
        f"postgresql://reader:{SECRET}@localhost:port/library",
        f"postgresql://reader:{SECRET}[@localhost/library",
    ],
)
def test_no_address_shows_its_password(address: str) -> None:
    """There is more than one place for a password in an address."""
    metadata = {"schema": "library", "postgres_url": address, "database_path": address}
    database = object.__new__(Database)
    database.type, database.metadata = "PostgreSQL", metadata
    for shown in (
        without_passwords(address),
        without_passwords(metadata),
        repr(database),
        str(database),
    ):
        assert SECRET not in str(shown)
    assert metadata["postgres_url"] == address


@pytest.mark.parametrize(
    "value",
    [
        "postgresql:///library",
        "postgresql://reader@localhost/library?application_name=a%20b",
        f"/home/reader:{SECRET}@home/library.sqlite",
        "library.sqlite",
        "",
        None,
        7,
    ],
)
def test_what_has_no_password_stays_as_it_is(value: object) -> None:
    """A file may have any name, and is still to be found under it."""
    assert without_passwords(value) == value


def test_a_job_gets_the_password_back() -> None:
    """The one which is right by then, for the library which is open and no other."""
    old, new, other = (
        {"database_path": url, "database_metadata": {"postgres_url": url}}
        for url in (
            f"postgresql://reader:{SECRET}@localhost/library",
            "postgresql://reader:changed@localhost/library",
            "postgresql://reader:changed@elsewhere/library",
        )
    )
    options = {**old, "title": "postgresql://a:b@c/d"}
    saved = hide_connection(options)
    assert SECRET not in str(saved)
    assert saved["title"] == options["title"]
    assert fill_in_connection(saved, old) == options
    assert fill_in_connection(saved, new) == {**new, "title": options["title"]}
    assert fill_in_connection(saved, other) == saved
    assert fill_in_connection(saved, None) == saved
    # Jobs which were saved with a password still run.
    assert fill_in_connection(options, new) == {**new, "title": options["title"]}


def test_plans_of_a_server_are_not_named_after_its_password() -> None:
    """They went to a folder whose name was the address."""
    address = f"postgresql://reader:{SECRET}@localhost/library"
    folder = cover_folder(address)
    assert folder.is_absolute()
    assert folder == cover_folder("postgresql://someone@localhost:5432/library")
    assert folder != cover_folder("postgresql://localhost/another")
    for path in (
        folder,
        default_plan_path(address, 1),
        stream_batch_path(address, "s", 1),
    ):
        assert SECRET not in str(path)
        assert "reader" not in str(path)
        assert str(name_for_address(address)) in path.parts

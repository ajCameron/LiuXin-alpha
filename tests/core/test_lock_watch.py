"""See that the watch which guards every other test of Core here notices a mistake."""

import pytest

from LiuXin_alpha.core import create_core
from tests.support.core_lock_watch import watching


@pytest.fixture
def core(tmp_path):
    with create_core(
        database_path=str(tmp_path / "library.sqlite"), create=True
    ) as core:
        yield core


def looking(core, sql="SELECT work_id FROM works", *, shared=True):
    """Do what a careless query would do, from a file which passes for one of Core's."""
    place = "/somewhere/LiuXin_alpha/core/runtime.py"
    there: dict = {}
    exec(
        compile("def ask(connection, sql): connection.execute(sql)", place, "exec"),
        there,
    )
    driver = core.database.driver
    connection = driver.conn if shared else driver.get_connection()
    try:
        there["ask"](connection, sql)
    finally:
        if not shared:
            connection.close()


def test_a_read_through_the_shared_connection_is_noticed(core):
    with watching() as found:
        looking(core)
    ((callers, sql),) = found.items()
    assert sql == "SELECT work_id FROM works"
    assert any("core/runtime.py" in caller for caller in callers)


def test_holding_the_lock_is_fine(core):
    with watching() as found, core._command_lock:
        looking(core)
    assert not found


def test_only_reading_is_fine_on_a_connection_of_ones_own(core):
    with watching() as found:
        looking(core, shared=False)
        assert not found
        looking(core, "DELETE FROM works", shared=False)
    assert list(found.values()) == ["DELETE FROM works"]


def test_core_s_own_commands_and_queries_are_fine(core):
    with watching() as found:
        core.command("metadata.create", {"data": {"title": "A Book"}})
        core.query("storage.status")
    assert not found

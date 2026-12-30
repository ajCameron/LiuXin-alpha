"""Give detached Core owners the lifetime of the test that starts them."""

from contextlib import ExitStack
from types import SimpleNamespace

import pytest
from liuxin_testing import owned_process


@pytest.fixture(autouse=True)
def _owned_core_hosts(monkeypatch, tmp_path):
    """Stop owned hosts before pytest removes their catalogues and runtime logs."""
    from LiuXin_alpha.core import owner_host

    monkeypatch.setenv("LIUXIN_CORE_RUNTIME_DIR", str(tmp_path / "core-owners"))
    # Patch only this module's launch boundary, leaving other subprocess users
    # and tests which replace Popen themselves unchanged.
    launcher = SimpleNamespace(**vars(owner_host.subprocess))
    with ExitStack() as children:

        def start(args, **options):
            return children.enter_context(owned_process(args, **options))

        launcher.Popen = start
        monkeypatch.setattr(owner_host, "subprocess", launcher)
        yield

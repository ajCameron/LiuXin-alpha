"""Remote parity and server-established settings authority."""

import pytest

from LiuXin_alpha.core import CoreHttpDaemon, RemoteCoreClient
from LiuXin_alpha.core.authorization import CoreTransportPolicy
from LiuXin_alpha.core.proxies.remote import RemoteProxyError
from LiuXin_alpha.plugins.preferences import PluginPreferencesClient, PreferenceScope

from .test_core import client, runtime


def test_http_preferences_and_legacy_named_aliases(tmp_path):
    with runtime(tmp_path) as core:
        daemon = CoreHttpDaemon(
            core, policy=CoreTransportPolicy.trusted("preferences-test")
        )
        try:
            daemon.start()
            host, port = daemon.server_address
            remote = RemoteCoreClient(
                endpoint=f"http://{host}:{port}", bearer_token="preferences-test"
            )
            bound = PluginPreferencesClient(
                remote, PreferenceScope("extension:example", "one")
            )
            first = bound.update({"count": 12}, command_id="http-update")
            bound.refresh()
            assert bound.get("count") == client(core).get("count") == 12
            operation = bound.for_operation({"count": 14})
            assert operation.get("count") == 14 and not operation.durable_writes
            assert client(core).get("count") == 12
            assert (
                remote.query("commands.outcome", {"command_id": "http-update"})[
                    "result"
                ]
                == first
            )
            assert (
                remote.query(
                    "preferences.get", {**bound.scope.payload(), "key": "count"}
                )["value"]
                == 12
            )
            remote.command(
                "preferences.set",
                {
                    **bound.scope.payload(),
                    "key": "count",
                    "value": 8,
                    "expected_revision": first["revision"],
                },
            )
            bound.refresh()
            assert bound.get("count") == 8
            remote.command(
                "preferences.delete",
                {
                    **bound.scope.payload(),
                    "key": "count",
                    "expected_revision": bound.snapshot().revision,
                },
            )
            assert (
                remote.query("preferences.list", bound.scope.payload())["values"][
                    "count"
                ]
                == 5
            )
            with pytest.raises(RemoteProxyError):
                remote.query(
                    "preferences.describe",
                    {**bound.scope.payload(), "scope": "library"},
                )
        finally:
            daemon.stop()


@pytest.mark.parametrize(
    "capabilities", [{"read"}, {"read", "write"}, {"read", "execute"}]
)
def test_non_admin_cannot_claim_plugin_namespace(tmp_path, capabilities):
    with runtime(tmp_path) as core:
        daemon = CoreHttpDaemon(
            core, policy=CoreTransportPolicy(frozenset(capabilities), "limited-token")
        )
        try:
            daemon.start()
            host, port = daemon.server_address
            remote = RemoteCoreClient(
                endpoint=f"http://{host}:{port}", bearer_token="limited-token"
            )
            scope = PreferenceScope("extension:example", "one").payload()
            with pytest.raises(RemoteProxyError):
                remote.query("preferences.describe", scope)
            with pytest.raises(RemoteProxyError):
                remote.command(
                    "preferences.update",
                    {**scope, "values": {"count": 7}, "expected_revision": None},
                )
            with pytest.raises(RemoteProxyError):
                remote.command(
                    "preferences.set",
                    {**scope, "key": "count", "value": 7, "expected_revision": None},
                )
            assert client(core).get("count") == 5
        finally:
            daemon.stop()

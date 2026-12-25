# Replace the complete database facade

`database_provider` selects a complete database implementation independently of
`db_type`, which still selects the underlying driver. Python remains the default.
The pure facade and factory contracts live in the plugin SDK under
`LiuXin_alpha_plugins.api.database.facade` and
`LiuXin_alpha_plugins.api.database.providers`.

```python
from LiuXin_alpha.core.library_services import LibraryServices

with LibraryServices.open(
    database_path="library.sqlite",
    database_provider="python",
    db_type="SQLite",
    enable_storage_manager=False,
    enable_maintenance=False,
) as services:
    database = services.database
```

The same selector is available on `create_core` and
`LiuXin_alpha.databases.providers.open_database`. Direct construction of
`LiuXin_alpha.databases.database.Database` explicitly selects Python.

An installed provider advertises a factory:

```toml
[project.entry-points."liuxin.database_providers"]
rust = "my_rust_bridge:open_database"
```

Only the selected factory is loaded. The factory accepts every keyword in
`DatabaseFactoryAPI`, including metadata, driver, creation, bootstrap and optional
runtime settings. Unsupported requests must fail explicitly. Unknown providers,
ambiguous installed names and factory failures never silently switch to Python.
The factory owns cleanup on construction failure; callers own successful results.

Application-local factories can use `register_database_provider(name,
factory_module=..., factory_attr=..., aliases=...)`. Names are trimmed and
case-folded; registrations are immutable and atomic. Local registration must run
in every worker process; installed entry points are discoverable in fresh workers.

A native implementation can supply its own rows, SQL helpers and connections.
It need not inherit Python Database or use an identity
wrapper. Explicit `DatabaseAPI.register(NativeDatabase)` supports nominal checks;
it does not establish semantic compatibility. The full facade, row and driver
behavior contracts still apply. Core serializes its calls, but makes them from
any thread and closes the database from its own shutdown thread, so a provider's
connections must not be bound to the thread which opened them. For a durable worker, Core
replaces `lock` on the database, its `driver` and its `driver_wrapper` with the owner's
commit boundary: a provider must honour that lock around every database operation. The
initial value may be `None`. Existing host API imports re-export the SDK
classes, with static bindings for the host's row and helper types.

Core retains the provider selector with captured connection metadata, including
in durable/reopened worker graphs. Borrowed objects should expose
`database_provider` or be passed with an explicit selector; otherwise they retain
the historical Python reopening default. A successful library open closes owned
resources in reverse order and leaves borrowed databases open.

Optional storage requires writable `storage` and `storage_bootstrap_report`
attributes. Maintenance can be disabled, injected, or supplied through
`configure_maintenance(enabled=...)`. Catalogue maintenance uses the optional
`get_maintenance_runtime(plugins=...)` hook: the library supplies domain plugins
and the provider owns its runtime. Native drivers need not expose Python private
maintenance state. Provider diagnostics use the `database-provider` family;
`database` continues to describe backend drivers.

The sibling `LiuXin-alpha-rust` checkout documents an independent SQLite Database
and Row implementation. Its current documented entry point takes a path and opens
existing catalogues; it does not yet claim the complete host facade. Before
registering it, supply the constructor adapter and remaining contract behavior.
Refer to that checkout's `docs/DATABASE_PROVIDER.md` and contract inventory.
This change does not modify or automatically activate the prototype.

See [SDK development](sdk-extraction.md) for installing a coordinated host/SDK pair.
The SDK's `docs/contracts/database_providers.md` contains the authoring contract.

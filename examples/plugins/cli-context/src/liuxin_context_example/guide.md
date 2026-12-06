# CLI execution context example

`liuxin demo inspect` prints this contribution's local settings and data paths.
It does not open a database or create the data/cache directories.

`liuxin demo inspect --set-count 5` persists a setting through the host's
preference service. Run the command again to read it. Different contributions
and local deployments retain independent settings.

Use `liuxin demo inspect --health --database /path/catalog.sqlite` to query an
existing local Core catalogue, or `liuxin demo inspect --health --core-endpoint
http://127.0.0.1:8080 --core-token-file /path/token` for an existing remote Core.
A deployment profile can also supply the connection. The plugin's preferences
stay on the client when using a remote Core.

The host closes each Core session when the command finishes. The example's logger
uses the host's existing logging configuration.

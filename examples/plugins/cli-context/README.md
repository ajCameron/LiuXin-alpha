# CLI execution context example

Build with the same Python 3.14 environment used for LiuXin:

```sh
python -m pip wheel --no-deps --wheel-dir /tmp/liuxin-example-wheels .
liuxin plugins packages plan --wheel /tmp/liuxin-example-wheels/liuxin_cli_context_example-1.0.0-py3-none-any.whl --offline --json
```

Apply the returned plan and activate its generation using the revisions reported
by those operations, as described in the
[package installation guide](../../../dev-docs/plugins/package-generations.md).
Run each command in a fresh process after activation:

```sh
liuxin demo inspect
liuxin demo inspect --set-count 5
liuxin manual show plugins.context-example
```

The command optionally accepts `--health` and the standard Core connection
options. Its preferences always live beside the client-local plugin installation.
See the [execution context contract](../../../dev-docs/plugins/cli-execution-context.md).

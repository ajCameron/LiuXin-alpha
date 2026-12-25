# Surface extension points

Implemented **2026-12-05**, starting with the CLI. Packages can contribute commands
and expose points for other packages to extend those commands. The central registry
owns declarations; each surface owns its contract, validation and execution.
Installation, upgrades, rollback and enable/disable use the existing package and
management services.

The [extensible manual](extensible-manual.md) also consumes these declarations:
packages can ship documentation pages and expose chapters for other packages.

For example, one package adds `liuxin reading`, exposes `example.reading.commands`,
and another supplies `liuxin reading recommend`. A leaf command can also target
the CLI root directly. Groups can nest by contributing another group at a child
point. This first contract does not open arbitrary built-in command groups.

## Package declaration

Declare a data resource in the `liuxin.extensions` entry-point group:

```toml
[project.entry-points."liuxin.extensions"]
commands = "reading_group:extensions.json"

[tool.setuptools.package-data]
reading_group = ["extensions.json"]
```

The value names JSON within the declaring distribution's installed files. It is
never loaded as a Python entry point. Include the JSON in the wheel. Each manifest
is limited to 64 KiB and 128 contributions. Unknown manifest/declaration fields,
duplicate JSON keys, non-finite numbers and unsupported manifest versions fail
closed for that manifest. Other manifests remain discoverable.

The group package's `reading_group/extensions.json`:

```json
{
  "version": 1,
  "contributions": [{
    "id": "reading",
    "point": "liuxin.cli.commands",
    "contract": "liuxin.cli.command.v1",
    "data": {
      "kind": "group",
      "name": "reading",
      "help": "Reading tools"
    },
    "provides": [{
      "id": "example.reading.commands",
      "contract": "liuxin.cli.command.v1"
    }]
  }]
}
```

A second wheel declares its own JSON resource in the same entry-point group. Its
ordinary Python package dependency should name a compatible version of the group
package, for example `dependencies = ["reading-group>=1,<2"]`. The installer resolves
that dependency normally; extension points add no separate installation system.

The second manifest:

```json
{
  "version": 1,
  "contributions": [{
    "id": "recommend",
    "point": "example.reading.commands",
    "contract": "liuxin.cli.command.v1",
    "data": {
      "kind": "command",
      "name": "recommend",
      "help": "Recommend a reading list",
      "arguments": [
        {"names": ["topic"], "help": "Subject to explore"},
        {"names": ["--limit", "-n"], "type": "integer", "default": 5},
        {"names": ["--verbose"], "type": "boolean"}
      ]
    },
    "implementation": "reading_recommendations.commands:run"
  }]
}
```

The handler is an ordinary synchronous callable receiving an `argparse.Namespace`
and returning an integer exit status. Only selecting that command imports it:

```python
def run(args):
    print(f"Recommendations for {args.topic}; limit={args.limit}")
    return 0
```

Global selectors arrive as `args.profile` or `args.system_root` when supplied.
Legacy handlers own their use of Core clients and other runtime resources.
Commands can now opt into the [execution context](cli-execution-context.md) with
`data.context = "liuxin.cli.context.v1"` and use `run(args, context)` instead.
That context supplies local preferences and owns lazily opened Core sessions.
The host never calls a parent handler or grants server administration rights.
Plugin Python executes with the process's existing authority.

## CLI contract v1

The CLI exposes `liuxin.cli.commands` with contract `liuxin.cli.command.v1`.
A group has exactly one provided point using that contract, and no implementation
or arguments. A command has one implementation and cannot expose child points.
Point IDs and contracts are lower-case dotted/dashed tokens; choose a package-owned
namespace. Command names use lower-case letters, numbers and single hyphens.

Arguments support required scalar positionals and named options. Option names
start with a long spelling and may include short aliases. Types are `string`
(default), `integer`, `number`, and optional `boolean` flags (false until present).
Value options support typed `default`, typed `choices`, and boolean `required`.
Positionals are always required. Argument destinations normalize hyphens to
underscores. Command aliases, variable arity, arbitrary converters, callbacks and
parent-group arguments are outside v1. Global selector and dispatch names are
reserved.

Help and completion use declarations without importing package implementations,
including the group package. The CLI captures selected client-local package
generations before discovering plugin commands. `--profile`, `--system-root`,
environment selection and persisted connections use the existing profile path
rules. Remote Core packages are not installed or executed on the CLI machine.

Built-in operations (including package recovery and `--version`) do not require
extension binding. Top-level help, completion and plugin commands discover
extensions; discovery failures leave built-ins available and report to stderr.
Programmatic `app.build_parser()` remains a built-in-only, side-effect-free grammar.
Call `create_parser(..., extensions=CliExtensions(snapshot, components))` to bind
an explicitly captured snapshot; normal `main()` handles discovery automatically.
Completion reuses that snapshot. Existing Bash completion includes nested paths;
zsh/fish renderers still expose only root and immediate child commands.

## Policy and failure behavior

`liuxin plugins list --family extension` exposes installed declarations.
IDs are `extension:<normalized-distribution>/<local-id>`, with the slash URL-encoded
as `%2F`. For a distribution named `reading-group`, disable its group with:

```sh
liuxin plugins disable 'extension:reading-group%2Freading'
liuxin plugins enable 'extension:reading-group%2Freading'
```

Use the same profile/component scope for management and dispatch. Enable/disable
has the existing command receipts and revision controls. Policy survives package
removal. A disabled group blocks all descendants. The CLI rechecks the selected
command and every owning group immediately before importing the handler; operations
already running may finish. Package changes still require a fresh process.

Missing points, exact contract mismatches, duplicate contribution IDs, competing
point owners, command-name collisions and ownership cycles prevent admission.
No contribution wins by discovery order. Built-in names cannot be replaced, and a
bad group blocks its descendants. Host binding diagnostics appear on stderr during
help/completion/plugin-command assembly; central inventory's unknown availability
for a valid manifest is not a promise that every host can bind it.

## Other surfaces

`plugins.registry.extensions.ExtensionPoint` and `bind_extensions(snapshot, points)`
are surface-independent. Hosts supply their supported points and validate their
own `data` contracts before binding. Contributions can expose further points with
exact contracts. Binding returns declarations in parent-first order with explicit
rejection reasons and never loads an implementation. The owning host enforces
admission, execution and teardown.

The terminal's existing command and lifecycle APIs remain authoritative. A terminal
adapter, richer CLI arguments, and published host binding diagnostics in Core are
future work; this change implements the shared declaration mechanism and CLI host.

See [central registry](central-registry.md), [management](management.md), and
[wheel generations](package-generations.md).

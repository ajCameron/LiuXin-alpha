# CLI command execution context

Implemented **2026-12-06**. A command can opt into a versioned, invocation-owned
context while retaining the `liuxin.cli.command.v1` composition contract. Existing
`run(args)` handlers and plugin-owned command groups continue to work unchanged.

## Declaration and handler

Add `context` and optionally `preferences` to a leaf command's `data`:

```json
{
  "kind": "command",
  "name": "inspect",
  "context": "liuxin.cli.context.v1",
  "preferences": {
    "version": 1,
    "fields": {"count": {"type": "integer", "default": 2}},
    "application_keys": []
  }
}
```

The enclosing contribution still supplies its ID, point, command contract and
`implementation`. Groups cannot declare contexts or preferences. Omitting
`preferences` supplies an empty schema; preferences without a supported context
are rejected. The host assigns the preference identity from the full registry
contribution ID, including its owning distribution. Schemas use the existing
bounded preference types and validators; they cannot override the identity.

```python
from liuxin_alpha_plugins.cli import CliCommandContext

def run(args, context: CliCommandContext) -> int:
    print(context.preferences.get("count"))
    if args.health:
        print(context.open_core().query("health", {}))
    return 0
```

The declaration determines the calling convention. There is no signature
inspection, fallback invocation, or asynchronous handler support. Older hosts
reject the unfamiliar command fields during passive validation; they do not call
a new handler with the wrong arguments.

## Services and ownership

`CliCommandContext` is a neutral SDK protocol; importing it imports neither Core
nor a surface. It exposes:

| Member | Meaning |
| --- | --- |
| `api_version` | Exact string `liuxin.cli.context.v1` |
| `contribution_id` | Registry-assigned command identity |
| `distribution`, `distribution_version` | Owning package name and installed version |
| `preferences` | Existing `PluginPreferencesClient`, scoped to this contribution |
| `logger` | Standard logger named `liuxin_alpha_plugins.cli.<contribution_id>` |
| `data_dir`, `cache_dir` | Client-local paths; computing them creates no directories |
| `open_core(...)` | Open a session and return a client with named `query`/`command` methods |

Preferences use the existing Core-owned service without opening a catalogue. They
have no instance selector, use the selected **settings** profile, and retain
revision checks, replayable command receipts, secret references and explicit
refresh. A CLI deployment `--profile` selects the installation/configuration
scope; it is not a plugin settings-profile name. Commands in one package have
independent settings. Explicit writes affect future reads; call `refresh()` to
adopt the changed values in the current command.

Passive extension schemas are also recognised by the existing Core preference
administration routes, including for disabled commands. Schema discovery imports
no handler and does not assert that the CLI can admit a command. Missing or
ambiguous contributions cannot supply a schema.

Local configuration paths are captured during discovery. The host uses these
same paths for settings even when Core operations target a remote server. There
is no settings upload or remote schema registration. Shared application values
are limited to the schema's declared `application_keys`.

Data and cache paths are respectively
`<components>/plugins/data/<sha256(contribution_id)>` and
`<components>/plugins/cache/<sha256(contribution_id)>`. They are stable across
package versions and settings-profile changes; deployments and contribution IDs
remain independent. Plugins create directories when needed. Removal and rollback
retain their data; migration and garbage collection are separate work.

## Connections and lifetime

Context commands receive the existing `--database`, `--core-endpoint`,
`--core-token-file`, `--core-timeout`, `--db-type` and `--job-ledger` options, plus
global deployment selectors. Their option names, aliases and destinations are
reserved for the host. Legacy commands keep their existing argument rules.

Profile/transport selection and authentication follow the existing surface
model: direct database and endpoint selectors are mutually exclusive and cannot
be combined with an explicit deployment selector. A captured deployment profile
can itself select a local database or remote endpoint. Connection selections are
copied before handler import and cannot be redirected by subsequent Namespace,
environment or profile-file changes. Credentials retain the existing token-file
loading behaviour when a session opens.

Relative local database, token-file and job-ledger paths are resolved before
handler import, so a later working-directory change cannot retarget them.

`open_core(enable_storage_manager=False, enable_maintenance=False)` opens a new
session on each call. Database creation is disabled. Missing connection selection
fails only when Core is requested, so settings-only commands need no catalogue.
Authentication and authorization use the supplied connection's existing rights.

The invocation closes every opened session in reverse order on success, ordinary
failure or interruption. Retained Core clients and preference mutations/refreshes
reject use after the invocation ends; detached captured preference reads remain
readable. Command code must not hand live context services to background work.
The host installs no logging handlers and puts no connection credentials in its
context representation.

Enablement is checked for the selected command and all owning groups before
context construction and handler import. Help, completion, registry inspection
and manual browsing remain passive. The context is API discipline for trusted
in-process Python, not a sandbox.

## Example and acceptance

The [buildable example](../../examples/plugins/cli-context/README.md) contributes a
group, settings-aware command and manual page. It can persist a count and query
local or remote Core health without importing surface implementation helpers.

Acceptance covers legacy coexistence, cross-package command composition, passive
help/completion/manual access, isolated durable settings, stale writes, malformed
schemas, lazy connection opening, fixed selectors, authentication failures and
cleanup after exceptions/interruption. Installed-wheel tests exercise compatible
upgrade/rollback while retaining settings. Validation results are recorded in
the working-memory implementation note.

See [surface extensions](surface-extensions.md),
[plugin preferences](preferences-through-core.md), and [next tasks](next_tasks.md).

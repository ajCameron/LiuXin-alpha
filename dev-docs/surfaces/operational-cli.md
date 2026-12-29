# LiuXin operational CLI

## Guided folder import (text and windowed consoles)

After connecting to a catalogue, enter `import ~/Downloads` or `import folder ~/Downloads` (quote paths
containing spaces), or `import folder` to be prompted for the path. The equivalent
spellings are `ingest folder` and `import-folder`.

Complete folders with Tab: type `import /mn`, press Tab to get `/mnt/`, then
continue typing and completing each directory. Relative paths and `~/` work too;
spaces are escaped automatically. Only directories are suggested. An ambiguous
prefix expands as far as possible; in the windowed console, a menu lists matches
and further Tab/Shift-Tab cycles them. In the text console, press Tab twice to list matches. These are
command-line completions, not completions for the wizard's numbered prompts.
If a folder has the same name as a subcommand, use `import ./folder-name`.

### Shell-like command editing

Press Tab on an empty command line to discover registered commands. Completion
also understands groups (`jobs <Tab>`), help targets (`help imp<Tab>`), and
documented long options (`jobs show 123 --<Tab>`), in addition to folders.
Suggestions come from the command registry and command usage text, including
plugin registrations, rather than a separate static command list.

In the windowed console, ambiguous completions open a paged list above the prompt.
Tab/Shift-Tab or Up/Down selects; Enter keeps the selection without running it;
press Enter again to execute. Esc dismisses the menu without arming exit. Editing
or moving the cursor dismisses the menu too. A unique match completes immediately.
For a selected directory, Right dismisses the menu and the next Tab lists children.

Left/Right edits anywhere in the line; Home/End or Ctrl-A/E jumps to its ends.
Backspace/Delete remove characters; Ctrl-D deletes at the cursor or exits only
when the command is empty. Ctrl-W deletes the preceding whitespace-delimited word;
Ctrl-U/K cuts before/after the cursor and Ctrl-Y restores the last cut text.
Up/Down (or Ctrl-P/N) recalls history and restores the unfinished draft at the end.
These editing operations reuse `prompt_toolkit`'s Buffer/Document implementation;
curses remains responsible for workspace drawing and input dispatch. Plain text
retains the platform readline/libedit editor and its native history/search keys.
No shell execution, pipes, command substitution, or environment expansion is added.

The numbered menu offers registration in place, registration plus verified copies
into a managed store, and a counts/size preview. Scanning includes subfolders and
recognised ebook extensions, skips symlinks, and never moves or deletes originals.
Preview does not register files or stores, but the managed job still has a receipt.

Copy mode lists configured writable stores or offers to create a local store in a
new/empty folder. Availability is checked by the import job. Source and destination
trees must not overlap. The existing
storage layer allocates destination names and verifies copied bytes; equal content
retains one Asset identity. Repeat imports recheck and reuse healthy destination
copies rather than producing another copy for each source filename.

Choose whether to add books from embedded metadata immediately, generate a metadata
review plan, or register files only. A final confirmation defaults to No. Metadata
operates on unattached files in the source store, including previously registered
files, not merely files discovered in this run. If scanning/copying reports errors,
metadata does not start automatically. Successful work remains recorded and errors
are shown; correcting the problem and rerunning can reuse it. A created destination
store or directory is not rolled back after a later failure.

In the windowed surface, press F7 before typing the command. After the wizard,
import runs in the activity panel while navigation and commands remain available.
Use `import folder status` for its summary or `import folder cancel` to request a
stop. One folder import runs per UI session. Cancellation keeps completed work;
closing the UI stops scheduling later phases and requests cancellation of the
current worker. If receipt delivery is still pending, the close message retains
the command receipt for inspection in Jobs; cancellation is not claimed confirmed.
Metadata is applied one book at a time between input polls. The plain text console
continues to wait for completion. The advanced
`ingest disk` and `ingest metadata` commands remain available unchanged.

Reviewed **2026-10-20**. Entry-point composition and named Core operations were checked. See [next tasks](next_tasks.md); older stage counts remain dated evidence.

The installed `liuxin` command exposes named, stable Core operations as
task-oriented command families. It deliberately does not expose a generic
operation dispatcher.

Running `liuxin` without arguments prints getting-started examples and the
command index. Start with `liuxin init --wizard` for a new catalogue, enter the
interactive text browser with `liuxin terminal`, or use `liuxin manual` to
browse the installed command guide. `liuxin terminal --help` shows the browser's
options; other commands use `liuxin COMMAND --help`.

The [user documentation](../../docs/README.md) includes installed man pages and
a [worked web-ingest guide](../../docs/web-ingest.md) for remote registration,
selective acquisition and resume.

## Listing and filtering records

In either connected console:

```text
list agents 'Clarke'
list agents 10:100
list agents 'Clarke' 1:20
list works --search '1984'
```

Search ignores case and matches each search word within the table's name/title
fields (agent names, work titles, filenames, store names, tags, etc.). The output
names the fields searched. Quote multiword text; use `--search` for numeric or
colon-containing text. For tables without recognized identity fields, use the
existing `search <table> <text>` command to search all fields.

Ranges are **1-based, inclusive result positions**, after filtering, in ascending
ID order. They are not ID ranges: `row agents:42` still selects ID 42. Output shows
the filter, displayed positions and total matches, and warns if the read source
reports incomplete results. Without a range, the configured page size applies.
At most 1000 rows may be requested at once; listing does not change browse state.
The old `list <table> <limit> [offset]` syntax remains supported (zero-based offset),
as do the unchanged `top` and `head` commands. Tab completes table names and
`--search`; `help list` shows examples.

## Readable command output

The windowed console formats tables for its actual content width, rather than
the whole terminal. Tables and grouped record details retain snapshots and reflow
when resized or expanded; this does not rerun the command or modify the catalogue.
Press **F9** to expand/restore command output, and **PageUp/PageDown** to scroll
by the visible output-page height. The input line and history remain intact.

Record lists such as `list agents`, `list works`, `list files` and `list stores`
prioritize IDs, meaningful names/titles, and type/status where available. Use
`list agents --details 'Clarke' 1:20` for grouped, labelled fields for each
matching record, or `list works --details 1:10` for an expanded page without a
filter. Options follow the table name and can appear before or after the search
and range. Each card includes its result position and record reference.
Use `row agents:123` (substitute the table and ID) for a single complete record. Plain text
retains its full-schema lists. Other command tables, including jobs, store views,
and import reports, use the same reflow support. Wider output can reveal columns
that did not fit the narrower view; per-cell preview limits still apply.
Ordinary prose/help wraps at word boundaries. Tables account for wide Unicode
characters and combining marks and escape control characters in cells.
Scrollback remains bounded; oversized tables retain recent rows and headings.
Windowed detailed records use indented field/value cards: section headings are
cyan and bold, field labels are bold, and empty values are dimmed and marked
`(empty)`. Continuation lines align beneath their values. Cards reflow on resize
and F9 expansion. Set `NO_COLOR` to disable colours; indentation and emphasis
remain. Plain-text output retains its existing grouped tables, without ANSI codes.

### List navigation, sorting, columns, relations and export

```text
list agents 'Clarke' 1:20 --sort name --columns id,name,type
next
prev
list works --sort -created_timestamp_ep_k 1:10
list agents 'Clarke' 1:5 --related
list agents 'Clarke' 1:100 --columns id,name,type --export clarke.csv
list works 1:20 --export works.json
```

`next [limit]` and `prev [limit]` retain the last successful list's filter, sort,
columns and detailed/related display settings. The forward step uses the previous
page size; an optional limit sets the new page size. Empty or failed requests
retain the previous position. `browse` and `use` leave list paging mode. Pages
are fresh reads, so intervening catalogue edits can move result positions.

Sort accepts comma-separated fields; prefix a field with `-` for descending
order. An ID tie-breaker keeps equal-valued records in a stable order. Fields
accept exact schema column names, unique suffixes, `id`, and `name`/`title` for
the table's preferred name/title field. Unknown or ambiguous fields are errors.
`--columns` controls both the displayed fields and exported columns, including
in detailed mode. It does not change which name/title fields are searched.

`--related` implies details and previews up to five related tables (works first),
three related records per table, and up to three link roles where available.
Counts and incomplete/unavailable previews are labelled. Role previews summarize
links for the source record; they are not paired with the displayed related rows.
Underlying query scan limits still apply. Use `show all TABLE:ID` for more.

`--export PATH.csv` or `PATH.json` writes the selected page/range, **not every
match**, using the same filter, ordering and chosen columns. Export is not
repeated by `next`/`prev`. Existing paths are never overwritten; incomplete
query results are refused. The parent directory must exist. Exports contain raw
record fields, not rendered/truncated cells or related previews. JSON retains
JSON-compatible types; CSV quotes commas/newlines and represents null as an empty
cell. CSV cells retain their original text, including spreadsheet formulas.

## Keyboard catalog workspace

`liuxin connect 1 windowed` opens the connected catalog in a bordered,
keyboard-first browser. Alternatively use `liuxin terminal --ui-mode windowed`
with the normal connection selectors. Books is the initial view.

- F2/F3/F4/F5 select Books/Authors/Stores/Jobs.
- Arrow keys select rows; PageUp/PageDown change pages; Enter inspects.
- `/` searches Books/Authors/Stores; Enter applies and Esc cancels.
- F6 cycles panes; F7 focuses the existing command console (history and Tab completion).
- F8 refreshes; F1 shows help; Esc returns to the list; F10 exits normally.
- Press Esc again within one second to exit, following the "Esc again to quit"
  hint. Other keys cancel the hint. Closing help or cancelling search does not
  arm exit, and nested command prompts retain their modal behaviour.
- Jobs Enter attaches a bounded incremental log reader to Activity.

Navigation and inspection are read-only; commands retain their existing write
capabilities and modal prompts. Blank Enter does not exit the console.
Wide terminals (110x30 or larger) show results/details and console/activity
side by side. Smaller terminals show one pane, selected with F6; below 60x16
the session asks for a resize without losing input. `NO_COLOR=1` disables color.
Views cache pages and preserve their own filters. F8 retries unavailable views;
query failures mark retained results stale rather than closing the console.
Store configuration and credential-bearing fields are redacted in inspection.

During a windowed session, Python prints, warnings, terminal logging, and native
or subprocess stderr are buffered into Console; worker output never draws curses
directly. Console diagnostics wrap to the pane width; focus it with F7 and use
PageUp/PageDown to read earlier output. F8 also forces a physical screen repaint.
Foreground ingest/sync failures include the job ID, available traceback, Core-host
log path, and a `jobs show <id> --traceback` command rather than a generic failure.

The optional `text` argument to `browse.category.items` filters labels
case-insensitively before pagination/counting; omitting it preserves existing
behavior. Catalog navigation adds no schema changes or worker-thread DB access.

## Connection and output contract

Every Core-backed leaf accepts one explicit transport or one system selector:

```text
--database PATH
--core-endpoint http://127.0.0.1:8765
--system-root /srv/liuxin
--profile production
```

`--database` composes and owns Core in the CLI process. `--core-endpoint`
speaks to an already-running Core daemon. `--system-root` reads
`liuxin-system.json`; `--profile` accepts a manifest path/directory or a name
from `$XDG_CONFIG_HOME/liuxin/profiles/`. `LIUXIN_SYSTEM_ROOT` and
`LIUXIN_PROFILE` provide the same selection for unattended services. Global
selectors work before or after the command, for example:

```bash
liuxin --system-root /srv/liuxin storage status
liuxin catalog search --profile production "Ursula Le Guin"
```

An operator can persist a credential-free pointer to one manifest instead of
repeating a selector:

```bash
liuxin connect                     # numbered menu of profiles and local databases
liuxin connect 1 text              # connect and open the plain text shell
liuxin connect 1 windowed          # connect and open the split-pane terminal
liuxin connect 1 web               # connect and serve the read-only web UI
liuxin connect --profile home      # select a named profile
liuxin connect /srv/liuxin         # select a manifest by system root
liuxin connect status             # inspect persisted/effective selection
liuxin doctor
liuxin storage status
liuxin disconnect
```

The pointer lives at `$XDG_CONFIG_HOME/liuxin/active-connection.json` (or
`~/.config/liuxin/`) with mode 0600 and contains only an absolute manifest
path. `connect` validates the manifest and opens Core by default; use
`--no-health-check` only when deliberately selecting an offline system.
On a terminal, bare `connect` shows a numbered menu of valid named profiles and
top-level SQLite files in the current working directory. Selecting a profile
uses it normally; selecting a database writes a mode-0600 generated manifest in
the user's LiuXin config directory and persists that connection. The usual
health check runs unless `--no-health-check` is supplied. Discovery reads only
the SQLite file signature; it does not modify database files, follow symlinks,
recurse into subdirectories, or test database health. `connect list` returns the
same choices as structured JSON without prompting. `connect status` reports the
persisted pointer and effective selector.
`connect NUMBER` selects the same numbered entry without prompting. Add a surface
to connect and launch it in one step: `text` (or `terminal`), `windowed`, `web`,
`web-write`, `api`, `opds`, or `calibre`. For example, `liuxin connect 1 text`
opens the plain text shell against the selected catalog. Saved profiles and
system roots also work: `liuxin connect --profile home text` or
`liuxin connect /srv/liuxin web`. `liuxin connect text` opens the selection menu
first on a terminal. Cancelling the menu does not launch a surface.
Numbers are recomputed from valid saved profiles followed by current-directory
SQLite files; check the menu or the JSON `index` fields after those inputs change.
The launched surface receives the selected manifest explicitly, even when an
environment variable overrides the saved default for later commands. HTTP
surfaces use their usual loopback defaults; use `liuxin serve SURFACE --profile
NAME` for custom server options.
Combined connect-and-open commands print a short launch message; use
`--output receipt.json` to save the full connection and health receipt.
`disconnect` removes only this pointer and never changes the manifest,
database, or Stores. Selection precedence is explicit command arguments,
then `LIUXIN_SYSTEM_ROOT`/`LIUXIN_PROFILE`, then the persisted connection.
Consequently an environment selector remains authoritative until it is unset.

Explicit `--database`/`--core-endpoint` values never silently combine with a
profile. `config path|show|validate` explains selection, redacts URL secrets,
checks manifest permissions and validates local paths. JSON output is deterministic,
ASCII-safe, valid for surrogateescaped legacy paths, and atomically published
without replacement unless `--replace-output` is explicit.

Named selectors are managed without editing JSON by hand:

```bash
liuxin config profiles add production /srv/liuxin
liuxin config profiles list
liuxin --profile production status
liuxin config profiles remove production --yes
```

Each named selector is a mode-0600, credential-free absolute manifest pointer.
Removing it does not modify the selected system. `liuxin status` is the concise
readiness projection; `doctor` retains the complete check report. Generate
completion with `liuxin completion bash|zsh|fish` (or write it atomically with
`--output`).

There are two intentionally different path contracts:

- `metadata file ...`, `storage files put/get`, `acquire get`, and the concise
  `ingest SOURCE --system-root ROOT` form read or write paths on the CLI host.
- `ingest disk ...`, `convert`, and `backup` submit managed workflows whose
  source, output, and staging paths are resolved on the Core host. A remote CLI
  does not upload those trees implicitly.

## Command families

- `catalog inherited-tags LEVEL ID` reads every attributed WEMI tag contribution;
  `--max-rows` bounds the complete inspection. It opens no worker or storage manager.
- `catalog repair merge REQUEST.json` and `catalog repair cleanup REQUEST.json`
  preview explicit identity/conflict and discard/preserve decisions. Apply requires
  `--yes --expected-state HASH`; stale previews and unresolved references/conflicts
  block the whole operation. `catalog repair receipt ID` reads the durable audit.
  The older `catalog metadata merge` now uses the same preview/apply policy.
  See [request examples and exclusions](../catalog/maintenance-repair-policies.md).

- `catalog agents rename ID NAME` and `catalog agents repair-sort ID [ID ...]`
  preview Agent name/sort maintenance; `--yes` applies it atomically. Preserve
  nonblank sorts by default, use `--sort-mode derive` to regenerate them, or
  provide `--sort-name` on rename. Person sort methods are comma/nocomma/copy.
  Repairs take at most 500 explicit IDs and need no maintenance installation
  or background worker. See [examples and policy](../../docs/maintenance.md#agent-names-and-sort-repair).
- `init [SYSTEM_ROOT]` creates or validates a path-backed catalogue and an
  optional managed primary Store. A system-root invocation also creates
  `ingest-materialized/`, `logs/ingest/`, and a mode-0600
  `liuxin-system.json` manifest. Re-running it is non-destructive and
  idempotent. `init` with no location in an interactive terminal (or explicit
  `init --wizard`) selects SQLite, APSW, or PostgreSQL, displays a redacted
  confirmation plan, and runs the appropriate health/readiness checks.
  The PostgreSQL wizard also asks for a system root and writes the reusable
  profile only after its readiness checks pass.
  PostgreSQL server/database/role provisioning remains explicit because those
  administrative concerns do not belong in an application schema initializer.
  `postgres init --system-root ROOT` can write the equivalent secret-free
  PostgreSQL manifest after successful schema creation; passwords remain in
  `.pgpass`, PGSERVICE, the process environment, or an external secret manager.
- `config path|show|validate|profiles` owns deployment selection rather than exposing
  the database preference store. `connect` and `disconnect` manage the
  credential-free persisted selector. `doctor [--full]` aggregates manifest,
  database, Core, Store, job, capability and optional-tool readiness with a
  stable exit status. `diagnostics collect` produces a redacted JSON support
  bundle and bounded failed-job log tails.
- `ingest SOURCE --system-root ROOT` is the concise local-host entry point for
  a bounded recursive mixed tree. It expands to the mature `storage ingest`
  operator, including archive-bomb budgets, logging, locking, reports, and
  graceful cancellation. Local runs enforce disk headroom with `--min-free-mib`
  and retain periodic resource telemetry, including the WSL backing volume.
  See [local ingest](../../docs/local-ingest.md) for controls and resource-stop
  recovery. `ingest disk ...` remains the distinct managed-job
  form for a source path visible to Core.
- `core health|capabilities|api` inspects one Core. `core serve` owns a local
  database and publishes the Core RPC transport with read-only authority by
  default. Writable/trusted roles need `--auth-token-file`; remote clients use
  `--core-token-file`. See [transport permissions](../core/transport_permissions.md)
  for the server-enforced role, Host/origin checks and protected deployment modes.
- `jobs list|show|wait|watch|result|logs|cancel|retry` owns the complete
  managed-job operator lifecycle. `jobs retry JOB_ID` creates a new run linked
  to the unchanged terminal job; successful jobs require
  `--allow-succeeded`. Workflow commands wait by default; `--detach` returns
  the submission receipt. A CLI wait timeout never silently cancels the Core
  job.
- `catalog` provides global search, browse projections, repository entities,
  hydrated bundles/graphs, WEMI links, identifiers, agents, and field
  definitions. `catalog custom-fields list|show|create|update|delete` exposes
  the stable semantic custom-field lifecycle; deletion is a preview unless
  `--yes` is explicit.
- `acquire formats|cover|resolve|get` discovers and retrieves catalogue
  resources without assuming that all resources are local filesystem paths.
- `metadata` owns hydrated metadata, dump/export, safe embedded-file
  inspection/rewrite, and online enrichment. Its detailed contract is in
  `metadata-cli.md`.
- `storage` retains the bounded recursive local `storage ingest` operator and
  adds Store/default/refresh administration, file and Replica transfer,
  locations, ingest-source registration, digital-asset policy inspection, and
  stable storage-graph resources. `storage files put --metadata-file` carries
  rich Store hints and derivation context alongside the bytes. Common setup no
  longer requires JSON. `storage add` with no arguments is the rclone-inspired
  guided front door: it asks Core for its selectable backend providers, shows
  their capabilities and limitations, collects the Store root/role/topology,
  displays a no-write confirmation plan, then saves, reloads, and optionally
  probes the Store. The equivalent unattended form is `storage add NAME KIND
  ROOT [OPTION=VALUE ...]`; `storage backends` (alias `providers`) exposes the
  same machine-readable provider catalogue. Roots and staging paths are always
  interpreted on the Core host. Durable options reject credential-like fields;
  credentials belong in backend-native profiles/environment injection or an
  external secret provider. A Store row is retained when reload or probing
  reports an unavailable endpoint, so transient remote failures do not discard
  operator intent; durable-only rows remain inspectable with `storage store
  show` and addressable by `storage store update` and `storage store delete
  --delete-from-database`. `storage store add
  KIND ROOT --name NAME` remains the compatibility spelling, while `store save`
  is the complete-object escape hatch. Use `storage sources add KIND LOCATION`
  for ingest sources;
  `sources register` retains its complete-object form. `storage replica verify`,
  `storage asset verify`, and bounded `storage audit` persist integrity
  observations. `storage status` gives an operator-oriented overview of every
  persisted Store row (including deliberately offline rows): name, kind, root,
  role, folder support, registration/default state, current availability and
  writability, capacity, catalogue Asset/Replica counts and bytes, Replica
  state/mode counts, and attributable warnings. Its summary reports overall
  Store, capacity, Replica, configuration-drift, and issue counts; the complete
  manager health value remains in `status` for machine consumers. Every problem is
  counted, and the first 100 of each kind are listed; `storage problems` lists the
  rest, file by file, optionally of one `--code`.
  `replica_bytes` sums authoritative Asset size once per live Replica; it is
  not filesystem allocated-block usage. Use
  `--refresh` when a live backend probe is worth its cost. `storage reconcile
  plan|apply` exposes the manager's safe recovery boundary. Reconcile apply
  reloads Stores and verifies Replicas only; placement, deletion and ingest
  retry remain separate explicit operations. `storage repair plan|apply`
  performs bounded verification and policy placement without deletion.
  `storage store evacuate STORE` previews by default, then copies and verifies
  replacements before retiring source claims when `--yes` is supplied.
  `storage recovery list|recover-pending|retry-ingest` exposes the durable
  ingest journal without pretending lost stream inputs can be replayed.
  Common configuration changes use typed `storage store update` options;
  endpoint changes are refused while live Replica claims remain.
- `ingest disk|remote-html|web` submits semantic workflows for paths or sources
  visible to Core. This is distinct from the heavily instrumented, CLI-local
  `storage ingest` mixed-tree run. `ingest web URL` records remote candidates;
  `--download` acquires selected copies, and `--registered-only` uses previously
  recorded candidates. `--list`, `--status RUN_ID` and `--resume RUN_ID` expose
  observations and saved-run recovery. See the [web-ingest runbook](../ingest/web_ingest_operations.md)
  for budgets and provenance. `ingest runs list|show|issues|resume`
  indexes the latter's durable reports and JSONL events. Resume reconstructs
  the original safety budget and paths from `cli_started`, reuses the run UUID,
  and refuses discovery/preflight attempts or a successful run without
  deliberate confirmation.
- `convert formats|options|run` inspects conversion support and submits a
  managed conversion using Core-host paths.
- `backup plan|workflows|show|save|run|squashfs|verify|restore` plans and runs
  durable backup declarations and provides the natural recovery aliases
  `backup verify` and `backup restore` for database backup files. The existing
  `squashfs` family remains the detailed sealed archive publication surface.
  Pack planning names a configured source Store and destination Store; it does
  not smuggle an unregistered output directory past the StorageManager.
- `database info|summary|telemetry|backup|verify-backup|restore|migrations|vacuum`
  exposes bounded driver-level inspection and upkeep. An explicit backup path
  is a Core-host path; `verify-backup` and `restore` operate on the CLI host.
  SQLite/APSW restore is offline-only, verifies the source, refuses live WAL
  companions, creates a hash-checked safety backup, and atomically publishes
  the replacement. PostgreSQL restore remains the responsibility of
  `pg_restore`/server backup tooling. Migration status/plan are read-only;
  apply previews unless `--yes` is supplied and currently covers additive
  storage metadata plus normalized-identity migration. Vacuum requires
  `--yes`.
- `maintenance status|duplicates|run|clean|merge` exposes maintenance without
  making repair an accidental side effect. Mutating commands emit a preview
  unless `--yes` is supplied.
  `maintenance install|drain|retry|pause|resume|prune|rebuild|upgrade` controls the
  optional durable journal. Rebuild resumes bounded Work projection scans;
  upgrade previews an implementation-authored migration before explicit apply.
  Drain runs bounded jobs; status starts no worker. PostgreSQL can use
  `--job-ledger PATH` for the separate jobs database. See
  [catalogue maintenance](../../docs/maintenance.md) for the workflow.
- `serve web|web-write|api|opds|calibre` runs packaged application surfaces.
- `plugins inspect` consolidates stable program, Store/source, metadata,
  conversion, and ingest capability advertisements. A failed optional probe is
  reported in its section rather than hiding successful probes.

The internal schema, row, cache, and preference operations remain Core
contracts for specialised application surfaces. They are not promoted as a
generic database-editing shell: semantic catalogue and metadata commands are
the safer operational vocabulary.

## HTTP safety

The current Core and packaged HTTP surfaces do not implement authentication or
TLS. They bind to `127.0.0.1` by default and reject non-loopback binds unless
`--allow-unsafe-remote-bind` explicitly acknowledges the risk. Prefer an SSH
tunnel or a protected, authenticated reverse proxy. The Core daemon also
enforces a configurable request-body ceiling (`--max-request-mib`).

Example tunnel:

```bash
ssh -L 8765:127.0.0.1:8765 liuxin-host
liuxin core health --core-endpoint http://127.0.0.1:8765
```

## Remote workflow example

```bash
liuxin ingest disk \
  --core-endpoint http://127.0.0.1:8765 \
  /srv/import/drives/disk-01 \
  --label disk-01 --detach

liuxin jobs watch \
  --core-endpoint http://127.0.0.1:8765 \
  JOB_ID --timeout 3600
```

The `/srv/import/...` path is on the Core host. `jobs logs JOB_ID --follow`
provides bounded incremental worker output; `jobs cancel JOB_ID` requests a
cooperative cancellation.

## First local ingest

```bash
liuxin init /srv/liuxin
liuxin ingest /media/archive-drives/disk-01 \
  --system-root /srv/liuxin
```

The first command emits machine-readable setup results and a suggested next
command. The second reads the system manifest, refuses a missing catalogue,
uses the configured materialization/log locations, and produces the same
durable report and event stream as the detailed `storage ingest` form.

## Guided initialization

```bash
liuxin init
# or, explicitly:
liuxin init --wizard
```

The wizard requires a terminal and makes no change until its displayed plan is
confirmed. SQLite and APSW create the same self-contained system-root layout as
the scripted form. PostgreSQL accepts either a URL or a `PGSERVICE` profile,
redacts credentials from the plan, creates/upgrades the LiuXin schema, and runs
the full core/storage/helper readiness checker. Its system manifest removes an
embedded URL password before it is written. Password handling remains in
`.pgpass`, `PGSERVICE`, `LIUXIN_POSTGRES_PASSWORD`, or the existing guarded
password prompt; the wizard does not ask to store a separate password.
Before collecting PostgreSQL connection details it detects a missing optional
Python driver and prints the appropriate `[postgres]` installation command.
Connection failures distinguish a missing database from an unavailable local
server/socket or unreachable remote host and point to `postgres setup-sql` or
`pg_isready` as appropriate.

The PostgreSQL database and login role must already exist for this initialization
wizard. For a new database, `liuxin postgres wizard` interactively prepares
separate, private server and database SQL files for review and manual execution;
it does not apply administrator changes. Then use `liuxin init --wizard` for
LiuXin schema creation/readiness, or `liuxin postgres init` and
`liuxin postgres check` directly in automation.

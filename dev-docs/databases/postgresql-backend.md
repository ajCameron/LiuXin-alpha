# PostgreSQL Backend Runbook

Reviewed **2026-10-20**. The driver, backend aliases and CLI entry points exist. Commands below are an operational runbook; this documentation review did not provision a server or rerun a live PostgreSQL deployment.

LiuXin's PostgreSQL backend is intended for large libraries where SQLite is not
the right persistence layer. The backend is registered as `PostgreSQL` with
aliases `postgres`, `postgresql`, and `pg`.

The [generated identifier contract](postgres-identifier-discovery.md) describes
how link discovery preserves the physical names already chosen by PostgreSQL.
That compatibility fix does not add SQLite's legacy title/book projections.

## Install

Use the repo-local environment and include the PostgreSQL extra:

```bash
bash scripts/create_venv.sh
. .venv/bin/activate
python -m pip install -e '.[postgres,test,search]'
```

The PostgreSQL extra installs `psycopg2-binary`. System `psycopg2` is also fine
when available in the active Python environment.

## SQL parameters and native operators

Configured PostgreSQL connections accept portable qmark parameters (`?`) and
native psycopg2 parameters (`%s` or `%(name)s`). Use one parameter style per
statement. SQL comments, quoted text and PostgreSQL JSON operators retain their
meaning. Prefer native parameters for PostgreSQL-specific SQL or use an explicit
cast when writing a portable parameter inside a native expression:

```python
connection.execute("SELECT INTERVAL %s DAY", ("2",))
connection.execute("SELECT CAST(? AS INTERVAL)", ("2 days",))
connection.execute("SELECT ?::jsonb ? ?", ('{"key": 1}', "key"))
connection.execute("SELECT ?::jsonb OPERATOR(pg_catalog.?) ?", ('{"key": 1}', "key"))
```

Temporal typed literals also support qmarks, including field qualifiers,
precision and time-zone modifiers. `SELECT INTERVAL ? DAY` binds its value;
`SELECT time ? day` can instead read JSON columns named `time` and `day`.
The adapter uses the supplied parameter count to distinguish these forms.
If several ambiguous positions permit more than one assignment, it raises
`ValueError` before execution and asks for native parameters or `CAST`, rather
than assigning values to an arbitrary interpretation. Syntax-only translation
helpers have no parameter count and leave these ambiguous qmarks as operators.

Explicit `OPERATOR([schema.]symbol)` names stay operators, including `?`, `?|`,
`?&` and `@?`. Native and qmark operands both work. Quoted schema names, comments
and the adapter's backtick identifier conversion retain their meaning inside
the operator notation.

Bare JSON column names such as `between`, `escape`, `set` and `values` remain
operands; the same words retain their grammatical meaning in BETWEEN, LIKE
ESCAPE, UPDATE SET and VALUES clauses. Both binding styles are covered by
native-server comparisons, including nested VALUES and tuple bindings.

Qmark bindings also work in keyword-separated SUBSTRING/OVERLAY and TRIM,
VARIADIC arguments, SELECT targets following DISTINCT ON, and window frame
offsets. ROWS/RANGE/GROUPS still name JSON columns at expression positions.

Execution reads `standard_conforming_strings` from the native connection's
ParameterStatus, without issuing SQL. Ordinary literals honor the current
setting, including startup options, SET LOCAL and rollback; explicit E-strings
always use backslash escapes. Maintenance guards and handler connections use
the same setting. Hooked scripts refresh it between statements; unhooked scripts
retain native whole-script parsing. Syntax-only translation without a connection
defaults to standard-conforming strings. See the
[eighth driver review repairs](database-driver-plugins-eighth-review-2026-11-11.md).

Newline-separated string continuations retain the first chunk's escape mode.
An initial `E'...'` therefore also governs later chunks without another `E`.
Line comments and CR/LF separators are supported. Quoted SQL-looking content
stays data during adaptation and maintenance script splitting. Regressions
compare committed values through independent readers and check rollback when
a later statement fails; see the
[seventh driver review repairs](database-driver-plugins-seventh-review-2026-11-10.md).

Identifiers and dollar tags recognize PostgreSQL's non-ASCII character rules,
including combining marks, emoji and Unicode spaces. Dollar-quoted contents
remain literal data through parameter adaptation, statement splitting and
installed-maintenance checks. Regressions compare native queries and committed
values read on a separate connection; see the
[sixth driver review](database-driver-plugins-sixth-review-2026-11-10.md).

`executemany` inspects the first row's arity once, then streams that row and the
remaining iterator through the same translated template. Rows must share the
same parameter shape. It does not retry or replay a partially consumed iterable;
the driver's batch method rolls back an input or execution failure.

## Guided Initialization

When the target database and login role already exist, the top-level wizard
can select a PostgreSQL URL or `PGSERVICE` profile, initialize LiuXin's schema,
and immediately run the full readiness checker:

```bash
liuxin init --wizard
```

The wizard displays a credential-redacted plan and requires confirmation
before schema creation. It can optionally write a mode-0600 connection
environment file, but it does not add a separately prompted password. Prefer
`.pgpass`, a service profile, or your normal secret manager. The explicit
commands below remain the reproducible route for automation and for creating
server roles/databases.

For an interactive first-time setup, use the PostgreSQL setup wizard to choose
the database, owner/runtime roles, schema, and destination for two SQL files:

```bash
liuxin postgres wizard
```

The wizard validates names using the same rules as `setup-sql`, shows the files
and objects it will describe, then writes `01-server.sql` and `02-database.sql`
with mode `0600`. It does not connect to the server or apply changes. Review and
run the server file against a maintenance database, set both role passwords
separately, and run the database file against the new target database. The
wizard prints the matching `psql` commands. Once PostgreSQL is ready, continue
with `liuxin init --wizard` to create LiuXin tables and check readiness.

The wizard also prints conditional Ubuntu/Debian server commands: install with
`sudo apt update && sudo apt install postgresql` if PostgreSQL is missing, use
`sudo systemctl start postgresql` if it is installed but stopped, and check it
with `pg_isready`. It only suggests these commands; it does not run them.

## Create Roles, Database, And Schema

Generate server-level setup SQL first. Run this as a PostgreSQL admin from a
maintenance database such as `postgres`:

```bash
python -m LiuXin_alpha.surfaces.cli postgres setup-sql \
  --section server \
  --database liuxin \
  --owner-role liuxin_owner \
  --runtime-role liuxin_runtime \
  --schema liuxin \
  > /tmp/liuxin-postgres-server.sql

sudo -u postgres psql -d postgres -f /tmp/liuxin-postgres-server.sql
```

Set role passwords separately with `psql` or your normal secret-management
tooling; do not put passwords in generated SQL files:

```bash
sudo -u postgres psql -d postgres
\password liuxin_owner
\password liuxin_runtime
\q
```

Then generate the database-local setup section and run it while connected to the
target database:

```bash
python -m LiuXin_alpha.surfaces.cli postgres setup-sql \
  --section database \
  --database liuxin \
  --owner-role liuxin_owner \
  --runtime-role liuxin_runtime \
  --schema liuxin \
  > /tmp/liuxin-postgres-database.sql

sudo -u postgres psql -d liuxin -f /tmp/liuxin-postgres-database.sql
```

The database section grants runtime privileges for existing tables and sets
default privileges for the owner role, so tables created later by
`liuxin_owner` are readable/writable by `liuxin_runtime`.

## Initialise LiuXin Tables

Create the LiuXin schema as the owner role:

```bash
python -m LiuXin_alpha.surfaces.cli postgres init \
  --url postgresql://liuxin_owner@localhost/liuxin \
  --schema liuxin
```

Use `.pgpass`, `PGSERVICE`, `LIUXIN_POSTGRES_PASSWORD`, or the interactive
password prompt for authentication. For non-interactive automation, add
`--no-password-prompt` only after credentials are already configured.

Initialization requires an absent or empty schema. It accepts the empty namespace
prepared by `setup-sql`, but refuses populated schemas rather than seeding or
repairing existing data. Use `postgres check` for an existing library. Concurrent
initializers serialize, and failed creation rolls back schema objects; see the
[creation contract](creation-and-replacement.md#postgresql).

## Check Runtime Readiness

Run the strict checker as the runtime role:

```bash
python -m LiuXin_alpha.surfaces.cli postgres check \
  --url postgresql://liuxin_runtime@localhost/liuxin \
  --schema liuxin
```

For a login-only check before schema creation:

```bash
python -m LiuXin_alpha.surfaces.cli postgres check \
  --url postgresql://liuxin_runtime@localhost/liuxin \
  --schema liuxin \
  --connect-only
```

To write a reusable environment file:

```bash
python -m LiuXin_alpha.surfaces.cli postgres check \
  --url postgresql://liuxin_runtime@localhost/liuxin \
  --schema liuxin \
  --connect-only \
  --store-env-file /tmp/liuxin-postgres.env
```

Password export is intentionally opt-in with `--store-password`; prefer
`.pgpass`, `PGSERVICE`, or a secret manager for persistent credentials.

## Service Profiles

`PGSERVICE` and `LIUXIN_POSTGRES_SERVICE` are supported. A service profile keeps
connection details out of command history:

```bash
python -m LiuXin_alpha.surfaces.cli postgres check \
  --service liuxin_runtime \
  --schema liuxin
```

The generated env file can also export a service name:

```bash
python -m LiuXin_alpha.surfaces.cli postgres write-env \
  --service liuxin_runtime \
  --schema liuxin \
  --output /tmp/liuxin-postgres.env
```

## Live Smoke

After the checker passes, run the disposable live smoke harness:

```bash
python scripts/run_postgres_live_smoke.py \
  --url postgresql://liuxin_owner@localhost/liuxin \
  --schema liuxin_smoke \
  --drop-schema
```

The smoke script creates/initialises the schema, runs strict checks, exercises a
small driver CRUD path, and drops the disposable schema when requested. Use
`--service`, `--env-file`, or `LIUXIN_POSTGRES_URL`/`LIUXIN_POSTGRES_SERVICE`
instead of `--url` when that better matches the environment.

## Common Failures

`PostgreSQL Python support is not installed` means the active LiuXin
environment lacks the optional driver. From a source checkout run:

```bash
python -m pip install -e '.[postgres]'
```

For an installed package, use `python -m pip install
'liuxin-alpha[postgres]'`. The init wizard detects this before asking for a
target.

`database "..." does not exist` means the server was reached but the selected
database has not been provisioned. Run `liuxin postgres wizard` to prepare
reviewable server and database setup files, or use `liuxin postgres setup-sql
--help` for the noninteractive SQL generator. Apply the server section as a
PostgreSQL admin, then the database section against the new database.

Connection-refused, missing local socket, and host-resolution failures include
a reachability hint. For a local target, check installation/service state with
`pg_isready` and the operating system's PostgreSQL service manager. For a
remote target, verify host, port, firewall, and remote service state.

`role "... " does not exist` means PostgreSQL accepted the socket/network
connection but the login role has not been created. Generate and apply the
`setup-sql --section server` output or create the role manually.

`No PostgreSQL URL or service profile configured` means no target was supplied
through `--url`, `--service`, `LIUXIN_POSTGRES_URL`, `LIUXIN_DATABASE_URL`,
`LIUXIN_POSTGRES_SERVICE`, or `PGSERVICE`.

Missing privilege checks after schema creation usually mean the database-local
setup section was not run, or default privileges were not applied for the owner
role that created the LiuXin tables.

## Passwords

The address of a library may hold a password. Only connecting needs it, so nothing else gets it.
[`databases/hidden_passwords.py`](../../src/LiuXin_alpha/databases/hidden_passwords.py) has the
functions for this. Use them for anything new which shows, logs or saves an address.

- **Shown and logged:** rows, the database, `database.info`, and so the terminal and the web
  pages say `postgresql://reader:***@localhost/library`.
- **Saved jobs** keep the address without its password. When one runs, the Core which owns the
  library puts its own back in, so a job also survives a changed password. A job for any other
  address which has a password is refused.
- **Import plans** of a library on a server are in `ingest-plans` among LiuXin's settings, in a
  folder whose name is made from the server and the database only.
- **An address is never a file.** `--database postgresql://...` opens PostgreSQL without
  `--db-type`. It used to make an empty SQLite library, in a folder named after the password.

Before 2027-01-01 all of these held the password. Jobs which were saved until then still do, in
the library's `application_command_outbox` table, its backups and the job file. They still run.
For a library which ran jobs, change the password.

Whoever starts a program with the address as an argument shows it in the list of processes.
`LIUXIN_POSTGRES_PASSWORD` or a service file avoids that.

`tests/core/test_hidden_passwords_postgres_live.py` asks every query and searches every table and
file for a password.

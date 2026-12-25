# LiuXin-alpha

Public, development fork of LiuXin. Alpha. DO NOT USE IN PROD.

Licensed under the GNU General Public License version 3; see [LICENSE](LICENSE)
and [COPYRIGHT](COPYRIGHT). Much of the code is derived from calibre.

Start with the [user guides and manual pages](docs/README.md) for installed
commands, including the [public-domain starter library walkthrough](docs/starter-library.md)
and [web registration and downloads](docs/web-ingest.md).
For the experimental Ubuntu 24.04 amd64 package, see the [pre-alpha installation guide](docs/apt-install.md).

Use the [developer documentation index](dev-docs/README.md) for
architecture, subsystem guides, testing, and CI ownership. Dated implementation
handoffs live in the [working-memory index](working-memory/index.md).

## Local Setup

LiuXin-alpha expects Python 3.14 or newer.

The shared plugin SDK remains **pre-alpha**. This checkout requires the unreleased
SDK 0.2.0; TestPyPI's older 0.1.0 uses a different import name. Production PyPI
publication is deferred, so local setup uses the SDK source checkout.

Keep the `LiuXin-alpha-plugins` SDK checkout beside this repository. Build its
local wheel first, then create the development environment:

```bash
python scripts/build_plugin_wheels.py --sdk-only --wheel-dir /tmp/liuxin-wheels
export PIP_FIND_LINKS=file:///tmp/liuxin-wheels
bash scripts/create_venv.sh
```

That creates `.venv/` in the repository root and installs the package in
editable mode with the `test`, `search`, and `conversion` extras.

The normal wheel is separately checked as an installed artifact, including
catalogue creation and reopen rather than only imports:

```bash
python scripts/build_plugin_wheels.py --wheel-dir dist
python scripts/verify_wheel_install.py dist/liuxin_alpha-0.0.0-py3-none-any.whl
```

Use `--sdk-source PATH` for a different SDK checkout. See
[SDK development](dev-docs/plugins/sdk-extraction.md) for dependency versions,
compatibility imports, and coordinated CI revisions.

The wheel owns its database schema and complete Calibre compatibility-resource
bundle. Installed HTML-to-EPUB conversion is part of the packaging gate. An
operator can overlay bundle files with `LIUXIN_CALIBRE_RESOURCES_DIR`; existing
resource layouts below `LIUXIN_BASE_DIR` remain compatible. See
`dev-docs/hacking/packaging.md` for the exact resolution and dependency boundaries.

Activate it with:

```bash
. .venv/bin/activate
```

Run the test suite with:

```bash
.venv/bin/python -m pytest
```

For a smaller local confidence pass—representative database contracts plus
smoke coverage across the rest of the project—run:

```bash
.venv/bin/python scripts/run_test_stream.py --stream confidence
```

The runner also exposes `database` and `smoke` streams; omitting `--stream`
still runs the full suite. See `dev-docs/hacking/test-streams.md` for the
selection and maintenance rules.

The full-suite helper also expects this repo-local venv:

```bash
bash scripts/run_full_test_suite.sh
```

Run the enforced modern maintainability and typing ratchet with:

```bash
bash scripts/run_type_checks.sh
```

The helper runs offline against the prepared `.venv`: it verifies complete
callable annotations across `file_formats`, rejects cycles in protected modern
API seams, enforces a complexity ceiling on modern orchestration, lints newly
ratcheted modules with Ruff, and runs `basedpyright` and `mypy` over a
zero-error target. Use `--install` when the `typing` extra still needs to be
installed or updated. The target is deliberately ratcheted rather than
claiming that inherited compatibility code is already strict. See
`dev-docs/architectural_reviews/maintainability-quality-gates.md` for scope and expansion rules.

## Storage ingest CLI

For a new local Linux deployment, initialise a self-contained system root and then
point LiuXin at a mounted drive or untidy source tree:

```bash
liuxin init /srv/liuxin
liuxin connect /srv/liuxin
liuxin ingest /media/archive-drives/disk-01
```

Running `liuxin init` with no location in an interactive terminal opens the
guided initializer. It can select SQLite, APSW, or PostgreSQL, shows a plan
before changing anything, and performs the appropriate post-initialization
checks. The PostgreSQL route initializes LiuXin's schema in an existing
database/login and runs the full backend readiness checker.

`init` creates the catalogue, a managed primary Store, materialization and log
directories, plus a non-secret `liuxin-system.json` manifest. It is idempotent
and does not delete existing catalogue or Store state. The concise `ingest`
form uses the bounded recursive mixed-file pipeline and requires a verified
read-only source mount on Linux. It detects existing directories, SquashFS/ext4
filesystem images and block devices:

```bash
sudo liuxin storage ingest "/archives/books.squashfs" --system-root /srv/liuxin
```

The system selector can be omitted when the invoking account has a saved
connection; `sudo` may select a different account's configuration. Images and
devices receive stable, automatically managed mount targets. The explicit
`--source-root PATH` directory interface retains opt-in mounting and is also
available on other operating systems.

The full mixed-file ingest surface remains available after installation:

```bash
liuxin storage ingest --help
```

Use `--discover-only` for classification with no catalogue writes and
`--preflight-only` to check an intended remote-host run before creating its
SQLite catalogue or materialization cache. See
`dev-docs/storage_and_backup/mixed_ingest_operations.md` for the full run, resume,
logging, locking, signals, reports, and service-supervision contract.
Completed and interrupted attempts can be inspected without reading JSONL by
hand:

```bash
liuxin ingest runs list --system-root /srv/liuxin
liuxin ingest runs issues RUN_UUID --system-root /srv/liuxin
liuxin ingest runs resume RUN_UUID --system-root /srv/liuxin
```

## Web ingest CLI

Web sources can be recorded without mirroring, then downloaded selectively:

```bash
liuxin ingest web https://example.org/books/ --system-root /srv/liuxin
liuxin ingest web https://example.org/books/ --download --registered-only \
  --extension epub --system-root /srv/liuxin
```

See the [web-ingest guide](docs/web-ingest.md) and `man liuxin-ingest-web` for
native and wget discovery, limits, provenance and resume. Registration records observed
links; only verified acquisitions become managed Assets and Replicas.

## Metadata CLI

The packaged metadata surface supports hydrated catalogue reads, deterministic
whole-catalogue or selected-Item JSON dumps, WEMI field updates, OPF export,
embedded ebook metadata inspection and safe rewritten-artifact output, plus
managed online identify and cover jobs:

```bash
liuxin metadata --help
liuxin metadata dump-json --database catalogue.sqlite --all --output metadata.json
```

Every command can instead use `--core-endpoint`. File paths always refer to the
CLI host and are transferred as bounded bytes; embedded writes create a new
artifact by default. See `dev-docs/metadata/metadata-cli.md` for the complete command,
JSON, atomic-output, in-place safety, and remote-operation contracts.

## Operational CLI

The installed command also exposes Core diagnostics and serving, managed jobs,
semantic catalogue search/acquisition, Store and Replica administration,
managed ingest/conversion/backup workflows, database upkeep, guarded
maintenance, packaged HTTP surfaces, and plugin/capability inspection:

```bash
liuxin connect /srv/liuxin
liuxin connect status
liuxin core health
liuxin doctor
liuxin disconnect

liuxin core health --database catalogue.sqlite
liuxin doctor --system-root /srv/liuxin
liuxin jobs list --database catalogue.sqlite
liuxin storage stores --database catalogue.sqlite
liuxin storage status --system-root /srv/liuxin
liuxin plugins inspect --database catalogue.sqlite
```

Core-backed leaves accept `--database`, `--core-endpoint`, `--system-root`, or
`--profile`; the last two also have `LIUXIN_SYSTEM_ROOT`/`LIUXIN_PROFILE`
environment forms. `connect` persists a mode-0600 manifest pointer for later
commands and terminals; explicit arguments and environment selectors take
precedence, while `disconnect` removes only the pointer. `config show|validate`
explains the selected deployment and
`diagnostics collect` creates a redacted support report. Byte
transfer paths belong to the CLI host; ingest, conversion, and backup workflow
paths belong to the Core host. HTTP services default to loopback because they
do not provide built-in authentication or TLS. See
`dev-docs/surfaces/operational-cli.md` for the command map and safety contract.

## PostgreSQL Backend

For large-library work, install the `postgres` extra and follow the PostgreSQL
setup/check/smoke runbook:

```bash
liuxin init --wizard
```

The guided route is suitable when the PostgreSQL database and login role
already exist. Server-level role/database provisioning remains explicit in the
runbook.

```text
dev-docs/databases/postgresql-backend.md
```

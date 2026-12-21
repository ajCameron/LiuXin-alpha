# Install the local Ubuntu package

> **PRE-ALPHA SOFTWARE.** LiuXin-alpha and these bundled providers are unfinished and may change their APIs, database schema, configuration, and stored data between builds. Do not use this package as the sole copy of a library or other important data. Back up the database and files you care about before testing.

The local Debian package is built for **Ubuntu 24.04 amd64**. It includes a private CPython 3.14 runtime and the current LiuXin host, plugin SDK, compression adapters, standard provider set, optional host integrations, and Rust accelerator. It does not include the torrent plugin. Installation does not download Python packages or contact PyPI.

After obtaining the `.deb` artifact, install it with APT from its directory:

```sh
sudo apt install ./liuxin-alpha_0.0.0~alphaYYYYMMDD+REV_amd64.deb
liuxin --help
```

APT resolves the package's system-library dependencies and records ownership so it can be upgraded or removed. User data is not stored in the package tree. Package configuration lives under `/etc/liuxin`; application data follows the selected user configuration and LiuXin's normal data-directory rules. Removing the package leaves `/etc/liuxin` as a conffile and does not erase user databases or imported books.

The package contains all runtime Python dependencies below `/opt/liuxin`, including the runtime declared extras for search, PostgreSQL, S3, encryption, PDF, archives, conversion, plugin installation, compression, and the six standard providers (Gutenberg, Open Library, Google Books, Internet Archive, Wikidata, and calibre). These optional integrations may still need their own external services, credentials, or system utilities when used.

For a new PostgreSQL catalogue, run `liuxin postgres wizard` to create two
reviewable SQL files for server roles/database setup and database-local schema
grants. This wizard does not install or start PostgreSQL, set role passwords,
or apply SQL. It prints Ubuntu/Debian suggestions to install PostgreSQL if
missing, start it if stopped, and check readiness with `pg_isready`. Review and
run the printed `psql` commands with an administrator,
then run `liuxin init --wizard` to initialize LiuXin and check database readiness.

## Build from the development checkouts

On Ubuntu 24.04 amd64 with `dpkg-deb`, CPython 3.14, pip, and the LiuXin sibling checkouts available, run:

```sh
python3 scripts/build_deb.py \
  --python-prefix /path/to/cpython-3.14-runtime \
  --output-dir dist/deb
```

The recipe builds wheels from the current host, SDK, compression, and provider source checkouts, and includes the Rust wheel at `../LiuXin-alpha-rust/dist/`. It downloads third-party Python wheels at build time; the resulting package is self-contained for Python dependencies. Set `LIUXIN_PYTHON_PREFIX` or pass `--rust-wheel` if those inputs are elsewhere. The package's `/usr/share/doc/liuxin-alpha/source-manifest.txt` records source revisions, dirty checkout indicators, wheel hashes, and the Rust artifact hash.

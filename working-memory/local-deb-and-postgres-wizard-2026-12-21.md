# Local Debian package and PostgreSQL wizard — 2026-12-21

Added an experimental Ubuntu 24.04 amd64 Debian bundling recipe at
`scripts/build_deb.py`, its control template, and the pre-alpha install guide at
`docs/apt-install.md`. The package bundles a private CPython runtime and selected
project wheels; build/install has not yet been exercised on the target machine.
The docs explicitly warn that this is pre-alpha and not a backup solution.

Added `liuxin postgres wizard` to interactively generate separate mode-0600
server/database SQL scripts without connecting, setting passwords, or applying
SQL. User setup proceeds with review/manual `psql` execution and then
`liuxin init --wizard`. Added a public-domain starter-library walkthrough and
linked both user-facing guides from the docs indexes.

The focused PostgreSQL CLI test module did not collect in the available Python
3.12 environments: without the sibling SDK it cannot import
`LiuXin_alpha_plugins`; adding the sibling source exposes SDK syntax requiring
Python 3.14. No passing result is claimed. The user is starting installed
package/usage checks separately in `~/2026-12-21-liuxin-test`; record results
after that run rather than assuming the package works.

The `LiuXin_alpha_data` submodule was already dirty and is intentionally excluded
from this change. Keep it separate unless the user requests otherwise.

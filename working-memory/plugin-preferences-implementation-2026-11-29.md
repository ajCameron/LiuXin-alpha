# Central plugin preferences implementation — 2026-11-29

Worktree: `/tmp/liuxin-provider-api-review-20261128`; branch `plugin-preferences`,
based on `plugin-management` (`f876970a`, PR #238 above Provider PR #237).
This branch contains the completed implementation for a PR targeting
`plugin-management`. The original `/mnt/c/dev/LiuXin-alpha` checkout and its
unrelated changes were not modified.
The private Provider handoff ZIP remains ignored and outside wheel inputs.

Implemented the architecture in `dev-docs/plugins/preferences-through-core.md`:

- Core `PluginPreferencesService` and `preferences.*` routes, independent of a
  catalogue, plus neutral scoped/captured SDK clients. Admin authority is required
  remotely; bound scope is API discipline for trusted local plugin code.
- Explicit schema/default inheritance, named profiles, CAS updates/resets, atomic
  general-plugin receipts, source profile pointers with recoverable intents, and
  replay without consulting a changed current schema. Lost indexes/tables fail
  closed. Provider options retain their sole canonical ProviderSources history.
- Application INI atomic replacement, independent-writer conflicts, detached reads,
  batch publication, rollback of failed mutation/reload, and coherent snapshots.
- Live host client injection before factory initialization; captured read-only
  worker contexts; coherent admission checks; recovery settings fingerprints.
- Opt-in legacy mapping/constructor adapter; existing component owners remain
  until reviewed per-plugin migration. Gutenberg exercises the installed contract
  and shared network_timeout inheritance. No new top-level package or Core imports
  from the SDK/standalone format layer.

Validation: 291 combined regressions passed (4 gated cases handled separately),
18 final alias/operation-capture/local-HTTP/Provider checks, 33 final credential/Core/host checks,
4 live PostgreSQL checks, 2 installed-wheel checks,
22 documentation checks; scoped type checks, 36 cold-import budgets, layer direction
and protected cycles passed. Earlier additional Core/application-source and worker
regressions also passed. Three snapshot-count assertions were corrected to exclude
an existing publication-lock SQLite file. PostgreSQL scratch server is stopped.

Useful logs: `/tmp/liuxin-prefs-acceptance-final.log`,
`/tmp/liuxin-prefs-capture-final.log`, `/tmp/liuxin-prefs-secrets-final.log`,
`/tmp/liuxin-prefs-postgres.log`,
`/tmp/liuxin-prefs-installed-final.log`, `/tmp/liuxin-prefs-docs.log`,
`/tmp/liuxin-prefs-types-final.log`, `/tmp/liuxin-prefs-imports-final.log`,
`/tmp/liuxin-prefs-layers-final.log`, `/tmp/liuxin-prefs-cycles-final.log`.
The Python 3.14 test interpreter is `/tmp/liuxin-pr-192-venv/bin/python`;
clean wheels/env are `/tmp/liuxin-management-wheels` and
`/tmp/liuxin-management-installed`. The latest host wheel includes final Core edits.

Remaining separate work: explicit legacy per-plugin file migrations, future plugin
CLI composition, delegated remote credentials, and profile garbage collection.
These are documented boundaries, not implicit migrations or sandbox claims.

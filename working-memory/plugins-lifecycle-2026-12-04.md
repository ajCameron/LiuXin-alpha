# Plugin lifecycle and management follow-up — 2026-12-04

User requested **all** four follow-ups from the plugin review. Active branch:
`plugins-lifecycle-review`, created from `main`. Implementation and verification
are complete. The user has now authorized committing and pushing this work.

## Requirements and evidence to gather

1. Fix the three reproduced defects: operation-local metadata flags and isolated
   shared-instance invocation; failure-safe ZIP replacement; coherent ZIP module
   generations, including failed reload rollback. Cover nested calls, threads,
   interruption, file/configuration failures and real multi-module ZIPs.
2. Define and implement native lifecycle/concurrency guarantees: initialization,
   operation admission, refresh/replacement, partial startup cleanup and shutdown.
   Preserve domain execution ownership and standalone format composition.
3. Connect remaining application plugins to Core preferences, with explicit
   declarations, captured ownership, migration of supported legacy component
   settings and truthful secret handling. The existing optional adapter alone is
   insufficient: the real application composition path must supply the client.
4. Complete structured availability reporting and classify unsupported legacy
   families/interfaces. Update developer docs and executable inventory; retain
   attribution for compatibility code. Do not imply missing families work.

## Completed implementation

All four requested follow-ups are implemented on `plugins-lifecycle-review`.
Review and supported behavior are in
`dev-docs/plugins/lifecycle-review-2026-12-04.md` and
`dev-docs/plugins/lifecycle-and-availability.md`, linked from the plugin index.

The accepted distribution direction is recorded in
`dev-docs/plugins/package-installation.md`: PyPI and local wheels should share
standard installed-package discovery, with a proposed approachable installer.
Plan retirement of the custom ZIP loader after inventorying and migrating its
consumers. Proposed passive inspection, wheels-only installation, pinned artifact
hashes and explicit activation do not imply sandboxing or trust in PyPI code.
No package installer or ZIP removal is implemented in this pass.

- ContextVar metadata switches, serialized shared-instance operation state,
  nested ZIP resource cleanup, worker cancellation after admission.
- Owned/borrowed fleets, partial startup cleanup, reverse retirement, explicit
  shutdown/reopen. Dispatch locks never surround plugin callbacks. Host mutation
  inside a callback is rejected. Replacement cleanup runs after publication and
  outside loader/mutation locks; cleanup failure leaves the replacement active.
- Atomic staged archive upgrade/removal with exception rollback; complete ZIP
  module generation replacement and failed-import restoration. Old generations
  cannot admit operations. Original downloads survive managed-copy removal.
- Core's explicit application host supplies preferences before construction;
  native declarations and metadata-source Option translation; validated one-time
  default-profile legacy adoption through revision-checked commands. Files remain
  intact, literal credentials require review, ISBNDB uses environment references.
- Structured bounded safe discovery/init/shutdown observations and passive legacy
  classifications. Removed device imports replaced by an unavailable declaration.
  Retired api/folder-store/database-trigger historical modules remain importable.

## Validation and caveats

Python: `/tmp/liuxin-pr-192-venv/bin/python` (3.14.10), PYTHONPATH="$PWD/src".
Logs `/tmp/liuxin-plugin-*-20261204*`.

- Broad suite: 682 passed,17 skipped,1 failure from moved dynamic-import baseline
  line (393 ->459), corrected without any new allowance. This included plugin,
  preferences, management, source metadata, file runtime/real HTML conversion,
  local HTTP fixtures and checker tests.13 public-web gates,2 PostgreSQL gates,
  2 installed-wheel gates initially skipped.
- Final focused suite:263 passed (`/tmp/liuxin-plugin-final-20261204-tests.log`).
  Earlier238-test rerun had one teardown error because concurrent wheel build
  created build/ in checkout; stopped build, removed own artifacts, moved build
  to isolated /tmp source copy, then reran successfully.
- Final callback-scope rerun:29 passed, including custom resource-context overrides.
- Final schema-lifetime guard rerun:19 passed; changed class declarations require
  reopening Core, and failed upgrade validation preserves old client schemas.
- Installed-wheel gates:2 passed (`/tmp/liuxin-plugin-installed-final-20261204-tests.log`).
  New host wheel installed offline into /tmp/liuxin-management-installed with
  existing standard external Provider bundle. New tests cover installed lifecycle,
  Core application settings and passive legacy inventory, plus captured workers.
- Wheel verified, new module/JSON members required, no handoff/developer documents.
  Wheel: /tmp/liuxin-plugin-lifecycle-wheels/liuxin_alpha-0.0.0-py3-none-any.whl.
- Layer checker passed:2201 modules,9 reviewed backward edges,29 dynamic imports.
  All36 cold-import budgets pass, no ceiling expansion.
- Scoped Ruff lint and repository format check (609 files) pass; Basedpyright0 errors/warnings
  for new lifecycle,availability,installation,application preference declarations.
- Documentation links/reachability pass with prospective newfiles; diff check clean.

No public web live tests or PostgreSQL live tests enabled. No new upstream code
copied; GPL attribution retained. Plugin Python remains trusted, direct calls need
caller-owned admission, full conversion CWD/stdout lifetime is not made concurrent.
ZIP installation has exception rollback,not a durable crash journal. Old ZIP
shutdown must release captured resources rather than lazily importing replacement
helpers. Application host remains process-scoped. Global legacy metadata settings
retain their old owner; future CLI hosts should receive the same Core client.

Private Provider handoff ZIP remains ignored and absent from wheel/Git changes.
Initial unrelated LiuXin_alpha_data submodule dirtiness is preserved. No subagents.
Windows volume was low on space; all final build/install artifacts live in /tmp.

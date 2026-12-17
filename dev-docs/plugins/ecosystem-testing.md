# Published ecosystem testing

The runner, package inventory, candidate release locks, installed integration
probes and evidence verifier live in
[`LiuXin-alpha-ecosystem-tests`](https://github.com/ajCameron/LiuXin-alpha-ecosystem-tests).
See its [running and release-gate guide](https://github.com/ajCameron/LiuXin-alpha-ecosystem-tests/blob/main/docs/ecosystem-testing.md)
for setup, pinned/latest lanes, test-bundle admission and publication checks.

The host owns its implementation-specific tests and their support code. Its
sdist includes suite sources through `MANIFEST.in`. In installed ecosystem mode,
`LIUXIN_INSTALLED_ECOSYSTEM=1` keeps `tests/conftest.py` from inserting `src` on the
import path or substituting a Clint stub. Ordinary checkout testing is unchanged.

`.github/workflows/ecosystem.yml` is a small caller of the independent repository's
reusable workflow, pinned to a full commit SHA. Update both `uses` and
`ecosystem_ref` together when adopting a new runner/baseline. The host commit is
passed separately as `candidate_ref`, so its proposed package metadata is checked
against the tested release combination without installing checkout code.

When configuring host repository rules, require **Published ecosystem gate**.
That final check has a stable name even when an unrelated change skips the
reusable workflow; a failed scope decision or required ecosystem run fails it.

The initial published baseline is still incomplete. Missing release hashes,
dependency/build locks and test-bundle fixtures prevent a green ecosystem run.
Required-check settings and production publisher enforcement are not configured
by this migration. Harness checks passing does not establish ecosystem readiness.

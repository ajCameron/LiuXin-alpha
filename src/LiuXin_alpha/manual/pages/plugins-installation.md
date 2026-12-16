# Installing and upgrading plugins

Install the host with its `plugin-install` extra to provide the wheel installer.
Choose the same profile or component scope when installing and using a plugin.
Packages are staged before activation, so planning an upgrade does not change
the version currently in use.

## Install a package

Plan an exact public package version, or use a local wheel:

```sh
liuxin plugins packages plan --package 'example-plugin==1.2.0' --json
liuxin plugins packages plan --wheel /path/plugin-1.2.0-py3-none-any.whl --offline --wheelhouse /path/wheels --json
```

Replace the example package and paths with your chosen plugin. The plan includes
dependencies and the revision needed to apply it. Review it before proceeding:

```sh
liuxin plugins packages show-plan PLAN_ID --json
liuxin plugins packages apply PLAN_ID --expected-revision REVISION --command-id install-1 --json
liuxin plugins packages activate GENERATION_ID --expected-revision NEXT_REVISION --command-id activate-1 --json
liuxin plugins packages status --json
```

Use the plan's actual revision for apply and the current revision for activation.
Reuse a command ID only to recover the same operation after an uncertain response.
Start a fresh CLI process or restart the host after activation. Then inspect
`liuxin plugins list`, `liuxin --help` and `liuxin manual list` for contributions.

## Upgrade, roll back or remove

Plan a newer exact version of the same package, then apply and activate it.
Previously running processes retain their captured generation.

To select a retained generation for the next process:

```sh
liuxin plugins packages rollback OLD_GENERATION_ID --expected-revision CURRENT_REVISION --json
```

`liuxin plugins packages plan --remove PACKAGE --json` plans removal; apply and
activate that plan as usual. Configuration and enablement policy are retained.
Dependencies cannot be removed while another installed root still requires them.

If a selected generation cannot start, `liuxin plugins packages status` and the
other package administration commands remain available for recovery. An external
change to the base Python environment can require a new plan before activation.

## Trust and scope

Installing or reading documentation does not run plugin entry points. Invoking
plugin commands runs their Python code with the host process's privileges.
Use packages you trust. A remote Core package operation changes packages on that
server; client-side CLI commands and manual topics need locally installed packages.

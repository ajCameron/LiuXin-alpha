# Managed package generations

The first native installer uses standard wheels and pip, with the existing
`liuxin.providers` contract as its first consumer. It does not introduce a new
execution host. The recommended catalogue and migration of application ZIP
plugins remain separate work.

[Surface extension manifests](surface-extensions.md) are another consumer: the
same wheel generations can provide CLI groups and commands contributed by other
packages. Ordinary wheel dependencies supply the owning group package.

## Storage and dependency policy

Each component scope stores package state and receipts in the existing
`plugins/management.sqlite`, alongside a `plugins/packages` content-addressed
wheel cache and retained `generations/<id>/site-packages` directories. The base
Python environment is immutable to this service. Resolution constrains every
base distribution to its installed version. New wheels may not overwrite base
modules, share top-level modules with another distribution, or install startup
hooks (`.pth`, `sitecustomize`, `usercustomize`). This deliberately conservative
first version does not support shared namespace packages or wheel script/data
installation outside site-packages. Use an externally managed environment for
packages requiring those layouts.

PyPI requests must identify an exact `name==version`; local requests must name a
wheel. Offline resolution accepts a wheelhouse. Plans retain wheel identity,
origin, SHA-256, dependency metadata, base-environment fingerprint, and scope
revision. Pip resolves wheels only; the service inspects metadata without loading
entry points, verifies the dependency closure, and installs cached, hashed wheels
with dependency resolution disabled. Hashes establish artifact identity, not trust
in the publisher. Plugins still execute with the host's privileges.

## Publication and recovery

Plan creation downloads and caches artifacts without selecting code. Applying a
plan creates a complete generation, verifies its installed files, and publishes
it before committing its receipt. Applying requires the plan's scope revision
and unchanged base environment. Activation is a separate command requiring the
current revision. An upgrade replaces a root requirement and keeps the other
roots pinned; removal resolves a generation without that root. Neither changes
Provider configuration or enablement policy.

SQLite serializes publication/selection and stores command receipts in the same
transaction as desired state. Reusing a command ID returns the committed receipt;
changing its payload is rejected. Interrupted staging can leave unused cache or
generation directories, but cannot select an incomplete generation. Generations
are retained, including after removal, so running processes and rollback retain
their files. Automatic garbage collection is intentionally absent.

The first implementation holds the shared management writer transaction during
planning and staging. Other management writes may time out during a long install;
status reads remain available and a timed-out writer can retry its command ID.
Moving network resolution outside that transaction is a concurrency follow-up.

Each process captures the selected generation when its PluginManager first opens
the component scope. Its site-packages path is added directly, without executing
`.pth` files. Selection changes require a process restart. The process never
switches an already captured scope, and rejects combining active generations
from different component scopes. Standalone Provider hosts without a
PluginManager continue to use their externally installed environment.

The fingerprint covers the Python interpreter identity and installed base
distribution versions/module inventory; it does not hash every base package byte.
Base deployments must not silently replace code while retaining its version.
Local `plugins packages` commands deliberately do not bootstrap selected code,
so operators can inspect and repair a scope whose generation cannot start.

Rollback explicitly selects an earlier retained generation; it also requires a
compatible base environment and takes effect on restart. This is deployment
rollback, not a promise that queued jobs retain their previous code after restart.
Changing the base environment requires replanning; restoring its matching state
is necessary before an old generation can be selected.

The store and wheel cache belong to the trusted local user. This is not a defence
against another process running as that user and modifying the store. Core routes
require admin authority; wheel and wheelhouse paths refer to the Core host.

## Commands

Install the host with its `plugin-install` extra to supply pip and packaging.
The initial interface is explicit and intended for administrators:

```sh
liuxin plugins packages plan --package 'example-provider==1.2.0' --json
# Or a private/offline wheel, resolving dependencies from a local wheelhouse:
liuxin plugins packages plan --wheel /path/provider-1.2.0-py3-none-any.whl --offline --wheelhouse /path/wheels --json
liuxin plugins packages show-plan PLAN_ID --json
liuxin plugins packages apply PLAN_ID --expected-revision 0 --command-id install-1 --json
liuxin plugins packages activate GENERATION_ID --expected-revision 1 --command-id activate-1 --json
liuxin plugins packages status --json
```

Use the plan's actual revision for apply and the resulting revision for activate.
Restart the host, then configure/open the Provider through its existing contract.
To upgrade, plan the same distribution at its new exact version and repeat apply
and activation. `plan --remove NAME` stages removal through the same workflow.
`rollback OLD_GENERATION_ID --expected-revision CURRENT_REVISION` selects retained
code for the next restart. Configuration and enablement survive all these actions.
Reuse command IDs after uncertain responses; changed input needs a new ID.

Core equivalents are `plugins.packages.status`, `plugins.packages.plan.get`,
`plugins.packages.plan`, `plugins.packages.apply`, `plugins.packages.activate`, and
`plugins.packages.rollback`. Plan payloads accept exactly one of `package`, `wheel`
or `remove`, with optional `offline` and `wheelhouse`. Apply takes `plan_id`;
selection takes `generation_id`; both require `expected_revision`. Mutation
receipts are available through `commands.outcome`. All routes require remote admin
authority. Writer contention may require retrying with the same command ID.

See [pip installation reports](https://pip.pypa.io/en/stable/reference/installation-report/),
[hash checking](https://pip.pypa.io/en/stable/topics/secure-installs/), and the
[wheel specification](https://packaging.python.org/en/latest/specifications/binary-distribution-format/).

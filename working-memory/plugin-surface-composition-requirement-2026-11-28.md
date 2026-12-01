# Plugin surface composition requirement

Recorded **2026-11-28**, at the user's explicit request.

External plugins need a supported composition mechanism for extending application
surfaces, especially installing CLI commands into the main command-line surface.
The host should own discovery/registration and supply the selected application
context; plugins should not monkey-patch parsers or import internal CLI assembly.

Define a public contribution contract covering command namespaces, help and
argument registration, command-name collisions, compatibility/capability checks,
enabled/disabled state, startup cost and failure isolation. Importing a plugin or
asking for help should not start its network clients or long-lived resources.
Execution should receive scoped preferences, deployment/Core selection, logging,
output conventions, authorization and job facilities through explicit context.

Keep the contract extensible to other surfaces while implementing CLI composition
first. Distinguish passive contribution declarations from resource startup and
command execution. Prefer explicit configured contributions initially; assess
existing plugin mechanisms before introducing another discovery system.

Coordinate with the plugin preference API requirement. This is a generic design
follow-up only, with no private plugin code or implementation details included.

# Plugin preference API requirement

Recorded **2026-11-28**, at the user's explicit request.

External plugins need a supported way to read and update their preferences,
including named settings profiles which users can switch. This is a generic host
requirement; no external plugin implementation or private design belongs here.

Existing application Preferences, component Config/JSONConfig and legacy plugin
customization provide persistence, but are not a single documented, namespaced
external-plugin preference contract. In particular, the legacy plugin config
singleton captures a process-level component directory. Consult the current
configuration ownership work before adding another settings store.

The public contract should cover plugin-instance namespaces; profile/deployment
scope; validated get/set/update/reset and declared defaults; durable atomic
updates; revisions/concurrent writers; secret references and redacted diagnostics;
and explicit settings capture/refresh behavior for background workers. Switching
a profile must not silently redirect an existing job's configuration or files.
Plugins should receive a scoped interface through composition rather than import
global configuration singletons or directly rewrite host preference files.

This note requests design and integration follow-up only. It implements no host
API and does not authorize copying private plugin material into this repository.

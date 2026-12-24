# Guided folder import

The connected text/windowed consoles now accept `import folder [path]`,
`ingest folder [path]`, or `import-folder [path]`. A numbered wizard offers:

- Register recognised ebook files in place, recursively, without following symlinks.
- Register in place and retain verified managed copies in an existing writable
  active store or a new local store. New stores require a new/empty directory;
  source/destination trees cannot overlap.
- Preview candidate counts and sizes without registering files/stores or copying.

The wizard separately offers immediate metadata streaming, a review plan, or only
file registration. Final confirmation defaults to No. Metadata uses the source
store's unattached inventory, including previous registrations, and does not start
after scan/copy errors. Original bytes are never moved or removed. Successful
partial work remains recorded. Repeat copies reverify/reuse existing healthy
active replicas, preserving Asset identity across source and managed locations.

The console normally runs without a live StorageManager. Destination selection
therefore reads persisted Store configurations; the worker checks live writability
and availability before registration. This keeps the default text/windowed entry
usable without requiring a special startup flag.

Implementation uses `ingest.disk.start` with optional `folder_options`, preserving
the old disk command. `ingest/folder.py` owns destination validation/copy policy;
native disk registration provides counts-only preview and registered-file events.
The terminal command owns prompts and calls the existing metadata command.

Numbered prompts display defaults without seeding editable text: the windowed
prompt otherwise appends a typed choice to the default (typing 2 after 1 gives 12).

Version bumped to 0.9.0 per the standing interface-change rebuild request.
The final build log is `/tmp/liuxin-0.9.0-build-final.log`; intended artifact is
`dist/deb/liuxin-alpha_0.9.0_amd64.deb`. No installation or commit requested.

Initial focused tests: 16 passed. Broader disk/terminal/CLI regression run:
118 passed, one APSW variant deselected (the installed APSW is unsuitable for that
existing test). Additional destination-menu/default-input and Core API tests and
real source/package PTY checks are recorded in the following validation update.

## Validation update

- Final wizard tests: 12 passed, including configured-store selection without a
  live StorageManager and unseeded numbered prompts.
- Core API regressions: 16 passed with loopback sockets enabled; two APSW cases
  deselected. Their first sandboxed attempt was blocked from opening RPC listeners.
- Source real-PTY smoke passed windowed import of a generated EPUB, managed-copy
  verification and metadata ingestion. The same catalogue passed plain-text
  preview and repeat-copy reuse. Navigation, help, resize and double-Escape also
  passed. Artifacts: `/tmp/liuxin-0.9.0-windowed-z3tqhgou`.
- Targeted Ruff check/format and `git diff --check` pass.

The first package build predates the final menu fixes and must not be treated as
the completed artifact; the final rebuild replaces it at the same version/path.

## Completed artifact

Final Debian package: `dist/deb/liuxin-alpha_0.9.0_amd64.deb` (amd64, version 0.9.0).
SHA-256: `e5c18d5dcd49bdbb90f13dd90c7c391a85db7c8d956660debd3d7e0c76ab29f5`.

The extracted package's bundled runtime passes the same real-PTY wizard/copy/
metadata workflow, followed by plain-text preview and repeat-copy reuse.
Artifacts: `/tmp/liuxin-0.9.0-windowed-rvrmozdg`; log:
`/tmp/liuxin-0.9-package-pty.log`. All nine changed/new Python modules in the
package compare byte-for-byte with the final source. The package is built and
tested, not installed. No commit or push was performed for this change.

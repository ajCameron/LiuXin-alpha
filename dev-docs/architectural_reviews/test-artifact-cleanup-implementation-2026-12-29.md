# Test-artifact cleanup implementation — 2026-12-29

The common implementation is in [LiuXin-testing](https://github.com/ajCameron/LiuXin-testing/blob/16af19d3514fa6bf4826200d1c326a512edb267a/README.md).
Its [developer documentation](https://github.com/ajCameron/LiuXin-testing/blob/16af19d3514fa6bf4826200d1c326a512edb267a/dev-docs/README.md) describes
ownership, supervision, recovery, budgets, target adapters, installation and
troubleshooting. [Audit resolution and limits](https://github.com/ajCameron/LiuXin-testing/blob/16af19d3514fa6bf4826200d1c326a512edb267a/dev-docs/audit-resolution.md)
map every TA-01–TA-09 finding to its repair and acceptance evidence.

Changes span all nine audited repositories plus the new helper: explicit pytest
integration in 119 configurations; default scratch deletion on success/failure;
verified cleanup failures; guarded workers; conservative registered recovery;
repair of the unsafe cache cleaner and torrent finalizers; recoverable PostgreSQL
allocations; and additive shared RTF/EPUB-container contracts retaining originals.

Local setup in a test interpreter:

```sh
python -m pip install -e '../LiuXin-testing[pytest]'
python -m liuxin_testing run -- python -m pytest
python -m liuxin_testing inventory
python -m liuxin_testing recover
```

Use `--liuxin-retain-scratch` only for an explicit 24-hour diagnostic lease. Default
budgets are 10 GiB/run, 20 GiB managed scratch total and a 10 GiB free-space floor,
including the WSL backing volume. A stopped VM cannot execute finalizers; the
contract is safe recovery after restart. Caller report/release paths are preserved.

Validation covers Linux and native Windows failure lifecycles, targeted suites in
every repository, actual ecosystem build/install isolation, and 17 PostgreSQL host
tests against a disposable UTF-8 cluster. The portable [evidence record](evidence/test-artifact-cleanup-implementation-2026-12-29.json)
contains final log summaries and hashes. Detailed logs and reproducible probes are
in `working-memory/test-results/test-cleanup-implementation-20261229/`.

No commits, pushes or publication were performed. Existing dirty work and parked
terminal-UI work were preserved. Test-only installs used `.venv`, the new isolated
`.venv-cleanup` Python 3.14 environment, and the existing native Windows test venv;
there was no system-wide install. Those environments are intentional retained
validation tools, not disposable test payloads.

CI rollout needs a committed/pushed helper SHA in `LIUXIN_TESTING_REF` and normal
adoption of the revised reusable ecosystem workflow. macOS and full application/
native-engine/long-soak suites were not run. The two reviewed legacy scratch trees
(23,552,030 bytes) remain intact because protected WSL session services prevented
a complete cross-OS ownership check. Their manifests and Windows checks are saved;
no global pytest or mixed dist/target directories were purged.

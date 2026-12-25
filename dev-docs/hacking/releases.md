# Publishing releases

Status: release workflow added **2026-12-15**; nothing published yet.

`.github/workflows/release.yml` publishes the `liuxin-alpha` distribution. It
mirrors the plugin SDK's release workflow (`LiuXin-alpha-plugins`,
`docs/releases.md`). LiuXin-alpha is an alpha: its README opens with
"DO NOT USE IN PROD", and the release checks refuse a build that loses that
warning or the Pre-Alpha classifier.

## TestPyPI first

A run publishes to TestPyPI by default and stops there. PyPI, production
verification and the GitHub release run only when a maintainer dispatches with
`target=pypi`, and then only after the same files have passed on TestPyPI and
the `pypi` environment has been approved. Production publication is not yet
planned; nobody should install from TestPyPI as a primary source.

## The plugin SDK goes first

The host requires `liuxin-alpha-plugins>=0.2.0,<0.3`. Before anything else, a
run checks that the target index already serves an SDK release in that range,
and the installed-wheel test runs against that published SDK. Release the SDK
to an index before releasing the host to it.

## One-time setup

On TestPyPI (and later PyPI), the account owner adds a trusted publisher for
the project `liuxin-alpha` (a pending publisher until the first upload):

| Setting | Value |
| --- | --- |
| Owner | `ajCameron` |
| Repository | `LiuXin-alpha` |
| Workflow | `release.yml` |
| Environment | `testpypi` (or `pypi`) |

In the GitHub repository settings, create the environments `testpypi` and
`pypi`, allow deployments only from `v*` tags, and require a maintainer's
approval for `pypi`.

## Publishing

1. Set `version` in `pyproject.toml` and merge to `main`. A `target=pypi` run
   needs a final version such as `0.1.0`. A TestPyPI run also accepts `a`, `b`
   and `rc` pre-releases such as `0.1.0a1`. Index filenames can never be
   reused, so a changed build always needs a new version.
2. Tag the merge commit on `main` with the matching annotated tag, for example
   `v0.1.0`, and push it. Never move a release tag.
3. Dispatch the workflow on the tag:

   ```sh
   gh workflow run release.yml --repo ajCameron/LiuXin-alpha --ref v0.1.0
   ```

   For production, add `-f target=pypi`.

The run then:

1. checks the dispatch, tag, version and target, and that the tag commit is on
   `main` (`scripts/release_checks.py guard`);
2. checks the SDK is on the target index (`release_checks.py dependencies`);
3. reruns every merge check from `tests-on-push.yml` on the tag;
4. builds the sdist and the wheel from it, runs `twine check --strict`, checks
   wheel and sdist against each other (`release_checks.py artifacts`), records
   their hashes, and runs `scripts/verify_wheel_install.py` against the
   published SDK;
5. uploads to TestPyPI, refusing if the index already holds different files for
   the version, then downloads the files back, checks their hashes and runs the
   installed-wheel test on the downloaded wheel;
6. for `target=pypi` only, repeats step 5 on PyPI and creates a GitHub
   pre-release with the files, `SHA256SUMS` and `release.json`.

A failed run can be dispatched again on the same tag: uploads skip files that
already exist with the recorded hashes.

## Known issue: the top-level `past` package

The wheel ships a small top-level `past` compatibility shim (see
[packaging](packaging.md)). The widely used `future` distribution also installs
a top-level `past`, so installing both into one environment overwrites one with
the other. That is tolerable for TestPyPI rehearsals; move the shim under
`LiuXin_alpha` before a production release.

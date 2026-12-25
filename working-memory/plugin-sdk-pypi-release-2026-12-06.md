# Plugin SDK TestPyPI release — 2026-12-06

Subsequent development renamed the SDK imports for unreleased 0.2.0; see
[the namespace handoff](plugin-sdk-namespace-rename-2026-12-06.md). This note records
the historical 0.1.0 publication. Its production publication deferral still applies.

## Current decision

The maintainer explicitly deferred production PyPI publication on 2026-12-06:
the SDK is too early in development for the main index. This supersedes the
original authorization to complete a production release. **Do not repair the
production publisher, rerun its failed jobs, approve production deployment, or
switch consumer setup to normal PyPI without a new explicit maintainer decision.**
No production upload occurred. The existing release run is completed, not waiting
or running. TestPyPI 0.1.0 is the current publication endpoint:
https://test.pypi.org/project/liuxin-alpha-plugins/0.1.0/ .

## Implementation and documentation

- SDK implementation commit: `53a153d8c2b2d8556787532799b37a0a3bfc2a1b`, tagged
  `v0.1.0` on `ajCameron/LiuXin-alpha-plugins`. The runtime source tree is identical
  to extraction commit `19e405b509567fbdbd55cfc7e163567d5afb1275`.
- README, authoring/release guides and changelog prominently identify the SDK as
  **pre-alpha**, unsuitable for production or irreplaceable data. Package metadata
  uses `Development Status :: 2 - Pre-Alpha`. Version remains `0.1.0`, Python
  >=3.14, no runtime dependencies. Public contracts stay compatible within 0.1.x;
  breaking changes require 0.2.0 and migration notes.
- Artifact checks validate metadata, warnings, typing marker, licenses and matching
  wheel/sdist source bytes. Reusable CI builds the wheel from the sdist, then runs
  the complete test suite against an installed wheel outside the checkout.
- The manual tag-only release workflow validates identity, retains one artifact
  bundle, uploads to TestPyPI, verifies downloads and installation, then requires
  protected production approval. Only publisher jobs have OIDC permission.
  Conflicting index hashes stop retries. No GitHub release was created.
- SDK documentation follow-up `dbb437a` is pushed to `main`: local installation
  remains the development route, isolated TestPyPI evaluation is documented, and
  production publication is explicitly deferred. The tag and uploaded artifacts
  are unchanged. The full production runbook remains for a future decision.
- Application README and `dev-docs/plugins/sdk-extraction.md` state the same policy.
  Normal setup still builds the sibling SDK wheel. The existing CI pin remains
  at the extraction commit; there are no runtime or dependency changes.

## Verification and release history

SDK CI passed:
https://github.com/ajCameron/LiuXin-alpha-plugins/actions/runs/47680758082 .
Release workflow:
https://github.com/ajCameron/LiuXin-alpha-plugins/actions/runs/47682272467 .

The first TestPyPI token exchange failed with `invalid-publisher`. The maintainer
corrected its saved row, and retrying failed jobs uploaded both artifacts.
Immediate verification encountered cached 404s; a further verification retry
passed. Production token exchange then failed with the same publisher mismatch
before uploading anything. The maintainer subsequently chose to leave production
PyPI alone. The workflow's overall failure reflects that rejected production
exchange, not a failed SDK test. No further retries are authorized.

- TestPyPI downloads match the retained release manifest and source commit.
- **154 SDK tests passed** against downloaded TestPyPI artifacts, including 26
  release regressions. Strict Twine, Ruff, Basedpyright, actionlint and all 31
  SDK module independence checks passed during release preparation.
- **8 installed application compatibility tests passed** against the TestPyPI wheel.
- All four independent provider factories, passive discovery and the CLI example
  schema/handler passed in a fresh environment with no application installed.
- TestPyPI metadata has the expected version, Python requirement and classifier;
  all four project links return HTTP 200. The live HTML page served an automated
  client challenge locally. Its API-supplied description was rendered with
  `readme_renderer[md]` and the prominent bold warning was verified.
- The documentation follow-up retains rendered warnings in all four SDK documents;
  **16 application documentation-link tests passed**.

Authoritative published SHA-256 values:

- Wheel: `1b8ddd20e851b561b74190c4d685f4e8d753ede11ed89e078ac5278193851a6b`
- Sdist: `0d31f815bd768a2a98dd958c129dcf423de0cfaabea38e6cd0ba73f1d61c46a5`

Persistent ignored evidence lives under `.tmp/plugin-sdk-pypi-release-2026-12-06/`.
The `publication/` subdirectory contains the exact bundle, release record and
upload/verification/host/provider logs; `publication/testpypi/` contains API
metadata, rendered description and downloaded distributions. Earlier local and
normal-CI builds have different archive hashes and are not the published bundle.
The prepared post-production host patch was discarded because the decision changed.

The existing Python 3.12 checkout environment, dirty data submodule and six
application stashes were preserved. A separate docstring-formatting edit in the
sibling SDK's `src/liuxin_alpha_plugins/availability.py` appeared during this work
and was preserved. Temporary Python 3.14 environments supplied
validation. No subagents were used.

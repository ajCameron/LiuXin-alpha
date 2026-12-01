# Standard Providers implementation and verification

Date: 2026-11-29. Branch: `provider-api-review`. Implementation base:
`668677c67fa35d567b09b18ec7522dfa0cc4caa9`. This records the implementation pass
and its tests; it is not an independent review of the complete repository.

## Delivered boundary

The host now contributes native file/sidecar and OPDS providers. Independent
distributions supply Open Library, Google Books, Internet Archive, Wikidata and
read-only calibre, alongside the existing Gutenberg distribution. A standard
metapackage installs the six external contributions without activating them.
Factories remain explicit, scoped and independently installable.

Managed configurations retain immutable revisions, resolve credentials from
environment references in each worker, and retain separately identified local
snapshots. Core exposes durable refresh and create-only acquisition commands
through its existing command identity, outbox, executor and recovery contracts.
Acquisition closes the source before publishing, verifies supported advertised
digests and size, and issues a receipt after a version-pinned Store read-back.
Ambiguous or changed source/destination evidence requires review. Metadata
assertions do not create canonical records or native custom columns implicitly.

The [architecture and usage guide](standard-providers.md) describes configuration,
provider-specific behavior, recovery phases and live-test gates. Package READMEs
document individual installation and configuration. The private provider handoff
remains ignored and is absent from distribution inputs; this delivery copies no
implementation from it or the upstream calibre archive.

## Findings corrected during implementation

- Calibre/sidecar readers need a meaningful stream basename rather than an
  integer file descriptor. A named stream adapter supplies it without relaxing
  confined opening. Database snapshots preserve source hashes/mtime in tests,
  reject active journals and unsupported schemas, and retain custom assertions.
- Internet Archive pagination uses fixed-size upstream pages and a local offset
  within each page, so changing the public page size does not shift page origins.
- Open Library's live work response can contain prose in a legacy `works` field.
  Only edition `/works/OL…W` references form work relations; work prose remains a
  source assertion. The observed shape has an offline regression fixture.
- The Core submission wrapper must preserve an endpoint's existing capability
  check while requiring the durable ledger. Provider commands remain unavailable
  when managed sources have not been configured.
- Refresh writes its receipt before activation. Recovery completes a lost
  activation without rebuilding; replaying an older completed operation cannot
  reactivate it over a newer snapshot.
- OPDS rechecks advertisements before opening bytes, rejects revoked links and
  mixed purchase/borrowing acquisition relations, and rejects fabricated snapshot
  IDs on live continuations.
- HTTP filling reads can hide a slow trickle from cancellation checks. Metadata
  and asset readers now use available chunks through `HTTPResponse.read1`,
  including Gutenberg. A loopback test waits for the first byte to be consumed
  before sending the next; a deterministic clock test enforces the metadata
  elapsed deadline even while bytes keep arriving.

## Completed validation

Python 3.14.10 on Linux. These selections overlap; their totals must not be added.
Public live services are excluded from ordinary tests.

| Selection | Result | Evidence |
| --- | --- | --- |
| Providers, plugin host, Core provider/service contracts, command recovery including real subprocess exits, workflow delivery and HTTP authority | 253 passed, 3 expected gated skips | `/tmp/liuxin-standard-final-regressions.log` |
| Final HTTP/remote/OPDS/acquisition and process-death rerun after the chunked-read correction | 61 passed | `/tmp/liuxin-standard-streaming-final.log` |
| Isolated installed-wheel probe, all eight contributions and nine configured instances | 1 passed; network forbidden | `/tmp/liuxin-standard-installed-final.log` |
| Gutenberg independent suite against rebuilt installed wheels | 72 passed, 1 live gate skipped | `/tmp/liuxin-standard-gutenberg-installed.log` |
| Gated 100,000-record source index | 1 passed; peak allocation under 32 MiB, indexed identifier-query assertions | `/tmp/liuxin-provider-scale.log` |
| Full provider refresh/acquisition path on isolated PostgreSQL 16 | 1 passed; server stopped afterwards | `/tmp/liuxin-provider-pg-test.log`, `/tmp/liuxin-provider-pg-stop.log` |
| Scoped mypy, including new host, native adapters, external packages and Core provider owners | 43 source files passed | `/tmp/liuxin-standard-types.log` |
| Same scope, basedpyright | 0 errors/warnings | `/tmp/liuxin-standard-scoped-pyright.log` |
| Layer direction | 2,143 modules passed; 9 reviewed backward edges | `/tmp/liuxin-standard-layers-final.log` |
| Cold imports | All 35 existing budgets passed | `/tmp/liuxin-standard-imports-final.log` |
| Documentation links, tracked targets, navigation and public boundaries | 22 passed | `/tmp/liuxin-standard-doc-links-final.log` |

The three gates in the main selection are installed wheels, 100k scale and public
live service access. The first two were exercised separately as shown above.
Ruff lint/format checks and `git diff --check` also passed on the changed scope.
One existing `codecs.open` deprecation warning arises in the ISO639 reader.

The Open Library installed-wheel live probe passed with three GET requests and
99 metadata claims for `OL66554W`. It downloaded no asset. This is metadata
retrieval evidence, not a live file-acquisition success. The report is retained
at `/tmp/liuxin-standard-live-openlibrary/final-result.log`.

Whole-Core type checks were compared with an untouched archive of the base
commit: mypy reports the same 38 errors in 11 existing files; basedpyright reports
the same 26 Core errors. Error messages were compared independently of shifted
line numbers. No new Core error remains, but this is not a claim that the broader
Core tree has a clean type-check result under those invocations.

## Verification limits and retained behavior

- Native Windows handle confinement has not been executed on Windows. Linux
  confinement, symlink rejection and observable source mutation were exercised.
- Google Books, Internet Archive, Wikidata and OPDS have deterministic adapter
  coverage and opt-in live probes. Their public live probes were not run in this
  delivery; no Google key or OPDS test feed was supplied.
- Calibre needs a quiescent export/closed library. Copy-and-identity checks detect
  observable changes; they do not implement a filesystem snapshot or live-sync
  service. OPF-only mode is explicit and never a corrupt-database fallback.
- The 100k measurement covers the generic incremental index, not a 100k calibre
  library with real ebook extraction or every remote provider's throughput.
- Snapshot and configuration retention has no automatic garbage collector.
  Process death can leave backend staging files for explicit Storage maintenance.
- No package has been published to a public index. Build and install the host and
  plugin wheels from the same checkout during this pre-release phase.

These are documented operational boundaries, not silent compatibility fallbacks.
The implementation is ready for review and controlled use within them.

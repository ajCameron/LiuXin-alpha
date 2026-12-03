# Metadata enrichment service

Design note recorded **2026-12-03**.
Status: **proposed; not implemented by this note**. Operation names below are
illustrative, not registered endpoints or a frozen public contract.

## Purpose

Provide one coherent operation to improve a book's metadata using configured
Providers. The service gathers source claims, identifies plausible matches and
produces an explainable, reviewable proposal. Applying selected changes is a
separate, explicit operation through the existing metadata API.

The [Provider API](README.md) already exposes source-specific search, identifier
lookup, record retrieval and asset advertisements. Those capabilities do not
themselves choose between sources, reconcile conflicting fields or distinguish
an edition's publication date from a Work's original publication date. A shared
service gives CLI, GUI and automation callers the same workflow and decisions.

Calibre's [metadata download workflow](https://manual.calibre-ebook.com/metadata.html)
provides useful inspiration: candidate selection, cover selection and bulk
operations. This proposal is a step toward that functionality, not evidence of
calibre parity. LiuXin's native Work, Expression, Manifestation and Item model
remains the destination model.

## Ownership

| Owner | Responsibility |
| --- | --- |
| Core | Named operations, authority, orchestration, operation identity and results |
| `metadata` | Neutral request/proposal models, matching, ranking, field reconciliation and policy |
| Providers | Source-specific interpretation, foreign records, claims, references and asset access |
| Existing jobs infrastructure | Long-running source queries, bounded worker execution, progress and cancellation |
| Existing metadata API and Catalog | Validated canonical writes, revision checks, domain transactions and cache reconciliation |
| Storage and acquisition workflow | Cover bytes, verified local identity and durable publication |

Use the existing packages; do not introduce another top-level module. Providers
remain independent of canonical metadata writes. Core coordinates domain owners
without becoming a second implementation of metadata rules. Cache maintenance
follows the existing metadata write path; enrichment must not write raw SQL or
patch cache internals.

Review and adapt the existing
[metadata source machinery](../metadata/metadata-web-sources.md), particularly
[`identify.py`](../../src/LiuXin_alpha/metadata/web_sources/identify.py) and
[`covers.py`](../../src/LiuXin_alpha/metadata/web_sources/covers.py), before adding
another identification, merge/rank or cover-selection engine. Keep compatibility
translation at an adapter boundary and preserve applicable licence notices and
attribution for reused code. Legacy result objects must not become the native
proposal contract by accident.

```mermaid
flowchart TD
    Client[CLI, GUI or automation] --> Core[Core enrichment operations]
    Core --> Jobs[Existing jobs]
    Jobs --> Providers[Configured Providers]
    Providers --> Evidence[Captured source claims]
    Evidence --> Proposal[Metadata matching and proposal]
    Proposal --> Review[Review or explicit policy]
    Review --> Apply[Core apply operation]
    Apply --> Metadata[Metadata API and Catalog]
    Apply --> Storage[Storage cover acquisition]
```

## Lookup and proposal

1. Capture the target catalogue, entity levels and revisions, existing metadata,
   requested fields and selected Provider instances. Explicit search criteria
   may also produce candidates without a preselected canonical target; applying
   them requires a target and a captured edit baseline.
2. Capture effective settings through the
   [Core preferences API](../plugins/preferences-through-core.md), including
   source/profile identities, configuration revisions, source priorities and
   policy such as filling empty fields or preserving curated values. Workers
   receive captured settings and secret references, not global preference imports
   or credential values in proposals.
3. Query suitable sources using identifiers, title and authors, then hydrate
   useful search summaries into source records. Bound source count, concurrency,
   results, retries and deadlines; respect adapter concurrency and rate limits.
   Network work must run outside Core's request-handler lock. Publish progress
   and per-source outcomes so partial failures do not discard useful evidence.
4. Match and rank candidates using explainable evidence: identifier agreement,
   title, author, language and publication context. A title or ISBN match is
   evidence, not permission to merge canonical entities. Preserve distinctions
   between Works, editions and translations, including conflicting identifiers.
5. Build a field-level diff retaining current values, proposed values, destination
   entity/field, source references, available source revisions, rationale,
   conflicts and alternatives. Retain original source assertions alongside any
   normalized values. Source preference can guide a recommendation without
   deleting competing claims. Distinguish corroboration from copied claims that
   may share one upstream source.

For example, a proposal might contain:

| Field | Current → candidate | Reason or review issue |
| --- | --- | --- |
| Manifestation publisher | Empty → Example Press | Selected source record agrees on ISBN |
| Expression language | English → English | Supporting evidence; no write needed |
| Publication date | 1813 → 2003 | Possible edition date versus Work date; resolve destination before applying |
| Cover | Existing image → two candidates | Show source, available dimensions and acquisition requirements |

These are illustrative values, not assertions about a particular Provider's
response. Unknown dates, dimensions or source revisions remain unknown. A cover
advertisement is not a verified or retained local file.

## Public operations and application

Proposed operation names:

| Operation | Intended behaviour |
| --- | --- |
| `metadata.enrichment.start` | Validate one target or explicit search criteria, accept work and return an operation ID promptly |
| `metadata.enrichment.get` | Return bounded progress, source outcomes, candidate evidence and the retained proposal |
| `metadata.enrichment.cancel` | Request cooperative cancellation and report the resulting state |
| `metadata.enrichment.apply` | Apply an explicit selection against captured target revisions, with a recoverable command identity |

Read, start, cancel, apply and acquire operations must have explicit authority
requirements with equivalent local and remote behaviour. Source configuration
must not become a caller-controlled import path or unrestricted download URL.
Cancellation cannot promise to interrupt an arbitrary blocking synchronous
Provider call; adapters still need bounded I/O and resource cleanup.

Application uses the existing [native metadata operations](../core/native-metadata.md).
Validate selected fields and destination entity levels, recheck their captured
revisions at the write boundary and reject stale proposals for review. A later
edit must not be silently overwritten. Record the applied selection and its
provenance in the durable outcome, with normal metadata/cache reconciliation.

Cover selection uses the existing
[recoverable acquisition workflow](standard-providers.md). Re-resolve the selected
asset and check available revision/digest evidence before publication. Acquiring
bytes and attaching metadata cross ownership boundaries; the service must define
their ordering, receipts and recovery explicitly. Do not imply that both effects
form one atomic database transaction.

## Recovery and bulk work

Reuse [Core command identities and recovery](../core/recovery-operations.md) and
existing job records rather than inventing a second journal framework. Retain
captured settings, source outcomes, proposals and selected apply inputs so an
operation remains inspectable after restart. A retried completed apply returns
its recorded outcome; an uncertain outcome needs reconciliation before another
write. Cancellation after a committed effect does not undo that effect.

Capturing configuration or a source revision does not freeze a remote service.
Retries must distinguish retained evidence from a fresh lookup and surface
changed or unverifiable source identity. Proposal schema/version, bounded
retention and expiry, revision coverage for relationships, and recovery across
metadata/cover publication need concrete contracts before implementation.

Bulk enrichment should compose the same per-book operations with shared source
limits, per-book outcomes and a review queue. Automation is explicit policy, for
example filling missing language only when identity and edition checks pass.
Ambiguity and conflicts still require review. Bulk mode must not quietly enable
broad replacement of curated metadata.

## First implementation milestone

Start with single-book lookup, explainable candidate ranking, field-level
proposals and revision-checked application. Establish the native contracts and
adapt useful existing matching code first. Cover selection/acquisition and bulk
automation follow once the metadata path has recovery evidence.

Tests should cover edition and translation ambiguity, conflicting identifiers,
partial source failures, deterministic ranking, provenance, stale target
revisions, captured settings, source changes, bounded execution and cancellation.
Exercise command replay and process death around durable effects, plus local and
remote permission parity. Default tests should use deterministic local fixtures;
public-network probes remain explicitly gated. No live-source compatibility or
parity claim follows from this design note alone.

## Open questions from review (2026-12-03)

- **Existing routes.** Core already has `metadata.identify.start` and
  `metadata.covers.start`, which run the calibre-derived web sources as managed
  jobs, and the generic `jobs.get`, `jobs.list`, `jobs.cancel` and `jobs.result`.
  - `metadata.enrichment.get` and `metadata.enrichment.cancel` would duplicate the
    jobs routes. `metadata.enrichment.start`, the jobs routes and
    `metadata.enrichment.apply` would follow the existing pattern, as
    `providers.acquire.start` and `metadata.identify.start` do.
  - The note should say whether enrichment replaces `metadata.identify.start`
    and `metadata.covers.start`.
- **Two source systems.** Google Books, Open Library, Internet Archive and
  Wikidata exist both as legacy web sources (`metadata/web_sources/`) and as
  Providers. Enrichment should consume one contract. One option is to wrap the
  remaining legacy sources (Amazon, ISBNdb and others) as Providers and retire
  the duplicates.
- **Proposal lifetime.** Where a proposal lives between lookup and apply is
  open. Keeping it in the job result, with an expiry, and having apply take the
  job ID and a proposal version would reuse job records as this note intends.
- **Layering.** `metadata` may import `providers` but not `catalog` or `caches`
  (`scripts/check_layer_direction.py`). Core therefore passes current values and
  revisions in and receives a neutral proposal, as the ownership table implies.

Return to [Providers](README.md) or [Core](../core/README.md).

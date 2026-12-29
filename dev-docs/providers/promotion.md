# Promoting a Provider record into a Work

Implemented **2026-12-03**. This is the first step from "a source says" to
"the catalogue holds": one record becomes a new Work and its first Expression.
No files, Manifestations or Items are created yet.

## Using it

Two Core operations, both naming a record by its exact reference:

```python
ref = {"provider_id": "gutenberg", "kind": "ebook", "external_id": "84"}

plan = core.query("providers.promote.preview", {"ref": ref})
# plan["outcome"] is "new" (nothing promoted yet) or "existing"
# plan["authors"], plan["language"], plan["flags"], plan["not_stored"] say what would happen

done = core.command(
    "providers.promote", {"ref": ref, "expected_revision": plan["revision"]}
)
# done["outcome"] is "created" or "existing"; done["work_id"], done["expression_id"]
```

| Operation | Kind | Remote authority | Writes |
|---|---|---|---|
| `providers.promote.preview` | query | `read` + `execute` | nothing |
| `providers.promote` | command | `write` + `execute` | Work, Expression, credits, comments, links |

`execute` is required because both read the source. `expected_revision` is
optional; when given, a record whose revision differs is refused with
`provider_record_changed`, so what was previewed is what is written.

## What a record becomes

`metadata.providers.promotion.propose_work` chooses, without a catalogue:

| Record says | Becomes |
|---|---|
| first non-blank `title` | the Work's title |
| `author` claims, in order, repeats dropped | author credits, first author first |
| `language` claims | the Expression's language: the first one that is seeded |
| first `description` | the Work's comments |
| everything else | listed in `not_stored` |

`not_stored` lists, as `field: detail` lines: other claims (subjects, dates,
publishers, page counts, series, ...), extra titles and descriptions, every
identifier, every relation, and languages that were not used. Long values are
shortened to one line. A record with no text title is refused with
`promotion_rejected`.

Identifiers are not stored on the Work (most, like ISBNs, identify an edition),
but valid ones of schemes a Work can carry are offered to duplicate matching.

## Rules

They are the rules agreed for ingest on 2026-11-25, applied to one record
(`ingest/provider_records.py`):

- **Once per record.** A promotion records which record made which Work and
  Expression (below). Promoting the same record again returns
  `"outcome": "existing"` with the same ids and writes nothing, so a retried
  promotion is safe even with a new command ID. A repeat of the same command ID
  while the source is still being read is refused with `command_unresolved`;
  `commands.outcome` reports how it ended.
- **Never merge.** A plausible existing Work only adds the
  `possible_duplicate_in_catalogue` flag and the matcher's answer in
  `work_check`; a new Work is still created. A wrong merge is worse than a
  reviewable copy.
- **Names.** An author reuses an Agent only on a unique match; otherwise a new
  person is created. An ambiguous match is flagged `ambiguous_name`. A failed
  lookup refuses the promotion.
- **Languages** are seeded constants: an unknown code is flagged
  `unknown_language` and reported, never created.

The record is read outside Core's command lock, so a slow source delays neither
other clients nor the catalogue writer. Core then takes the lock again, checks
`expected_revision` and writes. The write is one metadata batch: Work, Expression,
their primary link, author credits, comments and the source links commit
together or not at all. On PostgreSQL an advisory lock per record serializes two
promotions of the same record.

## Source links: `entity_sources`

`databases/entity_sources.py` owns a helper table:

| Column | Meaning |
|---|---|
| `entity_type`, `entity_id` | the catalogue entity (`work`, `expression`, ...) |
| `provider_id`, `record_kind`, `external_id` | the record, exactly as the source names it |
| `revision` | the record's revision when the entity was made, if the source gave one |
| `origin` | what wrote the link: `providers.promote` |
| `created_ms` | when |

It is created on first use inside the promotion's write, as the command journal
is, so existing catalogues need no schema revision. It is classified as an
optional helper table. Rows are not foreign keys; readers check that an entity
still exists. SQLite [used to reuse](../databases/row-numbers.md) the highest
deleted row id, so on SQLite a delete trigger on each entity table removes the entity's links, and each promotion
re-creates a missing trigger. PostgreSQL identity columns never reuse ids, so a
stale row there only names a missing entity.

## Live check

`tests/providers/test_live_promotion.py` promotes one real record end to end,
with the same switches as the [other live provider tests](standard-providers.md):
both must be set, and one service is chosen per run.

```bash
LIUXIN_RUN_LIVE_PROVIDER_TESTS=1 LIUXIN_LIVE_PROVIDER=openlibrary PYTHONPATH=src \
  python -m pytest -q -s tests/providers/test_live_promotion.py
```

It searches for one record (OPDS browses), previews it, promotes it with the
previewed revision, and promotes it again. All of this runs in a throwaway SQLite
catalogue. It then checks that the outcomes are `new`, `created` and `existing`,
that the ids match, the title is stored, one credit exists per author, and two
source links are written.

Limits:

- at most six GET requests, four in the normal flow, at most one per second;
- 8-second socket waits and 512 KiB per response;
- a 150-second deadline;
- no assets are opened.

The printed report has no URLs. If the adapter package isn't installed, the
probe uses its source under `external_plugins/`.

## Not yet

- Manifestations, Items and files: a promoted Work has no edition or copy yet.
  Acquiring an asset (`providers.acquire.start`) and attaching it is the next step.
- Following relations: an Open Library edition's author is a relation to an
  author record, not a claim, so it is listed as not stored and no credit is made.
- Sort strings: the Work's sort title and creator sort are left empty, as ingest
  leaves them when a file gives none.
- Series, subjects, dates and publishers: they belong to the Work or the
  Manifestation once mapping rules for them are agreed.
- Re-promotion after a source change: a repeat returns the existing Work even if
  the record's revision has moved on. Updating from a newer revision belongs to the
  [metadata enrichment service](metadata-enrichment-service.md).
- Merges: merging two Works does not move their source links.

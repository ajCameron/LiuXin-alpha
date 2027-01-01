# Browsing a library of any size

`browse.works`, `browse.category.items` and `storage.files.list` return one page, and cost
about the same however large the library is.

| 50 records | 2,000 books | 100,000 books |
| --- | --- | --- |
| Works, by title or newest | 25 ms (was 1 s) | 34 ms (was refused) |
| Works with a Tag | 24 ms (was 0.4 s) | 75 ms |
| Authors | 26 ms (was 2 s) | 40 ms |
| Tags, with their number of Works | 26 ms (was 2 s) | 100 ms |
| One Work, with its files | 4 ms (was 0.4 s) | about 30 ms |
| Works containing some text | 33 ms (was 1 s) | 0.8 s |

## How a page is read

1. [`ordered_pages.py`](../../src/LiuXin_alpha/databases/ordered_pages.py) asks the database
   for the IDs on the page and the total, in one snapshot.
2. [`browse_pages.py`](../../src/LiuXin_alpha/core/program_services/browse_pages.py) gets those
   rows from the configured read source, as any other read does. A row which the cache does
   not hold yet comes from the database.
3. [`browse.py`](../../src/LiuXin_alpha/core/program_services/browse.py) adds authors, tags and
   series to the rows on the page only.

## What to know

- **Order.** SQLite orders titles and names by the search key, whose index every catalogue has:
  case and width do not matter. PostgreSQL sorts the lower-cased text. Equal titles are in ID
  order, and untitled Works are at one end.
- **Text search reads every candidate row**, one by one, since any value may match.
- **Authors are the Agents.** Each person and organization is also an Agent, so listing all
  three tables showed everybody twice. A list also stopped at 1,000 entries for each table.
- **Row 0 is not shown.** It stands for "none" in several tables.
- **A read source of your own** is read whole, up to the 10,000 rows of
  [`execution_bounds.py`](../../src/LiuXin_alpha/core/execution_bounds.py), and so is a cache
  which may not fall back to the database. `rows.query` in a Core without a cache still has
  that limit, and so does `search.global` for a view.

## On PostgreSQL

Titles and names are in the order of their lower-case text there. Two indexes hold that order,
`idx_works_title_order` and `idx_agents_name_order`, so that a page needs no sorting. A page of 50
from 100,000 books takes 45 ms with them and about 100 ms without, measured one after the other on
the same machine.

- **New libraries have them.** An older one gets them with `liuxin db migrations apply --yes`, or
  from any client with `database.migrations.apply`, and `status` in place of `apply` says whether
  they are missing. It takes about half a second for 100,000 books. Without them everything still
  works.
- **The query and the index have to say exactly the same,** or PostgreSQL ignores the index. Both
  get it from `server_text_order` in
  [`databases/search_functions.py`](../../src/LiuXin_alpha/databases/search_functions.py).
- Far into a long list a page still takes longer, 100 ms at book 50,000, because the server counts
  its way there.

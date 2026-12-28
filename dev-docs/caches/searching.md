# How a search uses the cache

`metadata.search` turns its words into a predicate over the WEMI tables: the text of a Work,
of its Expressions, Manifestations and Items, and of every author, tag, comment and
identifier linked to any of them. There are two ways to evaluate it, and they find the same.

| | From each candidate | Back from the matches |
| --- | --- | --- |
| Code | [`predicates.py`](../../src/LiuXin_alpha/caches/predicates.py) | [`whole_table_search.py`](../../src/LiuXin_alpha/caches/whole_table_search.py) |
| Reads | every link of every candidate | each table's text once, then the links of what matched |
| Suits | a few candidates | the whole table |
| One word, 100,000 books | about 25 s | about 0.5 s, or 3 s for the first |
| `tag:` or `author:`, 100,000 books | | about 0.05 s |

A new search goes back from the matches. The other way remains for:

- repairing a remembered result after a few rows change;
- the `numpy_vectorized` and `database_backed` caches, which do not offer whole columns;
- predicates which count related values or ask a provider;
- **a library with a dangling link.** Following every candidate reports it as
  `MissingSearchReference`, and what it meets depends on the walk. So if any link used by the
  search leads nowhere, the search takes that walk, at its old speed.

The text of a plain ASCII value is compared in lower case. Only other text needs the Unicode
normalization of `text_key`; both give the same answer.

## What a search copies

The first search reads the columns that it looks at, and where each link leads. A row has
about thirty columns and most are never searched, so this takes a tenth of the memory of
whole rows. Each table is read once for a search, with one query for all its columns.

`ColumnCopies` and `LinkCopies` in
[`search_copies.py`](../../src/LiuXin_alpha/caches/cache_plugins/schema_backed/search_copies.py)
hold the copies, for later searches to use again:

- The change log names the rows which changed, and only those are copied again. An import
  does not make the next search start over.
- Copies made in a transaction which writes are forgotten when it ends, since its rows may be
  undone.
- In a read-only transaction which may see an older version, columns are read on another
  connection, so the copies are of what is committed now.

Tables that are already in memory are copied from there.

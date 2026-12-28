# How a search uses the cache

`metadata.search` turns its words into a predicate over the WEMI tables: the text of a Work,
of its Expressions, Manifestations and Items, and of every author, tag, comment and
identifier linked to any of them. There are two ways to evaluate it, and they find the same.

| | From each candidate | Back from the matches |
| --- | --- | --- |
| Code | [`predicates.py`](../../src/LiuXin_alpha/caches/predicates.py) | [`whole_table_search.py`](../../src/LiuXin_alpha/caches/whole_table_search.py) |
| Reads | every link of every candidate | each table's text once, then the links of what matched |
| Suits | a few candidates | the whole table |
| One word, 100,000 books | about 25 s | about 0.6 s |
| `tag:` or `author:`, 100,000 books | | about 0.05 s |

A new search goes back from the matches. The other way remains for:

- repairing a remembered result after a few rows change;
- the `numpy_vectorized` and `database_backed` caches, which do not offer their rows;
- predicates which count related values or ask a provider;
- **a library with a dangling link.** Following every candidate reports it as
  `MissingSearchReference`, and what it meets depends on the walk. So if any link used by the
  search leads nowhere, the search takes that walk, at its old speed.

The text of a plain ASCII value is compared in lower case. Only other text needs the Unicode
normalization of `text_key`; both give the same answer.

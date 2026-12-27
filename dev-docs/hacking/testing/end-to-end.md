# End-to-end runs and profiling

Written **2026-12-27**.

[`scripts/run_end_to_end.py`](../../../scripts/run_end_to_end.py) builds a library, then
uses it as a person would: scan, import, read and write metadata, browse, crawl, copy,
damage and repair, archive, back up, close and reopen. It submits every kind of job through
Core's public commands, so it exercises what no narrower test does: many jobs in a row on
one catalogue, with their files and Stores left behind for the next.

```bash
python scripts/run_end_to_end.py                                  # 200 books
python scripts/run_end_to_end.py --books 20000 --work /data/e2e --profile
python scripts/run_end_to_end.py --only build,create,sync,metadata,browse
```

- **A stage passes only if what it left behind is right**, not merely if its job succeeded.
- **The run fails if Core offers a kind of job which no stage used.** Add a stage with each
  new kind of job.
- **A client browses throughout.** Each stage reports how long it waited, which is how
  long anyone else using that Core waited.
- **It is repeatable:** the same `--seed` and `--books` give the same files.
- Install LiuXin normally, not with `pip install -e`: Providers refuse an editable
  installation. `mksquashfs` and `wget` are needed for the stages which use them.

`report.json` in the work directory holds the results, and `output.txt` what LiuXin printed.

## Profiling

`--profile` samples every thread every 5 ms and writes `profile-<stage>.txt`: collapsed
stacks, which flame graph tools read (`flamegraph.pl`, <https://www.speedscope.app>). It
needs no extra software and works on Windows. The first name in each stack is the thread:
`core` is the job worker and `reader` the browsing client.

Small libraries hide the costs which matter. Anything done once per book *and* once per
book already there looks free at 100 books: see the
[2026-12-27 findings](../../architectural_reviews/end-to-end-findings-2026-12-27.md).

### A very large library

[`scripts/build_large_library.py`](../../../scripts/build_large_library.py) makes one in
minutes. It imports a few hundred books through Core, then multiplies every row they left,
with new identities, titles, authors, digests and paths. So each book has its Expression,
Manifestation, Item, Asset, two Replicas and all of their links, as a real import leaves
them. That is what costs: a library of bare Works hides it.

```bash
python scripts/build_large_library.py /data/large.sqlite --books 100000    # 700 MB
python scripts/build_large_library.py /data/larger.sqlite --books 1000000 --grow-from /data/large.sqlite
python scripts/run_end_to_end.py --library /data/large.sqlite --books 200 --profile
```

- The run works on a copy, and leaves out the stages which need the books' files, since the
  multiplied books have none.
- Tags, languages and Stores are shared rather than multiplied, so a few Tags become very
  popular. Real libraries have those too.
- The change log is not multiplied: the library looks freshly built, not long used.
- A new table which importing a book writes to must be added to `GROWN` in the script.

## In CI

The [`End to End`](../../../.github/workflows/end-to-end.yml) workflow runs 100 books on
Linux and on Windows for each pull request, and then, on Linux, adds books to a library of
2,000. Start it by hand to choose the size or to profile. It leaves out, on Windows only, the squashfs stages (there is no builder) and
`provider` (the pinned SDK can't finish an index there).

The same workflow runs the unit tests of Core and what it stands on, on Windows. The suite
had never run there, so those jobs report their counts and do not fail. Make them fail
once they pass.

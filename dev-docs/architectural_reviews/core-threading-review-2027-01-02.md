# Core from many threads, 2 January 2027

Status: reviewed after the last long jobs moved onto Core's own library. Five faults found and
fixed, and a check added which keeps the most important rule.

## The question

Core is one object which many threads, protocols and jobs use at once. Since
[long operations run as Core](../core/worker-batches-and-lifecycle.md#long-operations-run-as-core),
a job lets go of Core's lock while it copies or checks a file, and takes it again after. So
three things had to be looked at again: whether anything uses the library without the lock,
whether two threads can wait for each other for ever, and what happens when somebody changes
the very thing a job has let go of.

## How it was looked at

- **Every statement and every lock was watched** in the whole end-to-end run, the contention
  torture with six clients over local and HTTP sessions, and 430 tests of Core. For each
  statement the watch asked whether its thread had Core's lock. For each pair of locks it noted
  in which order they were taken, and whether Core's was held.
- **Something else was done in every gap.** While a job had let go of the lock, another client
  added or checked the same file, removed it, forgot it, reopened the Stores or removed one, in
  each gap in turn. That made 94 cases over checking, restoring, repairing, emptying and
  reconciling.

## What holds

- **No two threads can wait for each other for ever.** The locks inside (the cache's, the
  database's, the storage manager's) are taken in different orders, but only by a thread which
  has Core's lock. The one exception is the thread which opens a library, before anybody else
  can have it.
- **Nothing wrong was recorded.** In every case the catalogue ended in agreement with the files,
  or with the change which the other client had asked for.

## Found and fixed

| | What could happen | Now |
| --- | --- | --- |
| CT-01 | `storage.status` counted files beside others, but first looked up three table names through the connection which everybody shares. That could land inside somebody else's transaction | The names are looked up before the lock is let go |
| CT-02 | A job which checked a file failed if anybody else added or checked the same file meanwhile. A repair of many files then counted as incomplete | It looks at the file again, up to three times in all |
| CT-03 | Reopening the Stores while a file was being checked could record a good file as unavailable, for Stores which close their connections | It looks again through the new Store |
| CT-04 | Opening a library read its settings without the lock, just after its worker had started | It takes the lock |
| CT-05 | If slow work failed, the job went on to record that without checking that it still had its claim. The commit itself was still checked | The claim is checked after a failure too |

A long operation now also says which Core it runs as, as commands do. Nothing depended on it.

## The check which stays

Every test in `tests/core` now fails if Core used the library without its lock:
`tests/support/core_lock_watch.py`. Reading on a connection of one's own is allowed, which is
how files are counted. It works on SQLite, APSW and PostgreSQL, and found CT-01, which the
review's own tools had been told to ignore.

## Afterwards: the gaps, as a test

The second way of looking became [a torture scope of its own](../core/concurrency-torture.md#interfering-in-the-gaps):
fifteen kinds of job, each met by thirteen kinds of interference, or by Core being closed. The
review had done this by hand for six jobs and five kinds. It found four more faults, all fixed:

| | What could happen | Now |
| --- | --- | --- |
| CT-06 | Emptying a Store could never be finished if it had been cut off between writing a copy and checking it, or if the other Store had been away then. The unchecked copy didn't count, and was in the way of another | It checks such copies first |
| CT-07 | A file could not be added to a Store which had its backup. The refusal stayed as a failed ingest, so reconciling reported a problem from then on. This needs no second client | The backup is used, and stays one |
| CT-08 | Copying a file to a Store failed if somebody else added it there meanwhile | The copy which was asked for is there, so the job succeeds |
| CT-09 | A file being checked by several others at once could still fail a job, after three looks | If they found the same, nothing is left to record |

**The first search for deadlocks had a blind spot.** It took a lock as safe if Core's was taken
after it, which is exactly the wrong way round. The test written for the new watch showed that.
With it corrected, the end-to-end run, every torture scope on SQLite and the new one still show
no way for two threads to block each other.

## Left as it is

- **A backup which was finished but not recorded** is not overwritten by a retry, which fails and
  says that the file exists. That holds for the database's backups and for saved ones.
- **A file can be left behind** if somebody forgets it while a job is copying it to another
  Store. The copy has no record then, and nobody is told. Nothing is lost, and looking through
  the Store finds it. Deleting it would be a guess.
- **Removing a Store while a job copies to it** fails the job. The copy stays, and is recorded
  as unavailable until it is checked again once the Store is back.
- **Core's lock is not a queue.** Whoever asks first isn't always served first. Among eight
  clients who never pause, a job on PostgreSQL made so little progress that five minutes weren't
  enough for a dozen small ones. Clients who pause at all leave it room.
- **`StorageManager` is only safe from many threads through Core.** Used directly, adding a file
  takes the database's lock and then its own, and declaring one takes them the other way round.
  Two threads could then wait for each other for ever. Nothing in LiuXin does this.
- **Upkeep of derived data and the delivery of accepted commands** still open the library for
  themselves. They were covered here, and were in order.

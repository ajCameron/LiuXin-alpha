# Telling the state of storage at any size

`storage.status` used to assess every file, one by one, and answer with a problem for each. At
10,000 books it took over a minute, held every other client up, and then failed, because the
answer was longer than Core may return. By default a file without a backup counts as a problem,
so this happened to ordinary libraries. Since 2026-12-29 it works at any size.

| Books | Time | Longest wait for others |
| --- | --- | --- |
| 10,000 | 0.3 s | 0.2 s |
| 1,000,000 | 25 s | 0.3 s |

## How

- **Files are counted by situation.** The generated library of a million books has 1.6 million files, and
  they are in two situations: which Stores have a copy, in which mode and state, and which
  policies apply. Each situation is judged once, by the same rules as one file.
  The counting is in `storage_manager/file_tally.py`.
- **Counting holds nobody up.** It reads a few columns, 2,000 files at a time, on a connection of
  its own and with Core's lock released.
- **Every problem is counted, and the first 100 of each kind are listed.** `issue_counts` and
  `action_counts` have the totals, and `summary.issues_not_listed` says how many are left out.

## What it knows about the files

It goes by what was last recorded, and by whether each Store answers now. It no longer looks at
every file, which would be a network request for each one in a remote Store.

It does look at 20 files spread over each Store. That finds a disk which isn't mounted, where the
empty folder looks like a working Store, and reports `store_files_missing`. One lost file in a
larger Store shows up when an audit has recorded it.

## Seeing the rest

`storage.problems.list` lists every file's problems in pages:

```bash
liuxin storage problems --limit 1000
liuxin storage problems --code replica_corrupt
```

A page looks through at most 20,000 files, so it can be empty and still not be the last. Go on
until `next_after` is empty.

## The same fault elsewhere

- `storage.reconcile.plan` had the same lists, and now has the same limits.
- `storage.reconcile.apply` did its work and then lost the answer if it had taken more than about
  5,000 actions. It now counts them all, and lists 1,000 at most, failures first.
- Each status is kept in memory, up to 100 of them. They held every problem too.

## Does a file need a backup?

**Decided on 2026-12-29:** it is a setting of the library, and every command goes by it.
`storage.status` used to want one backup copy of each file, while `storage.policy.violations`
wanted none.

| `backup_copies` | Meaning |
| --- | --- |
| `1` (used when nothing is set) | A file with no backup is a problem. |
| `2` or more, up to 100 | So is a file with fewer than that. |
| `0` or `off` | A file needs no backup, and a library without any can be healthy. |

In the terminal: `settings backup_copies 0`, and `settings backup_copies --reset` to put it back.
Other clients use `preferences.set`. It takes effect at once.

- **A file with its own backup policy** keeps to that.
- **It never leads to removing a backup.** It says how many are needed, and not that some are too
  many. Only an explicit policy with a lower target proposes removals, and repairs don't carry
  those out.
- The number is read in `storage/backup_copies.py`.

## Open

- **The two still count copies differently.** `storage.status` counts verified backups, in Stores
  which answer. `storage.policy.violations` also counts unverified ones and archive copies, and
  doesn't ask the Store.
- `storage.repair.plan` takes about 4 ms for each file, holding Core's lock: 0.4 s for its usual
  100 files, and 40 s for 10,000.

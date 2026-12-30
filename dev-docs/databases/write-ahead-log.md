# The write-ahead log

**Decided on 2026-12-30:** a SQLite library has a write-ahead log while a Core is changing it.
Readers and the writer then don't wait for each other. This is the first step of
[reads that don't wait](../core/reads-without-waiting.md). PostgreSQL has always worked this way.

| 100,000 books | Usual journal | Write-ahead log |
| --- | --- | --- |
| An edit, nobody reading | 40 ms | 39 ms |
| An edit, beside reads of 2 s | 2,022 ms | 76 ms |

## What to know

- **There are two more files while it is on:** `library.sqlite-wal` and `library.sqlite-shm`.
  They are part of the library. Don't copy, move or delete the library without them.
- **A closed library is one file.** Core puts everything back when it closes.
- **A library which is only browsed doesn't change.** The log is turned on before the first
  command, not when the library is opened, so a backup program has nothing new to copy.
- **After a crash the two files stay.** The next opening uses them, and nothing finished is lost.
  `liuxin database restore` refuses to replace a library while they are there: open and close
  the library once first.
- **It is as safe as before.** SQLite still waits for the disk at each commit.
- **A backup made through LiuXin includes the log.** One made by copying the file of an open
  library may not, and was never safe.

## Where there is none

- **On a network drive,** or one reached through another system, such as a Windows drive in WSL.
  The log needs memory shared between processes. Core asks Linux or Windows what the drive is.
- **When it is turned off:** `settings write_ahead_log off` in the terminal, or
  `preferences.set`. It counts from the next opening. Use it for a network drive which Core
  doesn't recognise.
- **While somebody is reading at that moment.** Core tries again half a minute later.
- **In a Core built around somebody else's `Database`,** or with a database provider of its own.

In all of these the usual journal works as it always has.

## In the code

- [`write_ahead_log.py`](../../src/LiuXin_alpha/databases/write_ahead_log.py) turns it on and
  off. `core/ownership.py` decides when: `_settle_log` before opening, `prepare_to_write` before
  a command, and `release_owner` at the end, while the library is still ours.
- **Never open the library with another SQLite in the same process.** Python's `sqlite3` and
  `apsw` each bring their own. Each one's file locks are invisible to the other, and closing a
  file in one drops the other's.
  Every built-in driver uses `sqlite3`. So does the one called `SQLite_apsw`, which uses `apsw`
  only for its shell.
- **The log is cut back to 64 MB** once its changes are in the library. A long read holds that up.
- **The cache keeps what it read in a snapshot** if it hasn't caught up with anything later.
  It used to forget all of it when there was a write-ahead log.
- `db unlock --clear-sidecars` puts the log into the library before it moves the files away, and
  refuses if it can't. It used to move them first, with any edits they held.

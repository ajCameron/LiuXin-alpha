# Working on Windows

Written **2026-12-27**, from the first runs of LiuXin's tests on Windows.

LiuXin supports Windows, and CI runs the [end-to-end script](testing/end-to-end.md) there.
These are the differences which broke things.

| On Windows | So |
| --- | --- |
| A drive looks like a URI scheme: `urlparse(r"C:\books").scheme` is `"c"`. | Use [`location_scheme` and `file_uri_path`](../../src/LiuXin_alpha/utils/local_paths.py) to tell paths from URIs and to turn one into the other. |
| Only a file opened for writing can be flushed to disk; others fail with "Bad file descriptor". | Use [`sync_file`](../../src/LiuXin_alpha/utils/durable_files.py). A [test](../../tests/scripts/test_windows_rules.py) refuses the pattern anywhere in `src`. |
| `time.localtime` knows nothing before 1970, and raises `OSError` rather than `ValueError`. | Catch both, or older books lose their dates. |
| Names can't hold `: * ? " < > \|`. | Never put a time or a URL in a file name unescaped. |
| Read-only files can't be deleted. | `chmod` first. |
| `stat().st_mode` always reads as open to everyone. | Check modes only where `os.name == "posix"`. |
| A temporary folder's path may be a short alias (`RUNNER~1`). | `resolve()` it before asking whether another path lies inside. |

## Known gaps

- There is no squashfs builder, so nothing can be packed or published there.
- The plugin SDK flushes a Provider's index through a read-only handle
  (`providers/index.py`), and takes a drive for a scheme
  (`api/storage/configuration.py`). Both need a change in `LiuXin-alpha-plugins`.
- Many storage tests fail; most are written for POSIX, and some are not yet looked at.
- Now and then an unchanged ZIP is refused with "archive changed while opening", so a file
  in it is not ingested (seen once, in `test_mixed_format_ingest.py`; cause not yet known).

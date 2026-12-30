#!/usr/bin/env python3
"""Recover registered abandoned test scratch; never scan global pytest trees."""

import argparse

from liuxin_testing.cli import main as managed_main


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument(
        "--aggressive",
        action="store_true",
        help="Retired: unowned deletion is prohibited",
    )
    args = parser.parse_args(argv)
    if args.aggressive:
        parser.error(
            "--aggressive was retired because it could delete active or unrelated tests"
        )
    return managed_main(["clean"] + (["--dry-run"] if args.dry_run else []))


if __name__ == "__main__":
    raise SystemExit(main())

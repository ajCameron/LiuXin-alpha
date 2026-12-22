"""Delegate the installed CLI's interactive terminal entry point."""

from __future__ import annotations

import argparse


def cmd_terminal(args: argparse.Namespace) -> int:
    """
    Forward terminal-specific options to the existing text-browser application.

    Root-level system selectors are translated back into the terminal
    application's own argument grammar. The terminal package is imported only
    when the command is selected, and all remaining arguments are passed in
    order so its help and parser remain authoritative.

    Example:
        >>> cmd_terminal(parsed_terminal_args)  # doctest: +SKIP


    :param args: Root CLI namespace with global selectors and terminal arguments.
    :return: Integer status returned by the terminal application.
    """
    from LiuXin_alpha.surfaces.terminal.app import main

    forwarded: list[str] = []
    for name in ("system_root", "profile"):
        value = getattr(args, name, None)
        if value:
            forwarded.extend((f"--{name.replace('_', '-')}", str(value)))
    forwarded.extend(args.terminal_args)
    return int(main(forwarded))


def build_terminal_parser(
    subparsers: argparse._SubParsersAction[argparse.ArgumentParser],
) -> None:
    """
    Register the interactive text-browser command as a pass-through.

    The terminal application owns its options and help text; this parser only
    reserves the root command and captures its remaining arguments.

    Example:
        >>> root = argparse.ArgumentParser()
        >>> build_terminal_parser(root.add_subparsers())
        >>> root.parse_args(["terminal", "start"]).terminal_args
        ['start']


    :param subparsers: Root CLI subparser collection receiving the command.
    :return: None; the terminal handoff parser is registered in place.
    """
    parser = subparsers.add_parser(
        "terminal",
        add_help=False,
        help="Open the interactive text browser.",
        description=(
            "Open the interactive text browser. Its options are forwarded to the "
            "terminal application; `liuxin terminal --help` shows those options."
        ),
    )
    parser.add_argument("terminal_args", nargs=argparse.REMAINDER, metavar="ARG")
    parser.set_defaults(handler=cmd_terminal)


__all__ = ["build_terminal_parser", "cmd_terminal"]

"""Complete local import paths without opening files or running commands."""

from __future__ import annotations

import os

from .models import CommandCompletion


def shell_token_end(text: str, start: int) -> int:
    """Locate the end of a shell token, including any quoted or escaped spaces."""
    quote = None
    escaped = False
    for index in range(start, len(text)):
        character = text[index]
        if escaped:
            escaped = False
        elif character == "\\" and quote != "'":
            escaped = True
        elif quote:
            if character == quote:
                quote = None
        elif character in "\"'":
            quote = character
        elif character.isspace():
            return index
    return len(text)


def _tokens(text: str) -> tuple[list[str], int, str]:
    tokens = []
    value = ""
    start = 0
    quote = None
    escaped = False
    for index, character in enumerate(text):
        if escaped:
            value += character
            escaped = False
        elif character == "\\" and quote != "'":
            escaped = True
        elif quote:
            if character == quote:
                quote = None
            else:
                value += character
        elif character in "\"'":
            quote = character
        elif character.isspace():
            if index > start:
                tokens.append(value)
            value = ""
            start = index + 1
        else:
            value += character
    return tokens, start, value


def import_path_completion(browser, text: str) -> CommandCompletion | None:
    """Return shell-safe directory candidates for import argument positions."""
    tokens, start, prefix = _tokens(text)
    if not tokens:
        return None
    root = tokens[0].lower()
    group = browser._group_alias_to_group.get(root)
    subcommand = (
        browser._command_groups.get(group, {}).get(tokens[1].lower())
        if len(tokens) > 1
        else None
    )
    shorthand = root == "import" and len(tokens) == 1
    grouped = (
        group == "ingest"
        and len(tokens) == 2
        and subcommand is not None
        and subcommand.name in {"folder", "disk"}
    )
    command = browser._commands.get(root)
    direct = (
        command is not None and command.name in {"folder", "disk"} and len(tokens) == 1
    )
    if not (shorthand or grouped or direct) or prefix.startswith("--"):
        return None
    candidates = []
    if shorthand:
        candidates.extend(
            candidate
            for candidate in browser._group_completion_tokens(group)
            if candidate.startswith(prefix.lower())
        )
    directory, basename = os.path.split(prefix)
    search_directory = os.path.expanduser(directory or ".")
    if prefix == "~":
        candidates.append("~/")
    else:
        try:
            with os.scandir(search_directory) as entries:
                for entry in entries:
                    if not entry.name.startswith(basename):
                        continue
                    if entry.name.startswith(".") and not basename.startswith("."):
                        continue
                    try:
                        if not entry.is_dir():
                            continue
                    except OSError:
                        continue
                    path = os.path.join(directory, entry.name) + "/"
                    candidates.append(
                        "".join(
                            character
                            if character.isalnum() or character in "/._-~"
                            else "\\" + character
                            for character in path
                        )
                    )
        except OSError:
            pass
    return CommandCompletion(
        token_start=start,
        token_end=len(text),
        prefix=text[start:],
        candidates=tuple(sorted(set(candidates))),
    )

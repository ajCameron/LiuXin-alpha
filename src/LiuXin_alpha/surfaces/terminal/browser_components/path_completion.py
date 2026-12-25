"""Complete local import paths without opening files or running commands."""

from __future__ import annotations

import os
from typing import TYPE_CHECKING, Any

from .models import CommandCompletion

if TYPE_CHECKING:
    from .contracts import BrowserState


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


def _shell_escaped(path: str) -> str:
    return "".join(
        character if character.isalnum() or character in "/._-~" else "\\" + character
        for character in path
    )


def _directory_candidates(prefix: str) -> list[str]:
    """List matching directories; unreadable locations offer nothing."""
    if prefix == "~":
        return ["~/"]
    directory, basename = os.path.split(prefix)
    candidates = []
    try:
        with os.scandir(os.path.expanduser(directory or ".")) as entries:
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
                candidates.append(
                    _shell_escaped(os.path.join(directory, entry.name) + "/")
                )
    except OSError:
        pass
    return candidates


def import_path_completion(
    browser: BrowserState[Any], text: str
) -> CommandCompletion | None:
    """Return shell-safe directory candidates for import argument positions."""
    tokens, start, prefix = _tokens(text)
    if not tokens:
        return None
    root = tokens[0].lower()
    group = browser._group_alias_to_group.get(root)
    subcommand = (
        browser._command_groups.get(group, {}).get(tokens[1].lower())
        if group is not None and len(tokens) > 1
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
    candidates: list[str] = []
    if shorthand and group is not None:
        candidates.extend(
            candidate
            for candidate in browser._group_completion_tokens(group)
            if candidate.startswith(prefix.lower())
        )
    candidates.extend(_directory_candidates(prefix))
    return CommandCompletion(
        token_start=start,
        token_end=len(text),
        prefix=text[start:],
        candidates=tuple(sorted(set(candidates))),
    )

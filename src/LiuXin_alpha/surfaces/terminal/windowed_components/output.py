"""Immutable table snapshots that can be laid out again when the console resizes."""

from __future__ import annotations

import textwrap
from collections.abc import Iterable, Sequence
from dataclasses import dataclass, replace
from typing import Self

from ..presentation import render_ascii_table, stringify_table_cell


@dataclass(frozen=True)
class TableSnapshot:
    """Table cells captured once, so a resize can lay them out again."""

    headers: tuple[str, ...]
    rows: tuple[tuple[str, ...], ...]
    max_cell_width: int

    @classmethod
    def capture(
        cls,
        headers: Iterable[object],
        rows: Iterable[Iterable[object]],
        max_cell_width: int,
    ) -> Self:
        return cls(
            tuple(str(header) for header in headers),
            tuple(
                tuple(
                    stringify_table_cell(value, width=max_cell_width) for value in row
                )
                for row in rows
            ),
            max_cell_width,
        )

    def render(self, width: int) -> str:
        return render_ascii_table(
            self.headers,
            self.rows,
            max_cell_width=self.max_cell_width,
            max_table_width=width,
        )


class DetailLine(str):
    """Carry curses-independent style hints without inserting ANSI escapes."""

    role: str
    label_cells: int

    def __new__(cls, text: str, *, role: str = "field", label_cells: int = 0) -> Self:
        line = super().__new__(cls, text)
        line.role = role
        line.label_cells = label_cells
        return line


@dataclass(frozen=True)
class DetailSnapshot(TableSnapshot):
    """One titled section of field/value pairs, laid out as an indented card."""

    title: str = ""

    @classmethod
    def capture_section(
        cls,
        title: object,
        rows: Iterable[Iterable[object]],
        max_cell_width: int,
    ) -> Self:
        captured = TableSnapshot.capture((), rows, max_cell_width)
        return cls(
            (),
            captured.rows,
            max_cell_width,
            stringify_table_cell(title, width=max_cell_width).strip(),
        )

    def layout(self, width: int) -> list[DetailLine]:
        from .workspace_display import cell_width, clip_cells, wrap_cells

        width = max(1, width)
        indent = " " * min(2, max(0, width - 1))
        lines: list[DetailLine] = []
        if self.title:
            lines.extend(
                DetailLine(line, role="heading")
                for line in wrap_cells([indent + self.title], width)
            )
        # Keep values useful on narrow panes; long labels get their own line.
        label_budget = max(1, min(26, width // 3))
        label_width = min(
            label_budget, max((cell_width(row[0]) for row in self.rows), default=0)
        )
        for key, value in self.rows:
            prefix = indent + "  "
            if width < 12 or cell_width(key) > label_budget:
                lines.extend(
                    DetailLine(clip_cells(prefix + part, width), role="label")
                    for part in wrap_cells([key + ":"], max(2, width - len(prefix)))
                )
                prefix += "  "
                label_cells = 0
            else:
                prefix += key + " " * (label_width - cell_width(key)) + " : "
                label_cells = cell_width(prefix)
            prefix = clip_cells(prefix, max(0, width - 2))
            available = max(2, width - cell_width(prefix))
            wrapped = wrap_console_text([value or "(empty)"], available)
            role = "field" if value else "muted"
            for index, part in enumerate(wrapped):
                lead = prefix if index == 0 else " " * cell_width(prefix)
                lines.append(
                    DetailLine(
                        clip_cells(lead + part, width),
                        role=role,
                        label_cells=label_cells if index == 0 else 0,
                    )
                )
        return lines

    def render(self, width: int) -> str:
        return "\n".join(self.layout(width))

    def tail(self, limit: int, width: int) -> Self | None:
        """Keep the newest rows which fit in limit lines, or None when none do."""
        kept: list[tuple[str, ...]] = []
        for row in reversed(self.rows):
            if len(replace(self, rows=(row, *kept)).layout(width)) > limit:
                break
            kept.insert(0, row)
        return replace(self, rows=tuple(kept)) if kept else None


class ReflowableOutput(str):
    """Remain string-compatible with command APIs while retaining table structure."""

    parts: tuple[str | TableSnapshot, ...]
    _layout_width: int | None
    _layout_lines: tuple[str, ...]

    def __new__(cls, parts: Sequence[str | TableSnapshot], width: int) -> Self:
        flattened: list[str | TableSnapshot] = []
        for part in parts:
            flattened.extend(
                part.parts if isinstance(part, ReflowableOutput) else (part,)
            )
        text = "\n".join(
            part.render(width) if isinstance(part, TableSnapshot) else part
            for part in flattened
        )
        result = super().__new__(cls, text)
        result.parts = tuple(flattened)
        result._layout_width = None
        result._layout_lines = ()
        return result

    def lines(self, width: int) -> list[str]:
        if width == self._layout_width:
            return list(self._layout_lines)
        lines: list[str] = []
        for part in self.parts:
            if isinstance(part, DetailSnapshot):
                lines.extend(part.layout(width))
            elif isinstance(part, TableSnapshot):
                lines.extend(part.render(width).splitlines())
            else:
                lines.extend(wrap_console_text(part.split("\n"), width))
        self._layout_width = width
        self._layout_lines = tuple(lines or [""])
        return list(self._layout_lines)

    def tail(self, limit: int, width: int) -> ReflowableOutput:
        """Retain recent rows within scrollback's budget, preserving their headings."""
        parts: list[str | TableSnapshot] = []
        remaining = limit
        for part in reversed(self.parts):
            if remaining <= 0:
                break
            if isinstance(part, DetailSnapshot):
                recent = part.tail(remaining, width)
                if recent is not None:
                    parts.append(recent)
                    remaining -= len(recent.layout(width))
                if (len(recent.rows) if recent is not None else 0) < len(part.rows):
                    break
            elif isinstance(part, TableSnapshot):
                if remaining < 4:
                    break
                count = min(len(part.rows), remaining - 4)
                parts.append(replace(part, rows=part.rows[-count:] if count else ()))
                remaining -= count + 4
                if count < len(part.rows):
                    break
            else:
                lines = part.split("\n")[-remaining:]
                parts.append("\n".join(lines))
                remaining -= len(lines)
        return ReflowableOutput(list(reversed(parts)), width)


def wrap_console_text(entries: Sequence[str], width: int) -> list[str]:
    from .workspace_display import wrap_cells

    lines: list[str] = []
    for entry in entries:
        text = str(entry).expandtabs(4)
        indent = len(text) - len(text.lstrip())
        wrapped = textwrap.wrap(
            text,
            width=max(1, width),
            subsequent_indent=" " * min(indent, max(0, width // 4)),
            break_on_hyphens=False,
        ) or [""]
        lines.extend(wrap_cells(wrapped, width))
    return lines


def console_lines(entries: Sequence[str], width: int) -> list[str]:
    lines: list[str] = []
    for entry in entries:
        lines.extend(
            entry.lines(width)
            if isinstance(entry, ReflowableOutput)
            else wrap_console_text([entry], width)
        )
    return lines

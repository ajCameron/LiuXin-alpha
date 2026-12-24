"""Immutable table snapshots that can be laid out again when the console resizes."""

from __future__ import annotations

import textwrap
from collections.abc import Sequence
from dataclasses import dataclass, replace

from ..presentation import render_ascii_table, stringify_table_cell


@dataclass(frozen=True)
class TableSnapshot:
    headers: tuple[str, ...]
    rows: tuple[tuple[str, ...], ...]
    max_cell_width: int

    @classmethod
    def capture(cls, headers, rows, max_cell_width):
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

    def __new__(cls, text, *, role="field", label_cells=0):
        line = super().__new__(cls, text)
        line.role = role
        line.label_cells = label_cells
        return line


@dataclass(frozen=True)
class DetailSnapshot(TableSnapshot):
    title: str = ""

    @classmethod
    def capture_section(cls, title, rows, max_cell_width):
        captured = TableSnapshot.capture((), rows, max_cell_width)
        return cls(
            (),
            captured.rows,
            max_cell_width,
            stringify_table_cell(title, width=max_cell_width).strip(),
        )

    def layout(self, width):
        from .workspace_display import cell_width, clip_cells, wrap_cells

        width = max(1, width)
        indent = " " * min(2, max(0, width - 1))
        lines = []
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

    def render(self, width):
        return "\n".join(self.layout(width))


class ReflowableOutput(str):
    """Remain string-compatible with command APIs while retaining table structure."""

    def __new__(cls, parts: Sequence[str | TableSnapshot], width: int):
        flattened = []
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
        lines = []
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
        parts = []
        remaining = limit
        for part in reversed(self.parts):
            if remaining <= 0:
                break
            if isinstance(part, DetailSnapshot):
                kept = []
                for row in reversed(part.rows):
                    candidate = replace(part, rows=tuple([row] + kept))
                    if len(candidate.layout(width)) > remaining:
                        break
                    kept.insert(0, row)
                if kept:
                    candidate = replace(part, rows=tuple(kept))
                    parts.append(candidate)
                    remaining -= len(candidate.layout(width))
                if len(kept) < len(part.rows):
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

    lines = []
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
    lines = []
    for entry in entries:
        lines.extend(
            entry.lines(width)
            if isinstance(entry, ReflowableOutput)
            else wrap_console_text([entry], width)
        )
    return lines

"""List catalog records with name filtering and one-based inclusive ranges."""

from __future__ import annotations

import re
from dataclasses import dataclass, replace

from LiuXin_alpha_plugins.api.terminal.commands import TerminalCommandAPI

from LiuXin_alpha.core.execution_bounds import PAGE_ROWS

from ..row_columns import list_search_columns
from .list_support import export_page, parse_options, render_related, resolve_column


def _range_bounds(token: str) -> tuple[int, int]:
    if not re.fullmatch(r"[0-9]+:[0-9]+", token):
        raise ValueError("Range must be START:END, for example 10:100.")
    start, end = map(int, token.split(":"))
    if start < 1 or end < start:
        raise ValueError("Range positions start at 1; END must be at least START.")
    return end - start + 1, start - 1


def _selection(args: list[str], page_size: int) -> tuple[str, int, int]:
    """Parse new selectors while retaining the old numeric limit/offset form."""
    term = ""
    limit, offset = page_size, 0
    if args and args[0] == "--search":
        if len(args) not in (2, 3):
            raise ValueError("Usage: list <table> --search <text> [START:END]")
        term = args[1]
        if len(args) == 3:
            limit, offset = _range_bounds(args[2])
    elif args and re.fullmatch(r"[+-]?[0-9]+", args[0]):
        if len(args) > 2:
            raise ValueError("Usage: list <table> [limit] [offset]")
        limit = max(1, int(args[0]))
        if len(args) == 2:
            try:
                offset = max(0, int(args[1]))
            except ValueError:
                raise ValueError("offset must be an integer") from None
    elif args:
        if len(args) > 2:
            raise ValueError(
                "Quote multiword searches: list agents 'Arthur Clarke' [START:END]"
            )
        if ":" in args[0] and len(args) == 1:
            limit, offset = _range_bounds(args[0])
        else:
            term = args[0]
            if len(args) == 2:
                limit, offset = _range_bounds(args[1])
    if args and not term.strip() and (args[0] == "--search" or not args[0].strip()):
        raise ValueError("Search text must not be empty.")
    if limit > PAGE_ROWS:
        raise ValueError(
            f"Display at most {PAGE_ROWS} rows at once; use a smaller range."
        )
    return term.strip(), max(1, limit), offset


@dataclass(frozen=True)
class ListWindow:
    """Selection and display settings which next and prev reuse."""

    table: str
    term: str
    limit: int
    offset: int
    detailed: bool = False
    columns: tuple[str, ...] = ()
    sort: tuple = ()
    related: bool = False


def page_list(browser, args, direction):
    """Page the last successful list; return False for ordinary browse state."""
    state = vars(browser).get("_list_window")
    if not isinstance(state, ListWindow):
        return False
    if len(args) > 1:
        raise ValueError("Usage: next [limit] or prev [limit]")
    limit = int(args[0]) if args else state.limit
    if not 1 <= limit <= PAGE_ROWS:
        raise ValueError(f"Page size must be 1..{PAGE_ROWS}.")
    offset = max(0, state.offset + (state.limit if direction > 0 else -limit))
    if offset == state.offset:
        browser.emit("Already at the first page.")
        return True
    ListCommand().display(
        browser, replace(state, limit=limit, offset=offset), paging=True
    )
    return True


class ListCommand(TerminalCommandAPI):
    """List, filter, sort, page and export the records of one table."""

    name = "list"
    summary = (
        "Filter names/titles (case-insensitive); ranges are 1-based positions, not IDs."
    )
    usage = (
        "list <table> [--details] [--related] [--sort field[,field]] "
        "[--columns field,field] [--export path.csv|path.json] "
        "[text | --search text] [START:END]"
    )
    help_text = (
        "Examples: list agents 'Clarke'; list agents 10:100; list agents 'Clarke' 1:20\n"
        "Expanded cards: list agents --details 'Clarke' 1:20\n"
        "Options follow the table; --related adds linked-record/role previews.\n"
        "next / prev retain the last list filter, sort and display settings.\n"
        "Sort: --sort name or --sort -created_timestamp_ep_k (descending).\n"
        "Columns: --columns id,name,type; full column names also work.\n"
        "Export: --export results.csv or results.json saves the selected page/range.\n"
        "Exports never overwrite files; JSON preserves values, CSV uses raw cells.\n"
        "Ranges are inclusive result positions, not ID values; default order is ascending ID.\n"
        "Each search word must occur in a name/title field; matching ignores case.\n"
        "Quote multiword text. Use --search for numeric or colon-containing text.\n"
        "Legacy syntax: list <table> [limit] [offset] (zero-based offset).\n"
        f"Default: one page; maximum {PAGE_ROWS} rows per request."
    )

    def execute(self, browser, args: list[str]) -> bool:
        if not args:
            raise ValueError(f"Usage: {self.usage}")
        options, selectors = parse_options(args[1:])
        term, limit, offset = _selection(selectors, browser.page_size)
        table = browser.resolve_table(args[0])
        columns = browser.get_table_columns(table)
        id_column = browser.get_table_id_column(table)
        selected = tuple(
            resolve_column(token, table, columns, id_column)
            for token in options.get("--columns", "").split(",")
            if token
        )
        sort = []
        for token in options.get("--sort", "").split(","):
            if token:
                field = resolve_column(token.lstrip("-"), table, columns, id_column)
                sort.append({"field": field, "ascending": not token.startswith("-")})
        if id_column and not any(item["field"] == id_column for item in sort):
            sort.append(id_column)
        state = ListWindow(
            table,
            term,
            limit,
            offset,
            bool(options.get("--details") or options.get("--related")),
            selected,
            tuple(sort),
            bool(options.get("--related")),
        )
        self.display(browser, state, export=options.get("--export"))
        return True

    def display(self, browser, state, *, export=None, paging=False):
        table, term, limit, offset = state.table, state.term, state.limit, state.offset
        columns = browser.get_table_columns(table)
        fields = list_search_columns(table, columns)
        if term and not fields:
            raise ValueError(
                f"No name/title fields for {table}; use search {table} <text> to search all fields."
            )
        id_column = browser.get_table_id_column(table)
        page = browser.model.query_rows(
            table,
            text=term,
            text_fields=fields if term else (),
            sort=state.sort,
            offset=offset,
            limit=limit,
        )
        rows = page.records
        if paging and not rows:
            browser.emit("No rows on that page; previous list position retained.")
            return
        if export:
            export_page(export, rows, state.columns or columns, complete=page.complete)
            browser.emit(f"Exported {len(rows)} selected rows to {export}")
        start = offset + 1 if rows else 0
        end = offset + len(rows) if rows else 0
        total = (
            str(page.total_count)
            if page.complete
            else f"at least {page.total_count} (partial)"
        )
        filter_text = f" matching {term!r}" if term else ""
        browser.emit(f"List {table}{filter_text}: rows {start}..{end} of {total}")
        if term:
            browser.emit("Search fields: " + ", ".join(fields))
        if state.detailed and rows:
            for position, row in enumerate(rows, start=offset + 1):
                reference = (
                    f"{table}:{row[id_column]}"
                    if id_column and id_column in row
                    else table
                )
                browser.emit(f"\nResult {position} | {reference}")
                if state.columns:
                    browser.emit(
                        browser.render_detail_sections(
                            [
                                (
                                    "Fields",
                                    [
                                        (column, row[column] if column in row else None)
                                        for column in state.columns
                                    ],
                                )
                            ]
                        )
                    )
                else:
                    browser.emit(browser.render_row_details(table, row))
                if state.related:
                    render_related(browser, table, row, id_column)
        elif state.columns and rows:
            browser.emit(
                browser.render_table(
                    state.columns,
                    [
                        [
                            row[column] if column in row else None
                            for column in state.columns
                        ]
                        for row in rows
                    ],
                )
            )
        else:
            browser.emit(
                browser.format_rows_as_table(table, rows) if rows else "(no rows)"
            )
        browser._list_window = state
        hints = []
        if offset:
            hints.append("prev for earlier rows")
        if offset + len(rows) < page.total_count or not page.complete:
            hints.append("next for more")
        if hints:
            browser.emit(" | ".join(hints))
        if not page.complete:
            browser.emit("Warning: the read source returned incomplete results.")
        return True

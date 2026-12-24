"""Validated list options, portable export and bounded related-record previews."""

import csv
import io
import json
from pathlib import Path


def parse_options(args):
    options, selectors = {}, []
    iterator = iter(args)
    for token in iterator:
        if token == "--search":
            value = next(iterator, None)
            if value is None:
                raise ValueError("--search needs text.")
            selectors.extend((token, value))
        elif token in ("--details", "--related"):
            options[token] = True
        elif token in ("--sort", "--columns", "--export"):
            if token in options:
                raise ValueError(f"Repeated option: {token}")
            value = next(iterator, None)
            if not value or value.startswith("--"):
                raise ValueError(f"{token} needs a value.")
            if token != "--export" and any(
                not part.strip() for part in value.split(",")
            ):
                raise ValueError(f"{token} needs comma-separated field names.")
            options[token] = value
        elif token.startswith("--"):
            raise ValueError(f"Unknown list option: {token}")
        else:
            selectors.append(token)
    return options, selectors


def resolve_column(token, table, columns, id_column):
    from ..browser_components.rows import list_search_columns

    token = token.strip()
    if token in columns:
        return token
    if token == "id" and id_column:
        return id_column
    if token in ("name", "title"):
        names = list_search_columns(table, columns)
        if names:
            return names[0]
    matches = [column for column in columns if column.endswith("_" + token)]
    if len(matches) == 1:
        return matches[0]
    raise ValueError(
        f"Unknown or ambiguous field {token!r}; use a column from schema {table}."
    )


def export_page(destination, rows, columns, *, complete):
    """Serialize before exclusive creation; never replace an existing file."""
    if not complete:
        raise ValueError(
            "Cannot export incomplete query results; narrow the selection and retry."
        )
    path = Path(destination).expanduser()
    records = [
        {column: row[column] if column in row else None for column in columns}
        for row in rows
    ]
    if path.suffix.lower() == ".json":
        content = (
            json.dumps(records, ensure_ascii=False, indent=2, allow_nan=False) + "\n"
        )
    elif path.suffix.lower() == ".csv":
        stream = io.StringIO(newline="")
        writer = csv.DictWriter(stream, fieldnames=columns)
        writer.writeheader()
        writer.writerows(records)
        content = stream.getvalue()
    else:
        raise ValueError("Export destination must end in .csv or .json.")
    with path.open("x", encoding="utf-8", newline="") as output:
        try:
            output.write(content)
        except BaseException:
            output.close()
            path.unlink(missing_ok=True)
            raise


def render_related(browser, table, row, id_column):
    """Preview up to five relation tables and three records/roles per table."""
    if not id_column or id_column not in row:
        browser.emit("Related records unavailable: record has no ID.")
        return
    try:
        tables = sorted(
            browser.model.related_tables(table),
            key=lambda name: (name != "works", name),
        )
    except Exception as exc:
        browser.emit(f"Related records unavailable: {exc}")
        return
    if not tables:
        browser.emit("No related tables.")
    for other in tables[:5]:
        try:
            page = browser.model.query_rows(
                other, relation={"table": table, "ids": [row[id_column]]}, limit=3
            )
            count = (
                str(page.total_count)
                if page.complete
                else f"at least {page.total_count} (partial)"
            )
            browser.emit(f"Related {other}: {count}; showing {len(page.records)}")
            if page.records:
                browser.emit(browser.format_rows_as_table(other, page.records))
            capabilities = browser.model.link_capabilities(table, other)
            if capabilities and capabilities.get("type_column") and page.records:
                type_column = capabilities["type_column"]
                source_column = browser.db.driver_wrapper.get_link_column(
                    table, other, id_column
                )
                roles = browser.model.query_rows(
                    capabilities["link_table"],
                    predicates=(
                        {
                            "field": source_column,
                            "operator": "eq",
                            "value": row[id_column],
                        },
                    ),
                    projection=(type_column,),
                    limit=3,
                )
                values = [
                    record[type_column]
                    for record in roles.records
                    if type_column in record
                ]
                browser.emit(
                    browser.render_table(
                        ["Role preview (up to 3 links)"], [[value] for value in values]
                    )
                )
                if not roles.complete:
                    browser.emit("Role preview is incomplete.")
        except Exception as exc:
            browser.emit(f"Related {other} unavailable: {exc}")
    if len(tables) > 5:
        browser.emit(
            f"{len(tables) - 5} more related tables; use show all {table}:{row[id_column]}."
        )

"""Cached, read-only catalog projections for the keyboard workspace."""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from typing import Any

from .models import WindowedBrowser


def public_value(value: Any) -> Any:
    """Remove configuration and credential-bearing fields from inspection output."""
    if isinstance(value, dict):
        return {
            str(key): (
                "[redacted]"
                if any(
                    word in str(key).lower()
                    for word in (
                        "password",
                        "secret",
                        "token",
                        "credential",
                        "configuration",
                        "uri",
                        "url",
                        "authorization",
                        "private_key",
                        "api_key",
                    )
                )
                else public_value(item)
            )
            for key, item in value.items()
        }
    if isinstance(value, (list, tuple)):
        return [public_value(item) for item in value]
    return value


def detail_lines(value: Any) -> list[str]:
    return json.dumps(
        public_value(value), ensure_ascii=False, indent=2, default=str
    ).splitlines()


@dataclass
class CatalogPage:
    """Cached records, selection and details for one catalogue view."""

    text: str = ""
    offset: int = 0
    total: int = 0
    selected: int = 0
    records: list[dict[str, Any]] = field(default_factory=list)
    details: list[str] = field(default_factory=list)
    detail_key: tuple[str, str] | None = None
    error: str = ""
    loaded: bool = False


def record_key(view: str, record: dict[str, Any]) -> tuple[str, str]:
    keys = {
        "Books": "work_id",
        "Authors": "id",
        "Stores": "store_uuid",
        "Jobs": "job_id",
    }
    return str(record.get("table", view)), str(record.get(keys[view], ""))


def record_label(view: str, record: dict[str, Any]) -> str:
    if view == "Books":
        authors = ", ".join(
            str(author.get("name", "")) for author in record.get("authors", [])
        )
        return f"{record.get('title') or '(untitled)'} | {authors}"
    if view == "Authors":
        return f"{record.get('label', '')} | {record.get('work_count', 0)} books [{record.get('table', '')}]"
    if view == "Stores":
        return f"{record.get('store_name', '')} | {record.get('store_uuid', '')}"
    return f"{record.get('state', '?')} | {record.get('label') or record.get('job_id', '')}"


class Catalog:
    """Own per-view selection and paging; only explicit refresh/inspect performs I/O."""

    views = ("Books", "Authors", "Stores", "Jobs")

    def __init__(self, browser: WindowedBrowser) -> None:
        self.browser = browser
        self.view = "Books"
        self.pages = {name: CatalogPage() for name in self.views}
        self.stores: list[dict[str, Any]] | None = None

    @property
    def page(self) -> CatalogPage:
        return self.pages[self.view]

    @property
    def size(self) -> int:
        return max(1, min(1000, self.browser.page_size))

    def query(self, name: str, payload: dict[str, Any]) -> dict[str, Any]:
        if not self.browser.supports_core_queries():
            raise RuntimeError(
                "This view requires Core queries; the command console remains available."
            )
        return self.browser.execute_core_query(name, payload=payload)

    def select_view(self, view: str) -> None:
        self.view = view
        if not self.page.loaded:
            self.refresh()

    def _fetch(self, *, refresh_stores: bool) -> tuple[list[dict[str, Any]], int]:
        page = self.page
        payload = {"offset": page.offset, "limit": self.size, "text": page.text}
        if self.view == "Books":
            result = self.query("browse.works", payload)
        elif self.view == "Authors":
            result = self.query(
                "browse.category.items", {**payload, "category": "authors"}
            )
        elif self.view == "Jobs":
            result = self.query(
                "jobs.list", {"offset": page.offset, "limit": self.size}
            )
            records = result.get("jobs", [])
            return records, int(result.get("total", result.get("count", len(records))))
        else:
            if refresh_stores or self.stores is None:
                self.stores = self.query("storage.stores.list", {"refresh": False})[
                    "stores"
                ]
            records = sorted(
                self.stores or [],
                key=lambda row: record_label("Stores", row).casefold(),
            )
            records = [
                row
                for row in records
                if page.text.casefold() in record_label("Stores", row).casefold()
            ]
            return records[page.offset : page.offset + self.size], len(records)
        return result["records"], int(result["total_count"])

    def refresh(self, *, refresh_stores: bool = True) -> None:
        page = self.page
        selected = self.selected_record()
        previous_key = record_key(self.view, selected) if selected else None
        try:
            records, total = self._fetch(refresh_stores=refresh_stores)
            if not records and page.offset and total:
                page.offset = ((total - 1) // self.size) * self.size
                records, total = self._fetch(refresh_stores=False)
            page.records, page.total = records, total
            page.selected = next(
                (
                    index
                    for index, row in enumerate(records)
                    if record_key(self.view, row) == previous_key
                ),
                0,
            )
            if page.detail_key != previous_key or not any(
                record_key(self.view, row) == page.detail_key for row in records
            ):
                page.details, page.detail_key = [], None
            elif page.detail_key is not None:
                self.inspect()
            page.error = ""
        except Exception as exc:
            page.error = f"STALE / unavailable: {type(exc).__name__}: {exc}"
        page.loaded = True

    def selected_record(self) -> dict[str, Any] | None:
        page = self.page
        return (
            page.records[page.selected]
            if 0 <= page.selected < len(page.records)
            else None
        )

    def move(self, amount: int) -> None:
        self.page.selected = max(
            0, min(len(self.page.records) - 1, self.page.selected + amount)
        )

    def turn_page(self, amount: int) -> None:
        target = max(0, self.page.offset + amount * self.size)
        if target != self.page.offset and target < self.page.total:
            self.page.offset = target
            self.refresh(refresh_stores=False)

    def search(self, text: str) -> None:
        self.page.text, self.page.offset = text, 0
        self.refresh(refresh_stores=False)

    def inspect(self) -> str | None:
        record = self.selected_record()
        if record is None:
            return None
        try:
            value = record
            if self.view == "Books":
                value = self.query("browse.work", {"work_id": record["work_id"]})
            elif self.view == "Stores":
                value = self.query("storage.store.get", {"store": record["store_uuid"]})
            self.page.details = detail_lines(value)
            self.page.detail_key = record_key(self.view, record)
        except Exception as exc:
            self.page.details = [f"Inspection unavailable: {type(exc).__name__}: {exc}"]
        return str(record["job_id"]) if self.view == "Jobs" else None

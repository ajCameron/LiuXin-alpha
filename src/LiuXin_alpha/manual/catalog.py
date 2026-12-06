"""An offline manual assembled from built-in guides and passive plugin topics."""

import json
import re
from collections import Counter
from dataclasses import dataclass, replace
from importlib import metadata
from pathlib import Path
from urllib.parse import unquote

from liuxin_alpha_plugins.registry import (
    PluginDescription,
    PluginRegistration,
    RegistrySnapshot,
)
from liuxin_alpha_plugins.registry.extensions import ExtensionPoint, bind_extensions
from liuxin_alpha_plugins.registry.resources import PackageResources

CONTRACT = "liuxin.manual.topic.v1"
ROOT_POINT = ExtensionPoint("liuxin.manual.topics", CONTRACT)
MAX_PAGE_BYTES = 256 * 1024
_TOKEN = re.compile(r"[a-z][a-z0-9]*(?:[.-][a-z0-9]+)*\Z")


@dataclass(frozen=True, slots=True)
class ManualTopic:
    """A readable topic with captured package provenance and chapter ownership."""

    topic: str
    kind: str
    title: str
    summary: str
    keywords: tuple[str, ...]
    parent: str | None
    contribution: str
    package: str
    version: str | None
    enabled: bool | None


def _text(value: object) -> str:
    if not isinstance(value, str):
        raise ValueError("Manual text must be a string")
    value.encode("utf-8")
    if any(
        ord(char) < 32 and char not in "\n\t" or 127 <= ord(char) < 160
        for char in value
    ):
        raise ValueError("Manual text contains terminal control characters")
    return value


def _bundled() -> tuple[PluginRegistration, ...]:
    try:
        version = metadata.version("liuxin-alpha")
    except metadata.PackageNotFoundError:
        version = None

    definitions = (
        (
            "manual",
            "Using the manual",
            "Find and read installed documentation offline.",
            "manual.md",
        ),
        ("plugins", "Plugins", "Install packages and extend LiuXin.", None),
        (
            "plugins.installation",
            "Installing and upgrading plugins",
            "Plan, stage, activate and roll back package generations.",
            "plugins-installation.md",
        ),
        (
            "plugins.extensions",
            "Extending commands and documentation",
            "Discover command groups and package-supplied manual topics.",
            "plugins-extensions.md",
        ),
    )
    resources = PackageResources(
        Path(__file__).resolve().parents[2],
        frozenset(
            "LiuXin_alpha/manual/pages/" + file for _, _, _, file in definitions if file
        ),
    )
    rows = []
    for topic, title, summary, file in definitions:
        data = {
            "topic": topic,
            "kind": "page" if file else "section",
            "title": title,
            "summary": summary,
        }
        spec = {
            "id": topic,
            "point": "liuxin.manual.plugins"
            if topic.startswith("plugins.")
            else ROOT_POINT.id,
            "contract": CONTRACT,
            "data": data,
        }
        if file:
            data["file"] = "LiuXin_alpha.manual:pages/" + file
        else:
            spec["provides"] = [{"id": "liuxin.manual.plugins", "contract": CONTRACT}]
        rows.append(
            PluginRegistration(
                PluginDescription(
                    "manual:" + topic,
                    topic,
                    "extension",
                    parent_id="distribution:liuxin-alpha",
                    version=version,
                    enabled=True,
                ),
                descriptor_json=json.dumps(spec),
                resources=resources,
            )
        )
    return tuple(rows)


def _validate(row: PluginRegistration, spec: dict) -> None:
    if (
        spec["contract"] != CONTRACT
        or row.implementation is not None
        or spec.get("implementation") is not None
    ):
        raise ValueError("Manual topics require the supported data-only contract")
    data = spec["data"]
    if set(data) - {"topic", "kind", "title", "summary", "keywords", "file"}:
        raise ValueError("Unknown manual topic fields")
    topic = data.get("topic")
    if not isinstance(topic, str) or len(topic) > 160 or not _TOKEN.fullmatch(topic):
        raise ValueError("Invalid manual topic name")
    if not _text(data.get("title")).strip():
        raise ValueError("Manual title must not be empty")
    _text(data.get("summary", ""))
    keywords = data.get("keywords", [])
    if (
        not isinstance(keywords, list)
        or len(keywords) > 32
        or any(not _text(word).strip() for word in keywords)
    ):
        raise ValueError("Invalid manual keywords")
    points = spec.get("provides", [])
    if data.get("kind") == "section":
        if len(points) != 1 or points[0]["contract"] != CONTRACT or "file" in data:
            raise ValueError("A manual section exposes one topic point and has no file")
    elif data.get("kind") == "page":
        if points or row.resources is None or not isinstance(data.get("file"), str):
            raise ValueError(
                "A manual page needs an owned Markdown file and no child points"
            )
        row.resources.path(data["file"], suffix=".md")
    else:
        raise ValueError("Manual topic kind must be page or section")


class ManualCatalog:
    """Capture topics without reading their bodies or importing plugin packages.

    Documentation stays readable regardless of execution enablement. The original
    declaration's desired state is reported; ownership and contract errors still
    prevent binding. Built-in guides survive malformed/competing plugin topics.
    """

    def __init__(self, snapshot: RegistrySnapshot | None = None):
        snapshot = snapshot or RegistrySnapshot()
        bundled = _bundled()
        reserved_topics = {row.description.name for row in bundled}
        reserved_points = {ROOT_POINT.id, "liuxin.manual.plugins"}
        candidates = list(bundled)
        specs = {
            row.description.id: json.loads(row.descriptor_json or "{}")
            for row in bundled
        }
        self._diagnostics: dict[str, str] = {}
        for row in snapshot.registrations:
            if row.description.family != "extension":
                continue
            identity = row.description.id
            if row.descriptor_json is None:
                if row.description.reason:
                    self._diagnostics[identity] = row.description.reason
                continue
            try:
                spec = json.loads(row.descriptor_json)
                if (
                    not spec["contract"].startswith("liuxin.manual.topic.")
                    and spec["point"] not in reserved_points
                ):
                    continue
                _validate(row, spec)
                if (
                    identity.startswith("manual:")
                    or spec["data"]["topic"] in reserved_topics
                    or any(
                        point["id"] in reserved_points
                        for point in spec.get("provides", [])
                    )
                ):
                    raise ValueError(
                        "Manual topic or extension point is reserved by LiuXin"
                    )
                specs[identity] = spec
                candidates.append(row)
            except (
                ValueError,
                TypeError,
                KeyError,
                AttributeError,
                OSError,
                RuntimeError,
            ) as error:
                self._diagnostics[identity] = str(error)[:240]
        counts = Counter(
            specs[row.description.id]["data"]["topic"] for row in candidates
        )
        retained = []
        for row in candidates:
            identity = row.description.id
            if counts[specs[identity]["data"]["topic"]] > 1:
                self._diagnostics[identity] = "Duplicate manual topic name"
            else:
                retained.append(row)
        originals = {row.description.id: row for row in retained}
        # This is a content reader, not execution admission. Disabled commands or
        # documentation declarations must not hide their troubleshooting guides.
        bindings = bind_extensions(
            RegistrySnapshot(
                registrations=tuple(
                    replace(row, description=replace(row.description, enabled=True))
                    for row in retained
                )
            ),
            (ROOT_POINT,),
        )
        self._topics: dict[str, ManualTopic] = {}
        self._pages: dict[str, tuple[PackageResources, str]] = {}
        by_contribution = {}
        for binding in bindings:
            identity = binding.registration.description.id
            if binding.reason:
                self._diagnostics[identity] = binding.reason
                continue
            row = originals[identity]
            data = specs[identity]["data"]
            topic = data["topic"]
            parent = by_contribution.get(binding.owner_id)
            if binding.owner_id is not None and (
                parent is None or not topic.startswith(parent.topic + ".")
            ):
                self._diagnostics[identity] = (
                    "Topic must be beneath its available manual section"
                )
                continue
            entry = ManualTopic(
                topic,
                data["kind"],
                data["title"],
                data.get("summary", ""),
                tuple(data.get("keywords", [])),
                parent.topic if parent else None,
                identity,
                unquote(
                    (row.description.parent_id or "").removeprefix("distribution:")
                ),
                row.description.version,
                False
                if parent and parent.enabled is False
                else row.description.enabled,
            )
            self._topics[topic] = entry
            by_contribution[identity] = entry
            if data["kind"] == "page":
                assert row.resources is not None
                self._pages[topic] = (row.resources, data["file"])

    @property
    def diagnostics(self) -> tuple[tuple[str, str], ...]:
        """Report binding errors and any body-read errors observed by this reader."""
        return tuple(sorted(self._diagnostics.items()))

    def describe(self, topic: str) -> ManualTopic:
        """Find a stable topic identity without opening its Markdown resource."""
        try:
            return self._topics[topic]
        except KeyError:
            raise ValueError(
                f"Unknown manual topic: {topic}. Use 'liuxin manual list'."
            ) from None

    def topics(self, *, section: str | None = None) -> tuple[ManualTopic, ...]:
        """List all topics, or one section's immediate children, in name order."""
        if section is not None and self.describe(section).kind != "section":
            raise ValueError("The selected topic is not a manual section")
        return tuple(
            topic
            for _, topic in sorted(self._topics.items())
            if section is None or topic.parent == section
        )

    def read(self, topic: str) -> str:
        """Read bounded UTF-8 Markdown or generate a chapter's contents listing."""
        entry = self.describe(topic)
        if entry.kind == "section":
            return (
                "# "
                + entry.title
                + "\n\n"
                + entry.summary
                + "\n\n"
                + "\n".join(
                    f"- {child.topic}: {child.title}"
                    for child in self.topics(section=topic)
                )
                + "\n"
            )
        resources, location = self._pages[topic]
        try:
            return _text(
                resources.read_text(
                    location, suffix=".md", max_bytes=MAX_PAGE_BYTES
                ).replace("\r\n", "\n")
            )
        except (ValueError, OSError, RuntimeError) as error:
            reason = "Manual page cannot be read: " + str(error)[:240]
            self._diagnostics[entry.contribution] = reason
            raise ValueError(reason) from error

    def search(self, query: str, *, limit: int = 20) -> tuple[ManualTopic, ...]:
        """Match all case-insensitive terms in metadata or literal page content."""
        terms = query.casefold().split()
        if not terms or len(query) > 1000 or not 1 <= limit <= 1000:
            raise ValueError(
                "Search needs 1–1000 characters and a limit from 1 to 1000"
            )
        found = []
        for topic in self.topics():
            text = " ".join(
                (topic.topic, topic.title, topic.summary, *topic.keywords)
            ).casefold()
            if not all(term in text for term in terms):
                try:
                    text += "\n" + self.read(topic.topic).casefold()
                except ValueError:
                    continue
            if all(term in text for term in terms):
                found.append(topic)
                if len(found) == limit:
                    break
        return tuple(found)

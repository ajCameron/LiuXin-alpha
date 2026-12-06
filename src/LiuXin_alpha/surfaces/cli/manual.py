"""Read installed manual content without executing plugin implementations."""

import argparse
import json
import sys
from dataclasses import asdict


def cmd_manual(args: argparse.Namespace) -> int:
    """Capture local documentation, then list, search or read it as text or JSON."""
    from liuxin_alpha_plugins.registry import RegistrySnapshot

    from LiuXin_alpha.manual.catalog import ManualCatalog
    from LiuXin_alpha.surfaces.cli.extensions import capture_declarations

    warnings = []
    try:
        snapshot, _ = capture_declarations(
            system_root=getattr(args, "system_root", None),
            profile=getattr(args, "profile", None),
        )
    except Exception as error:
        snapshot = RegistrySnapshot()
        warnings.append("Plugin manual topics unavailable: " + str(error))
    manual = ManualCatalog(snapshot)
    body = None
    try:
        if args.manual_action == "show":
            topic = manual.describe(args.topic)
            body = manual.read(args.topic)
            value = {
                "topic": asdict(topic),
                "content_type": "text/markdown",
                "content": body,
            }
            topics = (topic,)
        else:
            topics = (
                manual.search(" ".join(args.query), limit=args.limit)
                if args.manual_action == "search"
                else manual.topics(section=args.section)
            )
            value = {"topics": [asdict(topic) for topic in topics]}
    except ValueError:
        for warning in warnings:
            print(warning, file=sys.stderr)
        for identity, reason in manual.diagnostics:
            print(f"Manual contribution {identity}: {reason}", file=sys.stderr)
        raise
    warnings.extend(
        f"Manual contribution {identity}: {reason}"
        for identity, reason in manual.diagnostics
    )
    if args.json:
        print(json.dumps({**value, "warnings": warnings}, ensure_ascii=True, indent=2))
    else:
        if body is not None:
            topic = topics[0]
            print(
                f"Topic: {topic.topic} | Package: {topic.package} {topic.version or ''}".rstrip()
            )
            if topic.enabled is False:
                print(
                    "This documentation contribution is disabled; its text remains available."
                )
            print()
            print(body, end="" if body.endswith("\n") else "\n")
        else:
            print("TOPIC | TITLE | PACKAGE")
            for topic in topics:
                label = " [disabled]" if topic.enabled is False else ""
                print(
                    f"{topic.topic} | {topic.title} | {topic.package} {topic.version or ''}{label}".rstrip()
                )
            if not topics:
                print("No manual topics matched.")
        for warning in warnings:
            print(warning, file=sys.stderr)
    return 0


def build_manual_parser(subparsers: argparse._SubParsersAction) -> None:
    """Add manual navigation without discovering packages or reading any pages."""
    parser = subparsers.add_parser(
        "manual", help="Read and search the installed offline manual."
    )
    parser.set_defaults(
        handler=cmd_manual, manual_action="list", section=None, json=False
    )
    parser.add_argument("--json", action="store_true", default=argparse.SUPPRESS)
    commands = parser.add_subparsers(dest="manual_command")
    for action in ("list", "show", "search"):
        child = commands.add_parser(
            action,
            help={
                "list": "List installed topics.",
                "show": "Read a topic or chapter.",
                "search": "Search topic text and keywords.",
            }[action],
        )
        child.set_defaults(manual_action=action)
        child.add_argument("--json", action="store_true", default=argparse.SUPPRESS)
        if action == "list":
            child.add_argument(
                "--section", help="List the immediate children of this chapter."
            )
        elif action == "show":
            child.add_argument("topic")
        else:
            child.add_argument("query", nargs="+")
            child.add_argument(
                "--limit",
                type=int,
                default=20,
                help="Maximum matches, from 1 to 1000 (default: 20).",
            )

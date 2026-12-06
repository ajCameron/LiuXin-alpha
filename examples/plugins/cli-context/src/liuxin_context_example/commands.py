"""Use only the plugin SDK; the host supplies persistence and Core sessions."""

import argparse
import json

from liuxin_alpha_plugins.cli import CliCommandContext


def inspect(args: argparse.Namespace, context: CliCommandContext) -> int:
    """Read local settings, optionally update them or query the selected Core."""
    if args.set_count is not None:
        context.preferences.set("count", args.set_count)
        context.preferences.refresh()
    result = {
        "contribution": context.contribution_id,
        "version": context.distribution_version,
        "count": context.preferences.get("count"),
        "data_dir": str(context.data_dir),
        "cache_dir": str(context.cache_dir),
    }
    if args.health:
        result["health"] = context.open_core().query("health", {})
    context.logger.info("Example inspection completed")
    print(json.dumps(result, sort_keys=True))
    return 0

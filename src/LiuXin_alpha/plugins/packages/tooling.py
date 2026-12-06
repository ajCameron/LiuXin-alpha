"""Use the current interpreter's isolated pip, keeping base packages immutable."""

import json
import os
import subprocess
import sys

from LiuXin_alpha.plugins.management.models import PluginManagementError

_ENVIRONMENT = """
import importlib.metadata as m, json, platform, re, sys
versions, modules = {}, set(sys.stdlib_module_names)
for dist in m.distributions():
    name = re.sub(r"[-_.]+", "-", dist.metadata["Name"]).lower()
    if name in versions and versions[name] != dist.version:
        raise RuntimeError("Ambiguous base distribution: " + name)
    versions[name] = dist.version
    for path in dist.files or ():
        part = str(path).split("/")[0]
        if part and not part.startswith(".") and not part.endswith((".dist-info", ".egg-info", ".data")):
            modules.add(part.split(".")[0])
print(json.dumps({"versions": versions, "modules": sorted(modules),
    "python": [sys.version, sys.prefix, platform.system(), platform.machine()]}))
"""


def _run(arguments, *, pip=False):
    env = {
        key: value
        for key, value in os.environ.items()
        if not key.startswith(("PIP_", "PYTHON"))
    }
    env["PIP_CONFIG_FILE"] = os.devnull
    env["PYTHONDONTWRITEBYTECODE"] = "1"
    command = [sys.executable, "-I", "-B", *arguments]
    try:
        result = subprocess.run(
            command, env=env, capture_output=True, text=True, timeout=600, check=False
        )
    except subprocess.TimeoutExpired:
        raise PluginManagementError(
            "Package tooling timed out; no generation was selected.",
            "plugin_install_failed",
        ) from None
    if result.returncode:
        if pip and "No module named pip" in result.stderr:
            raise PluginManagementError(
                "Package installation requires liuxin-alpha[plugin-install] in the base environment.",
                "plugin_tooling_unavailable",
            )
        # Pip output can contain credentials from transitive requirement URLs.
        raise PluginManagementError(
            "Package tooling failed. Check wheel availability, Python compatibility and conflicts with the pinned base environment.",
            "plugin_resolution_failed" if pip else "plugin_environment_unavailable",
        )
    return result.stdout


def environment():
    return json.loads(_run(["-c", _ENVIRONMENT]))


def pip(*arguments):
    # Pip builds source distributions in child processes. Explicit URL requirements
    # can otherwise bypass binary preference in some pip versions. Refuse all child
    # execution in this tooling process, including build backends and keyring helpers.
    script = """
import runpy, sys
def audit(event, args):
    if event in ("subprocess.Popen", "os.system", "os.exec", "os.posix_spawn", "os.fork", "os.forkpty"):
        raise PermissionError("Managed wheel installation forbids child execution")
sys.addaudithook(audit)
sys.argv[0] = "pip"
runpy.run_module("pip", run_name="__main__")
"""
    return _run(
        [
            "-c",
            script,
            "--isolated",
            "--disable-pip-version-check",
            "--no-input",
            "--no-cache-dir",
            "--keyring-provider",
            "disabled",
            *map(str, arguments),
        ],
        pip=True,
    )

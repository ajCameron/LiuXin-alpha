"""Plan, stage and select complete wheel generations with durable receipts."""

import json
import os
import re
import shutil
import tempfile
from pathlib import Path
from typing import Any
from urllib.parse import unquote, urlsplit
from urllib.request import urlopen

from LiuXin_alpha.plugins.management.models import PluginManagementError
from LiuXin_alpha.utils.local_paths import file_uri_path

from . import tooling, wheels
from .store import Store, digest, sync_directory, sync_tree


def public(value: dict[str, Any]) -> dict[str, Any]:
    """Keep verification inventories internal; return useful review evidence."""
    return {
        key: (
            [
                {k: v for k, v in item.items() if k not in ("files", "modules")}
                for item in item_value
            ]
            if key == "artifacts"
            else item_value
        )
        for key, item_value in value.items()
        if key != "files"
    }


class PackageService:
    """A scope-local installer; every mutation requires a stable command identity."""

    def __init__(self, components: str | Path) -> None:
        self.store = Store(components)
        self.components = Path(components).resolve()

    def status(self) -> dict[str, Any]:
        from .runtime import captured

        state = self.store.state()
        active = captured(self.components)
        return {
            **state,
            "process_generation": active,
            "restart_required": active != state["selected"],
            "installed": [
                public(self.store.generation(key)) for key in state["generations"]
            ],
        }

    def plan(self, identity: str) -> dict[str, Any]:
        value = self.store.read("plan:" + identity)
        if value is None:
            raise PluginManagementError(
                "Unknown installation plan.", "plugin_unavailable"
            )
        return public(value)

    def change(
        self, operation: str, payload: dict[str, Any], command_id: str
    ) -> dict[str, Any]:
        if (
            not isinstance(command_id, str)
            or not command_id
            or len(command_id) > 200
            or "\0" in command_id
        ):
            raise PluginManagementError("A valid command ID is required.")
        if operation not in ("plan", "apply", "activate", "rollback"):
            raise PluginManagementError("Unknown package operation.")
        fields = {
            "plan": {"wheel", "package", "remove", "offline", "wheelhouse"},
            "apply": {"plan_id", "expected_revision"},
            "activate": {"generation_id", "expected_revision"},
            "rollback": {"generation_id", "expected_revision"},
        }[operation]
        if not isinstance(payload, dict) or set(payload) - fields:
            raise PluginManagementError("Unknown package command field.")
        for key, value in payload.items():
            if key == "expected_revision":
                continue
            if key == "offline":
                if type(value) is not bool:
                    raise PluginManagementError("offline must be a boolean.")
            elif (
                not isinstance(value, str)
                or not value
                or len(value) > 8192
                or "\0" in value
            ):
                raise PluginManagementError(
                    "Package identifiers and paths must be nonempty strings."
                )
        required = "plan_id" if operation == "apply" else "generation_id"
        if operation != "plan" and required not in payload:
            raise PluginManagementError("Missing " + required + ".")
        fingerprint = digest({"operation": "packages." + operation, "payload": payload})
        replay = self.store.policy.replay(command_id, fingerprint)
        if replay is not None:
            return replay
        # Serialize the snapshot, publication and receipt. Readers keep seeing the
        # previous committed state while pip stages an isolated directory.
        with self.store.transaction() as db:
            row = db.execute(
                "SELECT fingerprint, receipt FROM commands WHERE id=?", (command_id,)
            ).fetchone()
            if row:
                if row[0] != fingerprint:
                    raise PluginManagementError(
                        "Command identity already names different input.",
                        "command_conflict",
                    )
                if row[1]:
                    return {**json.loads(row[1]), "replayed": True}
                raise PluginManagementError(
                    "A prior command with this identity is pending.", "command_pending"
                )
            state = self.store.state(db)
            if operation != "plan":
                expected = payload.get("expected_revision")
                if type(expected) is not int or expected != state["revision"]:
                    raise PluginManagementError(
                        "Package state changed; inspect the current revision before retrying.",
                        "plugin_revision_conflict",
                    )
            if operation == "plan":
                result = self._plan(payload, state, db)
            elif operation == "apply":
                result = self._apply(payload, state, db)
            else:
                result = self._select(operation, payload, state, db)
            receipt = {
                **result,
                "command_id": command_id,
                "operation": "packages." + operation,
                "state": "succeeded",
                "replayed": False,
            }
            db.execute(
                "INSERT INTO commands VALUES (?, ?, ?, ?, ?)",
                (
                    command_id,
                    "packages",
                    fingerprint,
                    json.dumps(payload),
                    json.dumps(receipt),
                ),
            )
            return receipt

    def _cache(self, source, expected=None):
        info = wheels.inspect(source)
        if expected is not None and info["sha256"] != expected:
            raise PluginManagementError(
                "Downloaded wheel hash does not match the plan.", "plugin_hash_mismatch"
            )
        target = self.store.root / "wheels" / info["sha256"] / info["filename"]
        target.parent.mkdir(parents=True, exist_ok=True)
        if not target.exists() or wheels.sha256(target) != info["sha256"]:
            fd, temporary = tempfile.mkstemp(dir=target.parent)
            try:
                with os.fdopen(fd, "wb") as output, open(source, "rb") as input_file:
                    shutil.copyfileobj(input_file, output)
                    output.flush()
                    os.fsync(output.fileno())
                if wheels.sha256(temporary) != info["sha256"]:
                    raise PluginManagementError(
                        "Wheel changed while being cached.", "plugin_hash_mismatch"
                    )
                os.replace(temporary, target)
                sync_directory(target.parent)
            finally:
                Path(temporary).unlink(missing_ok=True)
        return info

    def _wheel(self, info):
        return self.store.root / "wheels" / info["sha256"] / info["filename"]

    def _download(self, item, temporary):
        download = item["download_info"]
        url = download["url"]
        parsed = urlsplit(url)
        expected = download.get("archive_info", {}).get("hashes", {}).get("sha256")
        if not expected or not re.fullmatch("[0-9a-f]{64}", expected):
            raise PluginManagementError(
                "Resolution did not supply a pinned SHA-256 for every wheel.",
                "plugin_hash_mismatch",
            )
        if parsed.username or parsed.password or parsed.scheme not in ("file", "https"):
            raise PluginManagementError(
                "Managed artifacts must use local files or HTTPS without embedded credentials."
            )
        filename = Path(unquote(parsed.path)).name
        if not filename.endswith(".whl"):
            raise PluginManagementError(
                "Only wheels can be installed.", "plugin_invalid_wheel"
            )
        if parsed.scheme == "file":
            if parsed.netloc:
                raise PluginManagementError("Remote file URLs are unsupported.")
            source = Path(file_uri_path(parsed.path))
        else:
            source = temporary / filename
            with urlopen(url, timeout=30) as response, source.open("wb") as output:
                if urlsplit(response.geturl()).scheme != "https":
                    raise PluginManagementError(
                        "Artifact download redirected outside HTTPS."
                    )
                total = 0
                while block := response.read(1024 * 1024):
                    total += len(block)
                    if total > wheels.MAX_WHEEL_BYTES:
                        raise PluginManagementError(
                            "Wheel download exceeds the size limit."
                        )
                    output.write(block)
        info = self._cache(source, expected)
        if (
            info["name"] != wheels.name(item["metadata"]["name"])
            or info["version"] != item["metadata"]["version"]
        ):
            raise PluginManagementError(
                "Resolved metadata differs from the wheel.", "plugin_invalid_wheel"
            )
        return {**info, "origin": url}

    def _plan(self, payload, state, db):
        try:
            from packaging.requirements import Requirement
        except ImportError:
            raise PluginManagementError(
                "Package installation requires liuxin-alpha[plugin-install].",
                "plugin_tooling_unavailable",
            ) from None

        if set(payload) - {"wheel", "package", "remove", "offline", "wheelhouse"}:
            raise PluginManagementError("Unknown package plan field.")
        if sum(bool(payload.get(key)) for key in ("wheel", "package", "remove")) != 1:
            raise PluginManagementError(
                "Select exactly one wheel, exact package version, or package to remove."
            )
        previous = (
            self.store.generation(state["selected"], db)
            if state["selected"]
            else {"roots": {}, "artifacts": []}
        )
        roots = dict(previous["roots"])
        prior = {item["name"]: item for item in previous["artifacts"]}
        new_info = None
        if payload.get("remove"):
            key = wheels.name(payload["remove"])
            if key not in roots:
                raise PluginManagementError(
                    "Only an explicitly installed managed root can be removed."
                )
            del roots[key]
        elif payload.get("wheel"):
            path = Path(payload["wheel"]).resolve()
            new_info = self._cache(path)
            key = new_info["name"]
            roots[key] = {
                "requirement": key + "==" + new_info["version"],
                "extras": [],
                "origin": path.as_uri(),
            }
            prior[key] = new_info
        else:
            req = Requirement(payload["package"])
            specs = tuple(req.specifier)
            if (
                req.url
                or req.marker
                or len(specs) != 1
                or specs[0].operator != "=="
                or "*" in specs[0].version
            ):
                raise PluginManagementError(
                    "Public packages require an exact name==version (optionally with extras)."
                )
            key = wheels.name(req.name)
            roots[key] = {
                "requirement": str(req),
                "extras": sorted(req.extras),
                "origin": "https://pypi.org/simple",
            }
            prior.pop(key, None)
        base = tooling.environment()
        if any(key in base["versions"] for key in roots):
            raise PluginManagementError(
                "This package is already part of the base environment; manage it externally.",
                "plugin_base_conflict",
            )
        self.store.root.mkdir(parents=True, exist_ok=True)
        with tempfile.TemporaryDirectory(
            prefix="plan-", dir=self.store.root
        ) as directory:
            temporary = Path(directory)
            constraints = temporary / "base.txt"
            constraints.write_text(
                "\n".join(
                    key + "==" + value
                    for key, value in sorted(base["versions"].items())
                )
            )
            requirements = []
            for key, root in roots.items():
                if key in prior:
                    info = prior[key]
                    if wheels.sha256(self._wheel(info)) != info["sha256"]:
                        raise PluginManagementError(
                            "A retained wheel changed; restore it before replanning.",
                            "plugin_hash_mismatch",
                        )
                    suffix = (
                        "[" + ",".join(root["extras"]) + "]" if root["extras"] else ""
                    )
                    requirements.append(
                        key + suffix + " @ " + self._wheel(info).as_uri()
                    )
                else:
                    requirements.append(root["requirement"])
            report = temporary / "report.json"
            args = [
                "install",
                "--dry-run",
                "--report",
                report,
                "--only-binary=:all:",
                "--no-build-isolation",
                "--constraint",
                constraints,
                "--upgrade",
                "--upgrade-strategy",
                "only-if-needed",
                "--timeout",
                "30",
                "--retries",
                "0",
            ]
            for info in prior.values():
                path = self._wheel(info)
                # Root inputs are verified above. Ignore damaged optional cache
                # candidates so replacing/removing a damaged root can repair scope.
                if path.is_file() and wheels.sha256(path) == info["sha256"]:
                    args.extend(["--find-links", path.parent.as_uri()])
            if payload.get("offline"):
                args.append("--no-index")
            else:
                args.extend(["--index-url", "https://pypi.org/simple"])
            if payload.get("wheelhouse"):
                wheelhouse = Path(payload["wheelhouse"]).resolve()
                if not wheelhouse.is_dir():
                    raise PluginManagementError(
                        "Wheelhouse must be an existing local directory."
                    )
                args.extend(["--find-links", wheelhouse.as_uri()])
            if requirements:
                tooling.pip(*args, *requirements)
                resolved = json.loads(report.read_text())
                if resolved.get("version") != "1":
                    raise PluginManagementError("Unsupported pip installation report.")
                artifacts = [
                    self._download(item, temporary) for item in resolved["install"]
                ]
            else:
                artifacts = []
        occupied = {module.casefold() for module in base["modules"]} | {
            "liuxin_alpha",
            "past",
        }
        names = set()
        for item in artifacts:
            retained = prior.get(item["name"])
            if retained and retained["sha256"] == item["sha256"]:
                item["origin"] = retained.get("origin") or roots[item["name"]]["origin"]
            if (
                item["name"] in base["versions"]
                or item["name"] in names
                or occupied.intersection(
                    module.casefold() for module in item["modules"]
                )
            ):
                raise PluginManagementError(
                    "A wheel conflicts with the base environment or another managed package.",
                    "plugin_base_conflict",
                )
            names.add(item["name"])
            occupied.update(module.casefold() for module in item["modules"])
            if item["name"] in roots:
                roots[item["name"]]["version"] = item["version"]
        if not set(roots).issubset(names):
            raise PluginManagementError(
                "Resolver omitted an explicitly requested managed package.",
                "plugin_resolution_failed",
            )
        wheels.closure(artifacts, roots, base)
        before = {item["name"]: item["version"] for item in previous["artifacts"]}
        after = {item["name"]: item["version"] for item in artifacts}
        value = {
            "revision": state["revision"],
            "base": digest(base),
            "roots": roots,
            "artifacts": sorted(artifacts, key=lambda item: item["name"]),
            "previous": state["selected"],
            "changes": [
                {"name": key, "from": before.get(key), "to": after.get(key)}
                for key in sorted(before.keys() | after.keys())
                if before.get(key) != after.get(key)
            ],
            "effective": "explicit activation, then process restart",
        }
        identity = digest(value)
        value["plan_id"] = identity
        self.store.write(db, "plan:" + identity, value)
        return public(value)

    def _apply(self, payload, state, db):
        plan = self.store.read("plan:" + payload["plan_id"], db)
        if plan is None:
            raise PluginManagementError("Unknown installation plan.")
        if plan["revision"] != state["revision"]:
            raise PluginManagementError(
                "Installation plan is stale; create a new plan.",
                "plugin_revision_conflict",
            )
        base = tooling.environment()
        if digest(base) != plan["base"]:
            raise PluginManagementError(
                "The base environment changed; create a new plan.",
                "plugin_environment_changed",
            )
        for item in plan["artifacts"]:
            if wheels.sha256(self._wheel(item)) != item["sha256"]:
                raise PluginManagementError(
                    "A planned wheel changed; create a new plan.",
                    "plugin_hash_mismatch",
                )
        generation = {**plan, "generation_id": plan["plan_id"]}
        target = self.store.generation_path(generation)
        target.parent.mkdir(parents=True, exist_ok=True)
        # A crash may leave a fully published but uncommitted directory. It is never
        # selected; rebuild it under this writer transaction before recording it.
        if target.exists():
            shutil.rmtree(target)
        with tempfile.TemporaryDirectory(
            prefix="stage-", dir=target.parent
        ) as directory:
            stage = Path(directory)
            site = stage / "site-packages"
            site.mkdir()
            requirements = stage / "requirements.txt"
            requirements.write_text(
                "\n".join(
                    self._wheel(item).as_uri() + " --hash=sha256:" + item["sha256"]
                    for item in plan["artifacts"]
                )
            )
            if plan["artifacts"]:
                tooling.pip(
                    "install",
                    "--target",
                    site,
                    "--no-deps",
                    "--no-index",
                    "--only-binary=:all:",
                    "--require-hashes",
                    "--no-compile",
                    "--requirement",
                    requirements,
                )
            for artifact in plan["artifacts"]:
                for filename, expected in artifact["files"].items():
                    installed = site / filename
                    if not installed.is_file() or wheels.sha256(installed) != expected:
                        raise PluginManagementError(
                            "Installed files differ from the reviewed wheels.",
                            "plugin_generation_damaged",
                        )
            requirements.unlink()
            generation["files"] = wheels.tree_files(stage)
            (stage / "generation.json").write_text(
                json.dumps(generation, sort_keys=True)
            )
            sync_tree(stage)
            os.replace(stage, target)
            sync_directory(target.parent)
        self.store.write(db, "generation:" + generation["generation_id"], generation)
        state["generations"].append(generation["generation_id"])
        state.update(
            pending=generation["generation_id"], revision=state["revision"] + 1
        )
        self.store.write(db, "state", state)
        return {
            "generation_id": generation["generation_id"],
            "revision": state["revision"],
            "selected": state["selected"],
            "effective": "staged; explicit activation and process restart required",
        }

    def _select(self, operation, payload, state, db):
        identity = payload["generation_id"]
        generation = self.store.generation(identity, db)
        if operation == "rollback" and identity == state["selected"]:
            raise PluginManagementError(
                "Select a different retained generation for rollback."
            )
        if generation["base"] != digest(tooling.environment()):
            raise PluginManagementError(
                "The base environment changed; this generation cannot be selected.",
                "plugin_environment_changed",
            )
        wheels.verify_tree(self.store.generation_path(generation), generation["files"])
        state.update(selected=identity, pending=None, revision=state["revision"] + 1)
        self.store.write(db, "state", state)
        return {
            "generation_id": identity,
            "revision": state["revision"],
            "effective": "process restart required",
        }

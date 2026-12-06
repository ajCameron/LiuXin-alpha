"""Build tiny standards-compliant test wheels without invoking a build backend."""

import base64
import csv
import hashlib
import io
import zipfile

import pytest


@pytest.fixture
def wheel(tmp_path):
    def build(
        version="1.0", *, name="managed-demo", requires=(), files=None, marker=None
    ):
        distribution = name.replace("-", "_")
        metadata_dir = f"{distribution}-{version}.dist-info"
        code = f"VERSION = {version!r}\n"
        if marker:
            code += (
                f"from pathlib import Path\nPath({str(marker)!r}).write_text(VERSION)\n"
            )
        code += "from LiuXin_alpha.plugins.provider_host import ProviderPlugin\nfrom LiuXin_alpha.plugins.provider_builtins import local_files\nplugin = ProviderPlugin('managed-demo', local_files.factory)\n"
        content = {
            f"{distribution}/__init__.py": code.encode(),
            f"{metadata_dir}/METADATA": (
                f"Metadata-Version: 2.4\nName: {name}\nVersion: {version}\nRequires-Python: >=3.14\nProvides-Extra: records\n"
                + "".join(f"Requires-Dist: {req}\n" for req in requires)
            ).encode(),
            f"{metadata_dir}/WHEEL": b"Wheel-Version: 1.0\nGenerator: liuxin-tests\nRoot-Is-Purelib: true\nTag: py3-none-any\n",
            f"{metadata_dir}/entry_points.txt": (
                f"[liuxin.providers]\nmanaged-demo = {distribution}:plugin\n"
                if name == "managed-demo"
                else ""
            ).encode(),
            **(files or {}),
        }
        output = io.StringIO()
        writer = csv.writer(output)
        for path, data in content.items():
            value = (
                base64.urlsafe_b64encode(hashlib.sha256(data).digest())
                .rstrip(b"=")
                .decode()
            )
            writer.writerow((path, "sha256=" + value, len(data)))
        writer.writerow((f"{metadata_dir}/RECORD", "", ""))
        content[f"{metadata_dir}/RECORD"] = output.getvalue().encode()
        target = tmp_path / f"{distribution}-{version}-py3-none-any.whl"
        with zipfile.ZipFile(target, "w") as archive:
            for path, data in content.items():
                archive.writestr(path, data)
        return target

    return build

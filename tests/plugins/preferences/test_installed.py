"""Gated installed-wheel proof with a separately started, captured Provider worker."""

import os
import subprocess
from pathlib import Path

import pytest


def test_installed_external_preferences_and_independent_worker(tmp_path):
    executable = os.environ.get("LIUXIN_PLUGIN_INSTALLED_PYTHON")
    if not executable:
        pytest.skip(
            "Set LIUXIN_PLUGIN_INSTALLED_PYTHON to the installed host and Gutenberg wheels"
        )
    script = r'''
import io,json,sys,tarfile,subprocess
from pathlib import Path
from importlib import metadata
from LiuXin_alpha.core.plugin_preferences import PluginPreferencesService
from LiuXin_alpha.plugins.management.service import PluginManager
from LiuXin_alpha.plugins.preferences import PluginPreferencesClient,PreferenceScope
root=Path(sys.argv[1]); manager=PluginManager(root/'components')
service=PluginPreferencesService(manager,{'network_timeout':17,'unrelated':'private'})
original=metadata.EntryPoint.load
metadata.EntryPoint.load=lambda *args: (_ for _ in ()).throw(AssertionError('schema inspection imported plugin'))
client=PluginPreferencesClient(service,PreferenceScope('provider:gutenberg','books'))
assert client.get('timeout')==17
assert client.application=={'network_timeout':17}
assert not manager.directory.exists()
assert not any(name.startswith('liuxin_provider_') for name in sys.modules)
metadata.EntryPoint.load=original
raw=b'<rdf:RDF xmlns:rdf="http://www.w3.org/1999/02/22-rdf-syntax-ns#" xmlns:dcterms="http://purl.org/dc/terms/" xmlns:pgterms="http://www.gutenberg.org/2009/pgterms/"><pgterms:ebook rdf:about="ebooks/1"><dcterms:title>One</dcterms:title></pgterms:ebook></rdf:RDF>'
archive=root/'rdf.tar'
with tarfile.open(archive,'w') as tar:
    info=tarfile.TarInfo('1/pg1.rdf');info.size=len(raw);tar.addfile(info,io.BytesIO(raw))
client.update({'rdf_archive':str(archive),'timeout':7},command_id='installed-create');client.refresh()
saved=client.snapshot().document()
manager.sources.refresh('books',saved['revision'],preferences=saved,operation_id='captured-refresh')
operation=client.for_operation({'timeout':11})
from LiuXin_alpha.plugins.provider_sources import ProviderSources
with ProviderSources(manager.sources.directory).open('books',saved['revision'],preferences=operation) as provider:
    assert provider._timeout==11
assert manager.sources.get('books').options['timeout']==7
client.create_profile('later',{'rdf_archive':str(archive),'timeout':13})
client.select_profile('later',expected_revision=None)
assert PluginPreferencesClient(service,PreferenceScope('provider:gutenberg','books')).get('timeout')==13
capture=root/'captured.json';capture.write_text(json.dumps(saved))
child=r"""
import sys,json
from pathlib import Path
from LiuXin_alpha.plugins.provider_sources import ProviderSources
from LiuXin_alpha.plugins.preferences import CapturedPluginPreferences,PreferenceError
saved=json.loads(Path(sys.argv[2]).read_text())
sources=ProviderSources(sys.argv[1])
assert sources.get('books').revision != saved['revision']
with sources.open('books',saved['revision'],preferences=saved) as provider:
    assert provider._timeout==7
    assert provider.search('One').items
assert 'LiuXin_alpha.core.runtime' not in sys.modules
try: CapturedPluginPreferences(saved).set('timeout',99)
except PreferenceError: pass
else: raise AssertionError('worker wrote future settings')
print('captured worker passed')
"""
for _ in range(2):
    result=subprocess.run([sys.executable,'-I','-c',child,str(manager.sources.directory),str(capture)],capture_output=True,text=True,check=True)
    assert 'captured worker passed' in result.stdout
assert manager.sources.get('books').options['timeout']==13
print('installed plugin preferences passed')
'''
    env = {
        key: value
        for key, value in os.environ.items()
        if key not in ("PYTHONPATH", "LIUXIN_BASE_DIR")
    }
    env.update(
        LIUXIN_CONFIG_DIR=str(tmp_path / "settings"),
        LIUXIN_PREFS_DIR=str(tmp_path / "preferences"),
    )
    result = subprocess.run(
        [executable, "-I", "-c", script, str(tmp_path)],
        cwd=tmp_path,
        env=env,
        text=True,
        capture_output=True,
        timeout=90,
    )
    assert result.returncode == 0, result.stdout + result.stderr
    assert "installed plugin preferences passed" in result.stdout
    assert Path(executable).is_file()

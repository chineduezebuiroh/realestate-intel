import hashlib
import importlib.util
import json
import os
import subprocess
import sys
from pathlib import Path

import pytest

from scripts.validate_macro_deployment import validate_inputs, validate_run, validate_site
from visualization.regime_snapshot import REQUIRED_ARTIFACTS

VALID = ['run_1', '2026-08', 'macro-2026-08-v1', 'run_1.tar.gz', 'a' * 64]


@pytest.mark.parametrize('index,value', [(0, ''), (0, '../run'), (1, ''), (1, '2026-13'), (2, ''), (2, '-bad'), (3, ''), (3, '../bad.tar.gz'), (4, ''), (4, 'g' * 64)])
def test_dispatch_rejects_missing_or_malformed(index, value):
    values = VALID.copy()
    values[index] = value
    with pytest.raises(ValueError):
        validate_inputs(*values)


def test_archive_checksum_mismatch(tmp_path):
    archive = tmp_path / 'run_1.tar.gz'
    archive.write_bytes(b'archive')
    result = subprocess.run(['sha256sum', '--check', '--strict'], input=f"{'a' * 64}  {archive}\n", text=True, capture_output=True)
    assert result.returncode != 0


def test_run_identity_integrity_and_completeness(tmp_path):
    run = tmp_path / 'run_1'
    run.mkdir()
    artifacts = {}
    for name in REQUIRED_ARTIFACTS:
        data = name.encode()
        (run / name).write_bytes(data)
        artifacts[name] = {'relative_path': name, 'sha256': hashlib.sha256(data).hexdigest()}
    manifest = {'run_id': 'run_1', 'status': 'complete', 'artifacts': artifacts}
    path = run / 'manifest.json'
    def save():
        path.write_text(json.dumps(manifest))
    save()
    validate_run(tmp_path, 'run_1')
    manifest['run_id'] = 'wrong'
    save()
    with pytest.raises(Exception, match='run_id mismatch'):
        validate_run(tmp_path, 'run_1')
    manifest['run_id'] = 'run_1'
    manifest['status'] = 'initialized'
    save()
    with pytest.raises(ValueError, match='incomplete'):
        validate_run(tmp_path, 'run_1')
    manifest['status'] = 'complete'
    manifest['artifacts'].pop(REQUIRED_ARTIFACTS[0])
    save()
    with pytest.raises(ValueError, match='Required artifacts'):
        validate_run(tmp_path, 'run_1')
    manifest['artifacts'] = artifacts = {**artifacts, REQUIRED_ARTIFACTS[0]: {'relative_path': REQUIRED_ARTIFACTS[0], 'sha256': '0' * 64}}
    save()
    with pytest.raises(ValueError, match='integrity'):
        validate_run(tmp_path, 'run_1')


def test_site_month_and_snapshot_binding(tmp_path):
    p = tmp_path / 'counties/district_of_columbia_dc__county_snapshot.json'
    p.parent.mkdir()
    snapshot = {'run_id': 'run_1', 'provenance': {'source_run_id': 'run_1'}, 'as_of_date': '2026-08-31', 'trajectory': {'history_end': '2026-08-31'}}
    p.write_text(json.dumps(snapshot))
    data = p.read_bytes()
    manifest = {'source_run_id': 'run_1', 'reporting_month': '2026-08', 'outputs': [{'path': p.relative_to(tmp_path).as_posix(), 'sha256': hashlib.sha256(data).hexdigest(), 'size_bytes': len(data)}]}
    (tmp_path / 'manifest.json').write_text(json.dumps(manifest))
    validate_site(tmp_path, 'run_1', '2026-08')
    with pytest.raises(ValueError, match='mismatch'):
        validate_site(tmp_path, 'run_1', '2026-07')
    snapshot['trajectory']['history_end'] = '2026-07-31'
    p.write_text(json.dumps(snapshot))
    with pytest.raises(ValueError, match='mismatch'):
        validate_site(tmp_path, 'run_1', '2026-08')


def test_workflow_dispatch_contract():
    import yaml
    workflow = yaml.safe_load(Path('.github/workflows/deploy-macro-regime-site.yml').read_text())
    dispatch = workflow.get('on', workflow.get(True))['workflow_dispatch']['inputs']
    assert set(dispatch) == {'run_id', 'reporting_month', 'release_tag', 'release_asset', 'release_sha256'}
    assert all(value['required'] for value in dispatch.values())
    steps = workflow['jobs']['build']['steps']
    commands = '\n'.join(step.get('run', '') for step in steps)
    assert commands.index(' inputs ') < commands.index('gh release download') < commands.index('sha256sum --check') < commands.index('tar -xzf')
    assert commands.count('--reporting-month "$REPORTING_MONTH"') >= 5
    assert '${{ inputs.' not in commands


def test_archive_rejects_wrong_root_and_links(tmp_path):
    import io
    import tarfile
    from scripts.validate_macro_deployment import validate_archive
    archive = tmp_path / 'bundle.tar.gz'
    def make(name, link=False):
        with tarfile.open(archive, 'w:gz') as bundle:
            root = tarfile.TarInfo('run_1')
            root.type = tarfile.DIRTYPE
            bundle.addfile(root)
            entry = tarfile.TarInfo(name)
            if link:
                entry.type = tarfile.SYMTYPE
                entry.linkname = '/tmp/elsewhere'
                bundle.addfile(entry)
            else:
                entry.size = 1
                bundle.addfile(entry, io.BytesIO(b'x'))
    make('run_1/manifest.json')
    validate_archive(archive, 'run_1')
    for name, link in [('wrong/manifest.json', False), ('run_1/../escape', False), ('run_1/link', True)]:
        make(name, link)
        with pytest.raises(ValueError, match='layout'):
            validate_archive(archive, 'run_1')


@pytest.mark.parametrize('members', [
    [('run_1', 'dir'), ('run_1/file', 'file'), ('run_1/./file', 'file')],
    [('run_1', 'dir'), ('run_1/dir', 'dir'), ('run_1//dir/', 'dir')],
    [('run_1', 'dir'), ('run_1/path', 'file'), ('run_1/path/', 'dir')],
    [('run_1', 'dir'), ('run_1/path', 'dir'), ('run_1/path', 'file')],
    [('run_1', 'dir'), ('run_1/path', 'file'), ('run_1/path/child', 'file')],
    [('run_1', 'dir'), ('run_1/path/child', 'file'), ('run_1/path', 'file')],
    [('run_1/file', 'file')],
    [('run_1', 'file')],
    [('run_1', 'dir'), ('other', 'dir')],
    [('run_1', 'dir'), ('run_1/../escape', 'file')],
    [('run_1', 'dir'), ('/run_1/file', 'file')],
    [('run_1', 'dir'), ('run_1/link', 'symlink')],
    [('run_1', 'dir'), ('run_1/link', 'hardlink')],
    [('run_1', 'dir'), ('run_1/device', 'device')],
    [],
])
def test_malformed_archive_structure(tmp_path, members):
    import io
    import tarfile
    from scripts.validate_macro_deployment import validate_archive

    archive = tmp_path / 'malformed.tar.gz'
    types = {'dir': tarfile.DIRTYPE, 'file': tarfile.REGTYPE,
             'symlink': tarfile.SYMTYPE, 'hardlink': tarfile.LNKTYPE,
             'device': tarfile.CHRTYPE}
    with tarfile.open(archive, 'w:gz') as bundle:
        for name, kind in members:
            entry = tarfile.TarInfo(name)
            entry.type = types[kind]
            if kind == 'file':
                entry.size = 1
                bundle.addfile(entry, io.BytesIO(b'x'))
            else:
                entry.linkname = 'run_1/target' if kind in ('symlink', 'hardlink') else ''
                bundle.addfile(entry)
    with pytest.raises(ValueError):
        validate_archive(archive, 'run_1')


def test_recommended_tar_command_produces_valid_archive(tmp_path):
    from scripts.validate_macro_deployment import validate_archive

    run = tmp_path / 'runs' / 'run_1'
    (run / 'validation').mkdir(parents=True)
    (run / 'manifest.json').write_text('{}')
    (run / 'validation' / 'artifact.parquet').write_bytes(b'data')
    archive = tmp_path / 'run_1.tar.gz'
    subprocess.run(['tar', '-czf', str(archive), '-C', str(run.parent), run.name],
                   check=True, env={**os.environ, 'COPYFILE_DISABLE': '1'})
    validate_archive(archive, run.name)

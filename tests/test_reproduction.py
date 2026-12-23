"""Synthetic relocation/isolation fixtures; never new model-selection evidence."""

from contextlib import closing
from copy import deepcopy
import json
import os
from pathlib import Path
import subprocess
import sys

import pytest

from streamcast import reproduction as repro
from streamcast import workflow as wf
from streamcast.ingestion import sha256, write_json
from test_workflow import project as workflow_project


def bundle(tmp_path):
    old, new = tmp_path / 'original', tmp_path / 'isolated/checkout'
    old.mkdir(); new.mkdir(parents=True)
    files = {'configs/source.toml': b'synthetic configuration', 'data/train.parquet': b'synthetic data identity',
             'artifacts/selected.txt': b'synthetic model identity'}
    identities = {}
    for name, data in files.items():
        p = old / name; p.parent.mkdir(parents=True, exist_ok=True); p.write_bytes(data)
        identities[name] = repro.copy_file(p, new / name)
    freeze = {'fixture': 'synthetic; not a fitted experiment', 'inputs': {str(old / n): i for n, i in identities.items()},
              'models': {'selected': {'parameters': {'num_leaves': 31}}}, 'selected_method': 'selected',
              'metrics': {'fixture_only': 0}}
    original = tmp_path / 'isolated/provenance/original-freeze.json'
    write_json(original, freeze)
    local = new / 'artifacts/freeze.json'
    write_json(local, repro.mapped_freeze(freeze, old, new))
    d = {'schema': 'streamcast-path-relocation-v1', 'original_root': str(old), 'checkout': str(new),
         'original_freeze': str(original), 'original_freeze_sha256': sha256(original),
         'relocated_freeze': str(local), 'relocated_freeze_sha256': sha256(local),
         'bundle_files_before_relocation': identities}
    descriptor = tmp_path / 'isolated/relocation.json'; write_json(descriptor, d)
    return descriptor, freeze, d


def test_relocation_changes_only_path_keys_and_preserves_original(tmp_path):
    descriptor, original, d = bundle(tmp_path)
    doc, loaded = repro.validate_relocation(descriptor)
    assert loaded == original
    relocated = json.loads(Path(d['relocated_freeze']).read_text())
    assert relocated['models'] == original['models'] and relocated['metrics'] == original['metrics']
    assert all(Path(n).is_relative_to(Path(d['checkout'])) for n in relocated['inputs'])
    assert list(relocated['inputs'].values()) == list(original['inputs'].values())
    assert json.loads(Path(d['original_freeze']).read_text()) == original


@pytest.mark.parametrize('change', ['parameters', 'metrics', 'selected_method', 'identity_value'])
def test_relocated_semantic_changes_are_refused_even_with_new_local_checksum(tmp_path, change):
    descriptor, _, d = bundle(tmp_path)
    local = Path(d['relocated_freeze']); f = json.loads(local.read_text())
    if change == 'parameters':f['models']['selected']['parameters']['num_leaves'] = 999
    elif change == 'metrics':f['metrics']['fixture_only'] = 999
    elif change == 'selected_method':f['selected_method'] = 'other'
    else:next(iter(f['inputs'].values()))['sha256'] = 'synthetic tampered hash'
    write_json(local, f)
    d['relocated_freeze_sha256'] = sha256(local); write_json(descriptor, d)
    with pytest.raises(ValueError, match='more than'):
        repro.validate_relocation(descriptor)


@pytest.mark.parametrize('target', ['original_freeze', 'model', 'input'])
def test_corrupt_local_bundle_is_not_a_valid_reproduction(tmp_path, target):
    descriptor, _, d = bundle(tmp_path)
    path = Path(d['original_freeze']) if target == 'original_freeze' else Path(d['checkout']) / ('artifacts/selected.txt' if target == 'model' else 'data/train.parquet')
    path.write_bytes(b'explicit synthetic corruption')
    with pytest.raises(ValueError):repro.validate_relocation(descriptor)


def test_mapping_escape_and_symlink_copy_are_refused(tmp_path):
    descriptor, original, d = bundle(tmp_path)
    bad = deepcopy(original); bad['inputs'][str(tmp_path / 'outside')] = {'size_bytes': 1, 'sha256': 'synthetic'}
    with pytest.raises(ValueError, match='outside'):
        repro.mapped_freeze(bad, Path(d['original_root']), Path(d['checkout']))
    link = tmp_path / 'input-link'; link.symlink_to(Path(d['original_freeze']))
    with pytest.raises(ValueError, match='regular'):
        repro.copy_file(link, tmp_path / 'output')
    out = tmp_path / 'redirect'; out.symlink_to(Path(d['checkout']), target_is_directory=True)
    with pytest.raises(ValueError, match='symlinks'):
        repro.copy_file(Path(d['original_freeze']), out / 'new-file')


def test_separate_git_checkout_records_overlay_without_touching_original_index(tmp_path):
    original = tmp_path / 'original'; original.mkdir()
    subprocess.run(['git', 'init', '-q', '-b', 'codex/fixture', str(original)], check=True)
    (original / 'tracked.txt').write_text('synthetic committed content')
    (original / 'deleted.txt').write_text('synthetic deleted file')
    repro.git(original, 'add', 'tracked.txt', 'deleted.txt')
    repro.git(original, '-c', 'user.name=Synthetic Test', '-c', 'user.email=fixture@example.invalid', 'commit', '-qm', 'synthetic fixture')
    head = repro.git(original, 'rev-parse', 'HEAD').decode().strip()
    (original / 'tracked.txt').write_text('synthetic working-tree overlay')
    (original / 'deleted.txt').unlink()
    (original / 'new-module.py').write_text('FIXTURE = True\n')
    (original / '.idea').mkdir(); (original / '.idea/private.xml').write_text('not in snapshot')
    before = repro.git(original, 'status', '--porcelain')
    pre = {'project': str(original), 'git_head': head, 'snapshot': {
        'tracked.txt': repro.file_identity(original / 'tracked.txt'), 'deleted.txt': None,
        'new-module.py': repro.file_identity(original / 'new-module.py')}}
    output = tmp_path / 'output'; output.mkdir()
    copied = repro.checkout(pre, output)
    assert (copied / '.git').is_dir() and repro.git(copied, 'rev-parse', 'HEAD').decode().strip() == head
    assert (copied / 'tracked.txt').read_text() == 'synthetic working-tree overlay'
    assert not (copied / 'deleted.txt').exists() and not (copied / '.idea').exists()
    assert (copied / 'tracked.txt').stat().st_ino != (original / 'tracked.txt').stat().st_ino
    assert repro.git(original, 'status', '--porcelain') == before


def test_dependency_image_has_separate_prefix_and_no_original_editable_import(tmp_path):
    old, checkout = tmp_path / 'original', tmp_path / 'checkout'
    site = old / 'site'; site.mkdir(parents=True)
    (checkout / 'src').mkdir(parents=True)
    (checkout / 'src/streamcast_fixture.py').write_text('VALUE = 123\n')
    (site / 'dependency_fixture.py').write_text('VALUE = 456\n')
    editable = '__editable__.streamcast_capstone-0.1.0.pth'
    (site / editable).write_text(str(old / 'src') + '\n')
    meta = site / 'streamcast_capstone-0.1.0.dist-info'; meta.mkdir()
    (meta / 'METADATA').write_text('Metadata-Version: 2.1\nName: streamcast-capstone\nVersion: 0.1.0\n')
    write_json(meta / 'direct_url.json', {'dir_info': {'editable': True}, 'url': old.as_uri()})
    pre = {'environment': {'site': str(site), 'editable_file': editable,
           'files': repro.immutable_files(site), 'distributions': [['streamcast-capstone', '0.1.0']]}}
    output = tmp_path / 'output'; output.mkdir()
    env = repro.clone_environment(pre, output, checkout)
    code = 'import sys,json,dependency_fixture,streamcast_fixture; print(json.dumps([sys.prefix,dependency_fixture.__file__,streamcast_fixture.__file__,dependency_fixture.VALUE,streamcast_fixture.VALUE]))'
    result = subprocess.run([str(env / 'bin/python'), '-c', code], cwd=checkout,
                            env=repro.child_environment(output), capture_output=True, text=True, check=True)
    prefix, dep, module, a, b = json.loads(result.stdout)
    assert Path(prefix) == env and Path(dep).is_relative_to(env)
    assert Path(module).is_relative_to(checkout) and (a, b) == (456, 123)
    assert (site / editable).read_text() == str(old / 'src') + '\n'
    assert (env / 'lib' / f'python{sys.version_info.major}.{sys.version_info.minor}' / 'site-packages/dependency_fixture.py').stat().st_ino != (site / 'dependency_fixture.py').stat().st_ino


def test_child_environment_removes_inherited_import_overrides(tmp_path, monkeypatch):
    for key in ['PYTHONPATH', 'PYTHONHOME', 'VIRTUAL_ENV']:monkeypatch.setenv(key, '/synthetic/original')
    env = repro.child_environment(tmp_path)
    assert all(k not in env for k in ['PYTHONPATH', 'PYTHONHOME', 'VIRTUAL_ENV'])
    assert env['PYTHONNOUSERSITE'] == '1' and env['PYTHONDONTWRITEBYTECODE'] == '1'


def test_copy_does_not_overwrite_or_hard_link_existing_inputs(tmp_path):
    source = tmp_path / 'source'; source.write_bytes(b'labelled synthetic local input')
    dest = tmp_path / 'destination'
    repro.copy_file(source, dest)
    assert source.stat().st_ino != dest.stat().st_ino and sha256(source) == sha256(dest)
    with pytest.raises(FileExistsError):repro.copy_file(source, dest)
    with pytest.raises(ValueError):repro.copy_file(source, tmp_path / 'bad', {'size_bytes': 0, 'sha256': 'invalid'})


def reproduction_config(tmp_path):
    workflow, source, _ = workflow_project(tmp_path)
    path = source.with_name('reproduction.toml')
    path.write_text(f'''[reproduction]
source_config="pilot.toml"
serving_config="pilot.toml"
workflow_config="workflow.toml"
reference_run="synthetic-reference"
output_root="../artifacts/reproductions"
timeout_seconds=30
[environment]
mode="copy_installed_dependencies"
source={json.dumps(sys.prefix)}
[resources]
minimum_free_disk_gib=0.001
minimum_available_memory_gib=0.001
''')
    return path


def test_preflight_failure_is_reported_and_does_not_start_setup(tmp_path, monkeypatch):
    path = reproduction_config(tmp_path)
    def block(*args):raise ValueError('labelled synthetic missing required bundle')
    monkeypatch.setattr(repro, 'preflight', block)
    monkeypatch.setattr(repro, 'checkout', lambda *args: pytest.fail('Blocked preflight must not create checkout'))
    report = repro.run(path, 'blocked')
    assert report['status'] == 'failed' and report['preservation']['unchanged']
    directory = tmp_path / 'artifacts/reproductions/blocked'
    assert json.loads((directory / 'preflight.json').read_text())['status'] == 'blocked'
    with pytest.raises(FileExistsError):repro.run(path, 'blocked')


def test_preflight_only_does_not_copy_or_install_dependencies(tmp_path, monkeypatch):
    path = reproduction_config(tmp_path)
    site = tmp_path / 'synthetic-site'; site.mkdir()
    monkeypatch.setattr(repro, 'preflight', lambda *args: {'git_head': 'synthetic', 'snapshot': {}, 'environment': {'site': str(site), 'files': {}}})
    monkeypatch.setattr(repro, 'clone_environment', lambda *args: pytest.fail('No environment creation in preflight-only mode'))
    result = repro.run(path, 'preflight-only', preflight_only=True)
    assert result['status'] == 'preflight_passed' and result['environment_unchanged']


def test_child_timeout_stops_its_owned_process_group(tmp_path, monkeypatch):
    real = subprocess.Popen; children = []
    def launch(args, **kwargs):
        p = real([sys.executable, '-c', 'import time; time.sleep(20)'], **kwargs)
        children.append(p)
        return p
    monkeypatch.setattr(repro.subprocess, 'Popen', launch)
    cwd = tmp_path / 'checkout'; cwd.mkdir()
    with pytest.raises(ValueError, match='timed out'):
        repro.child({'fixture': 'synthetic'}, tmp_path / 'child', cwd, Path(sys.prefix), .05)
    assert all(p.poll() is not None for p in children)


@pytest.mark.parametrize('variant', ['matching', 'mismatch', 'conflict'])
def test_preflight_verifies_declared_dependency_pins(tmp_path, monkeypatch, variant):
    (tmp_path / 'pyproject.toml').write_text('[project]\nname="fixture-project"\nversion="1.0"\n')
    (tmp_path / 'requirements-dev.txt').write_text('fixture-dependency==2.0\n')
    (tmp_path / 'requirements-eda.txt').write_text('fixture-dependency==' + ('3.0' if variant == 'conflict' else '2.0') + '\n')
    for name in ['requirements-models.txt', 'requirements-api.txt']:(tmp_path / name).write_text('# synthetic empty pin file\n')
    versions = {'fixture-project': '1.0', 'fixture-dependency': '9.0' if variant == 'mismatch' else '2.0'}
    monkeypatch.setattr(repro.importlib.metadata, 'version', lambda name: versions[name])
    if variant == 'matching':
        assert repro.check_declared_versions(tmp_path) == versions
    else:
        with pytest.raises(ValueError):repro.check_declared_versions(tmp_path)


def test_recorded_reference_requires_all_recorded_inputs_but_allows_new_driver(tmp_path):
    path = reproduction_config(tmp_path)
    wp = path.with_name('workflow.toml')
    reference = tmp_path / 'artifacts/workflows/synthetic-reference'
    reference.mkdir(parents=True)
    source = tmp_path / 'recorded-kernel.py'; source.write_text('# labelled synthetic recorded source\n')
    identity = {'files': {str(source): repro.file_identity(source)}, 'versions': {}}
    plan = {'identity': identity, 'stages': list(wf.STAGES)}
    published = {}
    with closing(wf.connect(reference, plan)) as db:
        for stage in wf.STAGES:
            relative = f'attempts/{stage}-0001'
            attempt = reference / relative; attempt.mkdir(parents=True)
            cp = attempt / 'pipeline.toml'; cp.write_text('# labelled synthetic publication fixture\n')
            manifest = {'stage': stage, 'directory': relative, 'input_identity': wf.digest(identity),
                'dependencies': {s: wf.digest(m) for s, m in published.items()}, 'files': {'pipeline.toml': repro.file_identity(cp)}, 'produced': []}
            with wf.transaction(db):
                db.execute('UPDATE stages SET status=?,attempt=1,manifest=? WHERE name=?', ['complete', json.dumps(manifest), stage])
                db.execute('INSERT INTO attempts VALUES (?,1,?,?,NULL,NULL)', [stage, relative, 'complete'])
            published[stage] = manifest
    assert len(repro.reference(wp, 'synthetic-reference')[2]) == 5
    (tmp_path / 'new-orchestration-driver.py').write_text('# unrelated newly added driver\n')
    assert len(repro.reference(wp, 'synthetic-reference')[2]) == 5
    source.write_text('# labelled synthetic changed recorded kernel\n')
    with pytest.raises(ValueError, match='changed'):
        repro.reference(wp, 'synthetic-reference')

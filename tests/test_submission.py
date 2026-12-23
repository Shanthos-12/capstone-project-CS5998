"""Synthetic archive/relocation fixtures; no real taxi findings or model fits."""

import json
from pathlib import Path
import zipfile

import pytest

from streamcast import submission as s
from streamcast.ingestion import sha256, write_json
from streamcast.reproduction import file_identity, validate_relocation


@pytest.fixture
def fixture_bundle(tmp_path):
    original, target = tmp_path / 'original', tmp_path / 'checkout'
    for root in [original, target]:
        (root / 'src/streamcast').mkdir(parents=True)
        (root / 'src/streamcast/fixture.py').write_text('# synthetic fixture\n')
        (root / 'configs').mkdir()
        (root / 'configs/fixture.toml').write_text('# synthetic configuration\n')
        (root / 'pyproject.toml').write_text('# synthetic project\n')
    count = original / 'data/processed/year2025-v1/train.parquet'
    count.parent.mkdir(parents=True)
    count.write_bytes(b'SYNTHETIC count payload; not Parquet')
    freeze = original / s.FREEZE
    write_json(freeze, {'inputs': {str(count): file_identity(count)},
                        'selected_method': 'synthetic', 'metrics': {'synthetic': True}})
    files = {str(p.relative_to(original)): file_identity(p) for p in [count, freeze]}
    manifest = {'schema': s.SCHEMA, 'original_root': str(original),
                'files': files, 'code': s.code_files(original)}
    archive = tmp_path / 'synthetic.zip'
    with zipfile.ZipFile(archive, 'w') as z:
        z.writestr('manifest.json', json.dumps(manifest))
        for name in files:
            z.write(original / name, name)
    return original, target, archive, manifest


def test_restore_preserves_payload_and_only_relocates_freeze(fixture_bundle):
    original, target, archive, manifest = fixture_bundle
    record = target / 'artifacts/handoff/restore-v1'
    descriptor = s.restore(archive, sha256(archive), target, record)
    d, freeze = validate_relocation(descriptor)
    assert freeze == json.loads((original / s.FREEZE).read_text())
    assert json.loads((target / s.FREEZE).read_text())['metrics'] == {'synthetic': True}
    count = 'data/processed/year2025-v1/train.parquet'
    assert file_identity(target / count) == manifest['files'][count]
    assert (target / count).stat().st_ino != (original / count).stat().st_ino
    assert (record / 'provenance/original-freeze.json').read_bytes() == (original / s.FREEZE).read_bytes()
    assert d['archive_sha256'] == sha256(archive)


@pytest.mark.parametrize('name', ['../escape', '/data/raw/file', 'data/raw/../file',
                                   'data/raw//file', 'data\\raw\\file', 'src/code.py',
                                   'data/raw/C:escape'])
def test_reject_unsafe_paths(name):
    with pytest.raises(ValueError):
        s.safe_name(name)


def test_archive_digest_is_required(fixture_bundle):
    _, _, archive, _ = fixture_bundle
    with pytest.raises(ValueError, match='Archive checksum'):
        s.inspect_bundle(archive, '0' * 64)


@pytest.mark.parametrize('corruption', ['payload', 'extra', 'duplicate', 'symlink'])
def test_archive_rejects_corruption_before_publication(fixture_bundle, corruption):
    _, target, archive, manifest = fixture_bundle
    rewritten = archive.with_name('corrupt.zip')
    count = 'data/processed/year2025-v1/train.parquet'
    with zipfile.ZipFile(archive) as source, zipfile.ZipFile(rewritten, 'w') as dest:
        for name in source.namelist():
            data = source.read(name)
            if corruption == 'payload' and name == count:
                data += b'changed'
            if corruption == 'symlink' and name == count:
                info = zipfile.ZipInfo(name)
                info.external_attr = 0o120777 << 16
                dest.writestr(info, data)
            else:
                dest.writestr(name, data)
        if corruption == 'extra':
            dest.writestr('data/raw/undeclared', b'undeclared')
        if corruption == 'duplicate':
            with pytest.warns(UserWarning):
                dest.writestr(count, b'duplicate')
    record = target / 'artifacts/handoff/blocked'
    with pytest.raises(ValueError):
        s.restore(rewritten, sha256(rewritten), target, record)
    assert not record.exists()
    assert not (target / s.FREEZE).exists()


@pytest.mark.parametrize('blocker', ['code', 'existing_asset', 'symlink_parent', 'existing_record'])
def test_restore_refuses_unsafe_destination(fixture_bundle, blocker):
    _, target, archive, manifest = fixture_bundle
    record = target / 'artifacts/handoff/blocked'
    if blocker == 'code':
        (target / 'src/streamcast/fixture.py').write_text('changed code')
    elif blocker == 'existing_asset':
        path = target / s.FREEZE
        path.parent.mkdir(parents=True)
        path.write_text('existing payload')
    elif blocker == 'symlink_parent':
        elsewhere = target.parent / 'elsewhere'
        elsewhere.mkdir()
        (target / 'data').symlink_to(elsewhere, target_is_directory=True)
    else:
        record.mkdir(parents=True)
    with pytest.raises(ValueError):
        s.restore(archive, sha256(archive), target, record)
    if blocker == 'existing_asset':
        assert (target / s.FREEZE).read_text() == 'existing payload'


def test_bundle_refuses_overwrite_before_loading(tmp_path):
    output = tmp_path / 'artifacts/handoff/already.zip'
    output.parent.mkdir(parents=True)
    output.write_bytes(b'preserved')
    with pytest.raises(ValueError, match='new output'):
        s.bundle(tmp_path, output)
    assert output.read_bytes() == b'preserved'


def test_bundle_rejects_parent_path_escape(tmp_path):
    with pytest.raises(ValueError, match='new output'):
        s.bundle(tmp_path, tmp_path / 'artifacts/handoff/../../outside.zip')
    assert not (tmp_path / 'outside.zip').exists()


def test_restore_rejects_record_path_escape(fixture_bundle):
    _, target, archive, _ = fixture_bundle
    record = target / 'artifacts/handoff/../../outside'
    with pytest.raises(ValueError, match='restoration record'):
        s.restore(archive, sha256(archive), target, record)
    assert not (target / 'outside').exists()

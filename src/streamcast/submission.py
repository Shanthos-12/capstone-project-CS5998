"""Offline final-submission assets; code and dependencies are supplied separately.

No downloads, installations, fitting, scoring or changes to original assets.
"""

import argparse
from functools import partial
import hashlib
import json
from pathlib import Path, PurePosixPath
import stat
import zipfile

from streamcast.benchmark import no_symlink
from streamcast.ingestion import sha256, utc_now, write_json
from streamcast.reproduction import (checked, copy_file, file_identity,
                                    load_reproduction_predictor, mapped_freeze,
                                    validate_relocation)

SCHEMA = 'streamcast-submission-assets-v1'
FREEZE = 'artifacts/year2025-ablation-v1/validation-ablation/freeze.json'
ROOTS = ('data/raw', 'data/processed/year2025-v1', 'docs/reports/year2025-v1',
         'artifacts/year2025-ablation-v1/validation-ablation',
         'artifacts/year2025-ablation-v1/final-test')
EXTRA = ('artifacts/year2025-v1/experiment-definition.json',
         'artifacts/year2025-ablation-v1/experiment-definition.json',
         'artifacts/year2025-ablation-v1/final-test-access.json')


def safe_name(name):
    p = PurePosixPath(name)
    if (not name or '\\' in name or p.is_absolute() or '..' in p.parts
            or str(p) != name or ':' in name):
        raise ValueError('Unsafe archive path')
    if not (name in EXTRA or any(name.startswith(root + '/') for root in ROOTS)):
        raise ValueError('Unexpected asset path')
    return p


def code_files(root):
    paths = list((root / 'src/streamcast').rglob('*'))
    paths += list((root / 'configs').glob('*.toml'))
    paths += list(root.glob('requirements*.txt')) + [root / 'pyproject.toml']
    return {str(p.relative_to(root)): file_identity(p) for p in sorted(paths)
            if p.is_file() and '__pycache__' not in p.parts and p.suffix != '.pyc'}


def stream_identity(stream):
    digest, size = hashlib.sha256(), 0
    while block := stream.read(1024 * 1024):
        digest.update(block)
        size += len(block)
    return {'size_bytes': size, 'sha256': digest.hexdigest()}


def inspect_bundle(path, expected_sha256):
    if sha256(path) != expected_sha256:
        raise ValueError('Archive checksum differs')
    with zipfile.ZipFile(path) as archive:
        names = archive.namelist()
        if len(names) != len(set(names)):
            raise ValueError('Duplicate archive members')
        manifest = json.loads(archive.read('manifest.json'))
        if manifest['schema'] != SCHEMA:
            raise ValueError('Unknown asset bundle schema')
        if set(names) != {'manifest.json', *manifest['files']} or FREEZE not in manifest['files']:
            raise ValueError('Archive and manifest members differ')
        for name, identity in manifest['files'].items():
            safe_name(name)
            info = archive.getinfo(name)
            if info.is_dir() or stat.S_ISLNK(info.external_attr >> 16):
                raise ValueError('Asset must be a regular file')
            with archive.open(name) as source:
                if stream_identity(source) != identity:
                    raise ValueError(f'Asset checksum differs: {name}')
    return manifest


def bundle(root, output):
    root, output = Path(root).resolve(), Path(output).absolute()
    no_symlink(output)
    output = output.resolve()
    allowed = root / 'artifacts/handoff'
    if not output.is_relative_to(allowed) or output.exists():
        raise ValueError('Use a new output under artifacts/handoff')
    from streamcast.annual_prediction import load_dashboard_predictor
    predictor = load_dashboard_predictor(root / 'configs/year2025-ablation-v1.toml')
    predictor.evaluation.load()  # Validate existing saved results; never rescore.
    paths = set(root / p for p in EXTRA)
    for base in ROOTS:
        paths.update(p for p in (root / base).rglob('*') if p.is_file()
                     and p.name != '.gitkeep' and p.suffix not in {'.lock', '.log', '.pyc'})
    manifest = {'schema': SCHEMA, 'created_at_utc': utc_now(), 'original_root': str(root),
                'files': {}, 'code': code_files(root),
                'policy': 'Preserved annual inputs/model/results; no environment, training or rescoring'}
    for p in sorted(paths):
        no_symlink(p)
        name = str(p.relative_to(root))
        safe_name(name)
        manifest['files'][name] = file_identity(p)
    output.parent.mkdir(parents=True, exist_ok=True)
    # ZIP_STORED avoids recompressing already compressed Parquet/model payloads.
    with zipfile.ZipFile(output, 'x', compression=zipfile.ZIP_STORED, allowZip64=True) as archive:
        archive.writestr('manifest.json', json.dumps(manifest, indent=2) + '\n')
        for name, identity in manifest['files'].items():
            archive.write(root / name, name)
            checked(root / name, identity)
    digest = sha256(output)
    inspect_bundle(output, digest)
    if code_files(root) != manifest['code']:
        raise ValueError('Code changed while preparing bundle')
    write_json(output.with_suffix('.manifest.json'), manifest)
    output.with_suffix('.zip.sha256').write_text(f'{digest}  {output.name}\n')
    return {'archive': str(output), **file_identity(output), 'files': len(manifest['files'])}


def restore(path, expected_sha256, root, record):
    path, root, record = Path(path).resolve(), Path(root).absolute(), Path(record).absolute()
    no_symlink(root)
    no_symlink(record)
    root = root.resolve()
    record = record.resolve()
    if not record.is_relative_to(root / 'artifacts/handoff') or record.exists():
        raise ValueError('Use a new restoration record under target artifacts/handoff')
    manifest = inspect_bundle(path, expected_sha256)
    if code_files(root) != manifest['code']:
        raise ValueError('Checkout code/configuration differs from the bundle')
    for name in manifest['files']:
        destination = root / name
        no_symlink(destination)
        if destination.exists():
            raise ValueError(f'Refusing to overwrite an existing asset: {name}')
    record.mkdir(parents=True)
    staging = record / 'staging'
    # Verify every extracted byte before publishing any assets.
    with zipfile.ZipFile(path) as archive:
        for name, identity in manifest['files'].items():
            destination = staging / name
            destination.parent.mkdir(parents=True, exist_ok=True)
            with archive.open(name) as source, destination.open('xb') as target:
                while block := source.read(1024 * 1024):
                    target.write(block)
            checked(destination, identity)
    for name, identity in manifest['files'].items():
        copy_file(staging / name, root / name, identity)
    original = record / 'provenance/original-freeze.json'
    copy_file(root / FREEZE, original)
    freeze = json.loads(original.read_text())
    write_json(root / FREEZE, mapped_freeze(freeze, Path(manifest['original_root']), root))
    descriptor = {'schema': 'streamcast-path-relocation-v1',
        'original_root': manifest['original_root'], 'checkout': str(root),
        'original_freeze': str(original), 'original_freeze_sha256': sha256(original),
        'relocated_freeze': str(root / FREEZE), 'relocated_freeze_sha256': sha256(root / FREEZE),
        'bundle_files_before_relocation': manifest['files'],
        'policy': 'Only frozen input path keys relocated; original model/assessment retained',
        'archive_sha256': expected_sha256}
    write_json(record / 'relocation.json', descriptor)
    validate_relocation(record / 'relocation.json')
    # Staging is retained as restoration evidence; incomplete attempts are never reused.
    return record / 'relocation.json'


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest='action', required=True)
    pack = sub.add_parser('bundle')
    pack.add_argument('--project', type=Path, default=Path.cwd())
    pack.add_argument('--output', type=Path, required=True)
    check = sub.add_parser('verify')
    check.add_argument('--bundle', type=Path, required=True)
    check.add_argument('--sha256', required=True)
    unpack = sub.add_parser('restore')
    unpack.add_argument('--bundle', type=Path, required=True)
    unpack.add_argument('--sha256', required=True)
    unpack.add_argument('--project', type=Path, default=Path.cwd())
    unpack.add_argument('--record', type=Path, required=True)
    serve = sub.add_parser('serve-restored')
    serve.add_argument('--config', type=Path, required=True)
    serve.add_argument('--relocation', type=Path, required=True)
    serve.add_argument('--port', type=int, default=8765)
    if (args := parser.parse_args()).action == 'bundle':
        print(json.dumps(bundle(args.project, args.output), indent=2))
    elif args.action == 'verify':
        manifest = inspect_bundle(args.bundle, args.sha256)
        print(f"Verified {len(manifest['files'])} asset files")
    elif args.action == 'restore':
        print(restore(args.bundle, args.sha256, args.project, args.record))
    else:
        import uvicorn
        from streamcast.api import create_app
        # Fail before server startup if the restored assessment chain is invalid.
        loader = partial(load_reproduction_predictor, descriptor_path=args.relocation.resolve())
        loader(args.config.resolve())
        uvicorn.run(create_app(args.config.resolve(), loader=loader), host='127.0.0.1', port=args.port)


if __name__ == '__main__':
    main()

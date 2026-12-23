"""Offline, isolated-checkout/environment reproduction with explicit bundle relocation.

python -m streamcast.reproduction --config configs/reproduction-step7d-v1.toml --run-name NAME
No package installation, downloading, model fitting or accuracy scoring occurs.
"""

import argparse
from contextlib import closing
from copy import deepcopy
import importlib.metadata
import json
import os
from pathlib import Path
import re
import shutil
import signal
import subprocess
import sys
import sysconfig
import time
import tomllib
import venv

from streamcast import benchmark as bench
from streamcast import workflow as wf
from streamcast.config import load_config, storage_path
from streamcast.ingestion import sha256, utc_now, write_json

EXTRA_FILES = ('configs/reproduction-step7d-v1.toml', 'src/streamcast/reproduction.py',
               'src/streamcast/reproduction_worker.py', 'tests/test_reproduction.py',
               'docs/technical-checkpoint/Step_7D_Reproduction.md')


def git(root, *args):
    result = subprocess.run(['git', '--no-optional-locks', '-C', str(root), *args], capture_output=True, check=True)
    return result.stdout


def file_identity(path):
    return {'size_bytes': path.stat().st_size, 'sha256': sha256(path)}


def checked(path, expected):
    if not path.is_file() or file_identity(path) != expected:
        raise ValueError(f'Reproduction input/output changed: {path}')


def immutable_files(root):
    result = {}
    for p in sorted(root.rglob('*')):
        if p.is_symlink():
            raise ValueError(f'An independent dependency image cannot contain symlinks: {p}')
        if p.is_file() and '__pycache__' not in p.parts and p.suffix not in {'.pyc', '.pyo'}:
            result[str(p.relative_to(root))] = file_identity(p)
    return result


def environment_image(env, project):
    if env.resolve() != Path(sys.prefix).resolve() or sys.prefix == sys.base_prefix:
        raise ValueError('Run reproduction with the declared existing virtual environment')
    site = Path(sysconfig.get_paths()['purelib']).resolve()
    if not site.is_relative_to(env):
        raise ValueError('Dependency directory escapes the declared environment')
    expected_editable = f'{project / "src"}\n'
    editable = []
    for p in site.glob('*.pth'):
        content = p.read_text()
        if p.name.startswith('__editable__.streamcast_capstone-'):
            if content != expected_editable:
                raise ValueError('Unexpected project editable-path mapping')
            editable.append(p.name)
        elif p.name != 'distutils-precedence.pth':
            raise ValueError(f'Unreviewed .pth file prevents environment isolation: {p.name}')
    if len(editable) != 1:
        raise ValueError('Expected one explicit StreamCast editable mapping')
    distributions = sorted((d.metadata['Name'], d.version) for d in importlib.metadata.distributions())
    return {'mode': 'local_dependency_image_copy', 'site': str(site), 'source_prefix': str(env),
            'python': sys.version, 'base_prefix': sys.base_prefix, 'editable_file': editable[0],
            'distributions': distributions, 'files': immutable_files(site)}


def check_declared_versions(project):
    declared = tomllib.loads((project / 'pyproject.toml').read_text())
    pins = {declared['project']['name']: declared['project']['version']}
    for name in ['requirements-dev.txt', 'requirements-eda.txt', 'requirements-models.txt', 'requirements-api.txt']:
        for line in (project / name).read_text().splitlines():
            line = line.strip()
            if not line or line.startswith('#'):
                continue
            match = re.fullmatch(r'([A-Za-z0-9_.-]+)==([^\s]+)', line)
            if not match:
                raise ValueError(f'Unsupported dependency pin in {name}')
            package, expected = match.groups()
            if package in pins and pins[package] != expected:
                raise ValueError(f'Conflicting dependency pins: {package}')
            pins[package] = expected
    for package, expected in pins.items():
        if importlib.metadata.version(package) != expected:
            raise ValueError(f'Installed dependency differs from declared pin: {package}')
    return pins


def protocol(path, name):
    path = Path(path).resolve()
    config = tomllib.loads(path.read_text())
    r = config['reproduction']
    source_path = (path.parent / r['source_config']).resolve()
    serving_path = (path.parent / r['serving_config']).resolve()
    workflow_path = (path.parent / r['workflow_config']).resolve()
    source, serving = load_config(source_path), load_config(serving_path)
    project = source_path.parent.parent
    allowed = project / 'artifacts/reproductions'
    root = path.parent / r['output_root']
    bench.no_symlink(root)
    bench.no_symlink(allowed)
    root = root.resolve()
    if not root.is_relative_to(allowed):
        raise ValueError('Reproduction outputs must stay in artifacts/reproductions')
    wf.simple_name(name)
    if type(r['timeout_seconds']) is not int or not 1 <= r['timeout_seconds'] <= 7200:
        raise ValueError('Invalid reproduction timeout')
    if config['environment']['mode'] != 'copy_installed_dependencies':
        raise ValueError('Only the declared local dependency-image copy is supported; no automatic installation')
    env = (path.parent / config['environment']['source']).resolve()
    if root.is_relative_to(env) or env.is_relative_to(root):
        raise ValueError('Reproduction outputs overlap the source environment')
    for cp, c in [(source_path, source), (serving_path, serving)]:
        for key in ['raw', 'processed', 'reports', 'artifacts']:
            if key not in c['storage']:
                continue
            p = storage_path(cp, c, key)
            if root == p or p.is_relative_to(root) or (root.is_relative_to(p) and key != 'artifacts'):
                raise ValueError('Reproduction outputs overlap original data/model/results')
    return config, project, source_path, serving_path, workflow_path, env, root / name


def reference(workflow_path, name):
    _, _, _, _, root = wf.protocol(workflow_path)
    directory = wf.safe_path(root, wf.simple_name(name))
    with closing(wf.connect(directory, readonly=True)) as db:
        plan = wf.read_plan(db)
        # A recorded reference is read-only evidence. Verify every recorded file;
        # additional orchestration modules do not rewrite its historical identity.
        for filename, expected in plan['identity']['files'].items():
            checked(Path(filename), expected)
        manifests = wf.validate_checkpoint(db, directory, plan)
        if set(manifests) != set(wf.STAGES):
            raise ValueError('Reference workflow is not completely published')
        return directory, plan, manifests


def protected_inventory(project, source_path, serving_path):
    roots = bench.protected_roots(source_path, serving_path) | {project / 'artifacts'}
    return bench.fingerprints(bench._files(roots, [project / 'artifacts/reproductions']))


def preflight(path, name):
    config, project, sp, sv, wp, env, directory = protocol(path, name)
    from streamcast.benchmark_step7b import training_spec, resource_check
    spec = training_spec(sv)
    rd, rp, rm = reference(wp, config['reproduction']['reference_run'])
    for package, expected in rp['identity']['versions'].items():
        if importlib.metadata.version(package) != expected:
            raise ValueError(f'Reference runtime dependency differs: {package}')
    pins = check_declared_versions(project)
    machine = resource_check(config['resources'], project)
    image = environment_image(env, project)
    head = git(project, 'rev-parse', 'HEAD').decode().strip()
    files = [p for p in git(project, 'ls-files', '-z').decode().split('\0') if p]
    files += [p for p in EXTRA_FILES if (project / p).is_file() and p not in files]
    snapshot = {}
    for name in files:
        p = wf.safe_path(project, name)
        if p.is_file():
            snapshot[name] = file_identity(p)
        else:
            snapshot[name] = None  # Explicitly preserve tracked working-tree deletions.
    return {'status': 'ready', 'checked_at_utc': utc_now(), 'protocol_sha256': sha256(Path(path)),
            'configuration': config, 'project': str(project), 'git_head': head,
            'git_status': git(project, 'status', '--porcelain').decode(), 'snapshot': snapshot,
            'hardware': machine, 'environment': image, 'training_contract': spec,
            'verified_dependency_pins': pins,
            'reference_directory': str(rd), 'reference_identity_sha256': wf.digest(rp['identity']),
            'reference_outputs': sum(len(m['produced']) for m in rm.values()),
            'output_directory': str(directory),
            'scope': 'same host/base Python; separate local Git checkout and venv; copied installed dependency files; no fresh resolver/install or independent OS'}


def copy_file(source, target, expected=None):
    bench.no_symlink(target)
    if source.is_symlink() or not source.is_file():
        raise ValueError(f'Only regular local input files can be copied: {source}')
    expected = expected or file_identity(source)
    checked(source, expected)
    target.parent.mkdir(parents=True, exist_ok=True)
    if target.exists():
        raise FileExistsError(target)
    shutil.copy2(source, target)
    checked(target, expected)
    if source.stat().st_ino == target.stat().st_ino and source.stat().st_dev == target.stat().st_dev:
        raise ValueError('Reproduction must not hard-link original inputs')
    return expected


def checkout(pre, directory):
    project = Path(pre['project'])
    target = directory / 'checkout'
    result = subprocess.run(['git', 'clone', '--local', '--no-hardlinks', '--no-checkout', str(project), str(target)], capture_output=True, check=True)
    (directory / 'git-clone.log').write_bytes(result.stdout + result.stderr)
    git(target, 'checkout', '--detach', pre['git_head'])
    if git(target, 'rev-parse', 'HEAD').decode().strip() != pre['git_head']:
        raise ValueError('Separate checkout commit differs')
    # New implementation need not be committed to test it. Record the exact
    # tracked working-tree overlay and the explicitly listed Step 7D additions.
    for name, expected in pre['snapshot'].items():
        dest = wf.safe_path(target, name)
        if expected is None:
            if dest.is_file():
                dest.unlink()
            continue
        checked(wf.safe_path(project, name), expected)
        if dest.exists():
            dest.unlink()
        copy_file(project / name, dest, expected)
    write_json(directory / 'checkout-snapshot.json', {'git_head': pre['git_head'], 'files': pre['snapshot'],
               'status': git(target, 'status', '--porcelain').decode(), 'policy': 'local detached checkout plus recorded working-tree overlay; original index untouched'})
    return target


def clone_environment(pre, directory, checkout_path):
    image = pre['environment']
    target = directory / 'environment'
    if target.exists():
        raise FileExistsError(target)
    venv.EnvBuilder(with_pip=False, symlinks=False).create(target)
    minor = f'python{sys.version_info.major}.{sys.version_info.minor}'
    site = target / 'lib' / minor / 'site-packages'
    site.mkdir(parents=True, exist_ok=True)
    source = Path(image['site'])
    for name, expected in image['files'].items():
        copy_file(source / name, wf.safe_path(site, name), expected)
    # Only these two project-specific metadata paths are relocated in the copy.
    pth = site / image['editable_file']
    pth.write_text(f'{checkout_path / "src"}\n')
    direct = [p for p in site.glob('streamcast_capstone-*.dist-info/direct_url.json')]
    if len(direct) != 1:
        raise ValueError('Expected one copied StreamCast project distribution')
    write_json(direct[0], {'dir_info': {'editable': True}, 'url': checkout_path.as_uri()})
    final = immutable_files(site)
    expected_names = set(image['files'])
    if set(final) != expected_names:
        raise ValueError('Copied dependency image has unexpected files')
    changed = {str(pth.relative_to(site)), str(direct[0].relative_to(site))}
    if any(final[n] != identity for n, identity in image['files'].items() if n not in changed):
        raise ValueError('Copied dependency payload differs')
    descriptor = {'mode': 'local_dependency_image_copy', 'source_distributions': image['distributions'],
        'prefix': str(target), 'site': str(site), 'files': final, 'relocated_metadata': sorted(changed),
        'base_interpreter_shared': sys.base_prefix, 'package_installation_performed': False, 'downloads_performed': False}
    write_json(directory / 'environment-image.json', descriptor)
    return target


def mapped_freeze(original, old_root, new_root):
    result = deepcopy(original)
    mapped = {}
    for name, identity in original['inputs'].items():
        path = Path(name)
        if not path.is_absolute() or not path.is_relative_to(old_root):
            raise ValueError('Frozen provenance path is outside its declared source root')
        key = str(new_root / path.relative_to(old_root))
        if key in mapped:
            raise ValueError('Frozen path relocation is not one-to-one')
        mapped[key] = identity
    result['inputs'] = mapped
    return result


def restore_bundle(pre, directory, target):
    project = Path(pre['project'])
    c = pre['configuration']['reproduction']
    sp, sv = [project / 'configs' / c[k] for k in ['source_config', 'serving_config']]
    source, serving = load_config(sp), load_config(sv)
    artifacts = storage_path(sv, serving, 'artifacts')
    freeze_path = artifacts / 'validation-ablation/freeze.json'
    freeze = json.loads(freeze_path.read_text())
    paths = set()
    for p in [storage_path(sp, source, 'raw'), storage_path(sp, source, 'processed'), storage_path(sp, source, 'reports'),
              artifacts / 'validation-ablation', artifacts / 'final-test']:
        paths.update(q for q in p.rglob('*') if q.is_file() and '__pycache__' not in q.parts and q.name != '.gitkeep')
    paths.update([artifacts / 'experiment-definition.json', artifacts / 'final-test-access.json',
                  storage_path(sp, source, 'artifacts') / 'experiment-definition.json'])
    identities = {}
    for p in sorted(paths):
        if not p.is_relative_to(project):
            raise ValueError('Bundle input escapes original project')
        relative = str(p.relative_to(project))
        identities[relative] = copy_file(p, wf.safe_path(target, relative))
    original_copy = directory / 'provenance/original-freeze.json'
    copy_file(freeze_path, original_copy)
    local_freeze = target / freeze_path.relative_to(project)
    relocated = mapped_freeze(freeze, project, target)
    write_json(local_freeze, relocated)
    descriptor = {'schema': 'streamcast-path-relocation-v1', 'original_root': str(project), 'checkout': str(target),
        'original_freeze': str(original_copy), 'original_freeze_sha256': sha256(original_copy),
        'relocated_freeze': str(local_freeze), 'relocated_freeze_sha256': sha256(local_freeze),
        'bundle_files_before_relocation': identities,
        'policy': 'Only freeze.inputs absolute keys relocated; every identity value and all other freeze sections unchanged; weights/configurations/saved results copied byte-for-byte'}
    write_json(directory / 'relocation.json', descriptor)
    validate_relocation(directory / 'relocation.json')
    return descriptor


def validate_relocation(descriptor_path):
    d = json.loads(Path(descriptor_path).read_text())
    if d['schema'] != 'streamcast-path-relocation-v1':
        raise ValueError('Unknown relocation schema')
    old, new = Path(d['original_root']), Path(d['checkout'])
    original_path, local = Path(d['original_freeze']), Path(d['relocated_freeze'])
    if not local.is_relative_to(new):
        raise ValueError('Relocated freeze escapes checkout')
    if sha256(original_path) != d['original_freeze_sha256'] or sha256(local) != d['relocated_freeze_sha256']:
        raise ValueError('Relocation freeze checksum differs')
    original, relocated = json.loads(original_path.read_text()), json.loads(local.read_text())
    if relocated != mapped_freeze(original, old, new):
        raise ValueError('Relocation changed more than frozen input path keys')
    for name, identity in d['bundle_files_before_relocation'].items():
        p = wf.safe_path(new, name)
        if p != local:
            checked(p, identity)
    for name, identity in relocated['inputs'].items():
        p = Path(name)
        if not p.is_relative_to(new):
            raise ValueError('Relocated input escapes checkout')
        checked(p, identity)
    return d, original


def load_reproduction_predictor(config_path, descriptor_path):
    from streamcast.annual_prediction import load_dashboard_predictor, SavedEvaluation
    d, original = validate_relocation(descriptor_path)
    predictor = load_dashboard_predictor(config_path)
    config = load_config(Path(config_path))
    root = storage_path(Path(config_path), config, 'artifacts')
    if root / 'validation-ablation/freeze.json' != Path(d['relocated_freeze']):
        raise ValueError('Serving configuration does not match relocated bundle')
    # Saved assessment bytes still refer to the original freeze. Keep that
    # integrity chain intact rather than rewriting metrics or access records.
    predictor.evaluation = SavedEvaluation(root / 'final-test', Path(d['original_freeze']), original['selected_method'])
    predictor.evaluation.load()
    return predictor


def child_environment(directory, environment=None):
    env = dict(os.environ)
    for key in ['PYTHONPATH', 'PYTHONHOME', 'VIRTUAL_ENV']:
        env.pop(key, None)
    env.pop('PYTHONOPTIMIZE', None)
    env['PATH'] = (str(environment / 'bin') + os.pathsep if environment is not None else '') + os.defpath
    env.update(PYTHONNOUSERSITE='1', PYTHONDONTWRITEBYTECODE='1', MPLCONFIGDIR=str(directory / 'cache/matplotlib'),
               XDG_CACHE_HOME=str(directory / 'cache/xdg'))
    return env


def child(job, directory, checkout_path, environment, timeout):
    directory.mkdir(exist_ok=False)
    write_json(directory / 'job.json', job)
    with (directory / 'worker.log').open('wb') as log:
        process = subprocess.Popen([str(environment / 'bin/python'), '-m', 'streamcast.reproduction_worker', '--job', str(directory / 'job.json')],
            cwd=checkout_path, env=child_environment(directory, environment), stdout=log, stderr=subprocess.STDOUT, start_new_session=True)
        try:
            try:
                code = process.wait(timeout=timeout)
            except subprocess.TimeoutExpired as exc:
                raise ValueError('Reproduction child timed out') from exc
        finally:
            if process.poll() is None:
                stop_group(process)
    result = directory / 'result.json'
    if code != 0 or not result.exists():
        stop_group(process)
        raise ValueError(f'Reproduction child failed; see {directory}/worker.log')
    value = json.loads(result.read_text())
    if value['status'] != 'complete':
        raise ValueError(f'Reproduction child reported failure; see {directory}/worker.log')
    return value


def stop_group(process):
    try:
        os.killpg(process.pid, signal.SIGTERM)
    except ProcessLookupError:
        return
    try:
        process.wait(timeout=10)
    except subprocess.TimeoutExpired:
        os.killpg(process.pid, signal.SIGKILL)
        process.wait(timeout=5)


def read_new_workflow(checkout_path, name):
    p = checkout_path / 'artifacts/workflows' / name
    with closing(wf.connect(p, readonly=True)) as db:
        plan = wf.read_plan(db)
        for name, identity in plan['identity']['files'].items():
            path = Path(name)
            if not path.is_relative_to(checkout_path) and '/zoneinfo/' not in str(path):
                raise ValueError('Reproduced computation used input outside its checkout')
            checked(path, identity)
        manifests = wf.validate_checkpoint(db, p, plan)
        if list(manifests) != list(wf.STAGES):
            raise ValueError('Reproduced workflow is incomplete')
        if any(r['attempt'] != 1 for r in wf.rows_by_stage(db).values()):
            raise ValueError('Fresh reproduction unexpectedly reused/retried an old computation')
        return p, plan, manifests


def compare_outputs(reference_data, fresh_data, directory):
    from streamcast.workflow_verification import semantic_reports, parquet_equal
    left, _, lm = reference_data
    right, _, rm = fresh_data
    rows, reports = [], []
    if list(lm) != list(rm):
        raise ValueError('Reproduction stage graph differs')
    directory.mkdir(exist_ok=False)
    for stage in lm:
        a, b = wf.verify_manifest(left, lm[stage]), wf.verify_manifest(right, rm[stage])
        if lm[stage]['produced'] != rm[stage]['produced']:
            raise ValueError('Reproduction output set differs')
        reports.append({'stage': stage, 'equal': semantic_reports(a, stage) == semantic_reports(b, stage)})
        for name in lm[stage]['produced']:
            if name.endswith('.parquet'):
                aa, bb = wf.safe_path(a, name), wf.safe_path(b, name)
                same = sha256(aa) == sha256(bb)
                rows.append({'stage': stage, 'file': name, 'byte_identical': same,
                             'data_equal': same or parquet_equal(aa, bb, directory / 'duckdb-temp')})
    forecasts = json.loads((wf.verify_manifest(right, rm['forecasts']) / 'reports/forecasts.json').read_text())
    result = {'equal': all(r['data_equal'] for r in rows) and all(r['equal'] for r in reports),
              'parquet_outputs': rows, 'semantic_reports': reports,
              'forecast_hours': len(forecasts['forecasts']), 'zone_forecasts': sum(len(f['predictions']) for f in forecasts['forecasts'])}
    write_json(directory / 'report.json', result)
    return result


def render_report(report, directory):
    p = report.get('preservation', {})
    c = report.get('comparison', {})
    rows = c.get('parquet_outputs', [])
    lines = ['# StreamCast Step 7D reproduction report', '', f"Status: **{report['status']}**. Finished {report['finished_at_utc']}.",
        f"Protocol SHA-256: `{report['protocol_sha256']}`.", '', '## Reproduction scope', '',
        'Separate local Git checkout plus a recorded current-working-tree overlay, and a separate virtual environment with copied installed dependency files. Same host, operating system and base Python. No package downloads/installations, model fitting or accuracy scoring.',
        f"Git HEAD: `{report.get('git_head', 'unavailable')}`. Reference: `{report.get('reference_run', 'unavailable')}`.",
        f"Environment probe passed: {report.get('probe', {}).get('status', 'unavailable')}.",
        'Frozen metadata relocation changes only absolute freeze.inputs keys. Original freeze, model weights and saved assessment bytes remain preserved; the mapping and checksums are recorded separately.', '',
        '## Data and forecast comparison', '',
        f"Generated Parquet files: {len(rows)}; byte-identical: {sum(r['byte_identical'] for r in rows)}; data-equal: {sum(r['data_equal'] for r in rows)}.",
        f"Forecast hours: {c.get('forecast_hours', 'unavailable')}; zone forecasts: {c.get('zone_forecasts', 'unavailable')}; all data/scientific/forecast comparisons equal: {c.get('equal', 'unavailable')}.",
        f"API/dashboard smoke test: {report.get('api', {}).get('status', 'unavailable')}.", '',
        '## Preservation and limits', '',
        f"Original source/model/result/artifact files checked: {p.get('files_checked', 'unavailable')}; unchanged: {p.get('unchanged', 'unavailable')}.",
        f"Original dependency image unchanged: {report.get('environment_unchanged', 'unavailable')}.",
        'All checkout, copied inputs, relocated metadata, environment, rebuilt data, logs and comparisons stay under this fresh artifacts/reproductions run. Original Git index/worktree/model/results are not written by the reproduction runner.',
        'This verifies separate-checkout and separate-environment execution using a local dependency image. It does not certify an independent package resolver/install, another host/OS/base interpreter, new training/accuracy, a new browser walkthrough or full-year event-replay throughput.']
    if report.get('error'):
        lines += ['', f"Execution error: `{report['error']}`"]
    (directory / 'report.md').write_text('\n'.join(lines) + '\n')


def run(path, name, preflight_only=False):
    path = Path(path).resolve()
    config, project, sp, sv, wp, env, directory = protocol(path, name)
    bench.no_symlink(directory)
    if directory.exists():
        raise FileExistsError('Preserve prior reproduction outputs; use a new run name')
    directory.mkdir(parents=True)
    report = {'status': 'failed', 'started_at_utc': utc_now(), 'protocol_sha256': sha256(path),
              'reference_run': config['reproduction']['reference_run']}
    before = protected_inventory(project, sp, sv)
    pre = None
    try:
        pre = preflight(path, name)
        write_json(directory / 'preflight.json', pre)
        report['git_head'] = pre['git_head']
        if preflight_only:
            report['status'] = 'preflight_passed'
        else:
            copied = checkout(pre, directory)
            environment = clone_environment(pre, directory, copied)
            restore_bundle(pre, directory, copied)
            base = {'checkout': str(copied), 'environment': str(environment), 'control': str(directory),
                    'workflow_config': str(copied / 'configs' / config['reproduction']['workflow_config']),
                    'serving_config': str(copied / 'configs' / config['reproduction']['serving_config'])}
            timeout = config['reproduction']['timeout_seconds']
            print('Step 7D: probe separate checkout/environment', flush=True)
            report['probe'] = child({**base, 'action': 'probe'}, directory / 'probe', copied, environment, timeout)
            print('Step 7D: rebuild annual data and frozen forecasts in separate checkout', flush=True)
            report['workflow'] = child({**base, 'action': 'workflow'}, directory / 'workflow', copied, environment, timeout)
            original = reference(wp, config['reproduction']['reference_run'])
            fresh = read_new_workflow(copied, 'step7d-reproduced')
            report['comparison'] = compare_outputs(original, fresh, directory / 'comparison')
            if not report['comparison']['equal']:
                raise ValueError('Separate-checkout data or forecasts differ')
            print('Step 7D: owned local API/dashboard smoke test', flush=True)
            report['api'] = child({**base, 'action': 'smoke'}, directory / 'smoke', copied, environment, 180)
            report['status'] = 'complete'
    except (Exception, KeyboardInterrupt) as exc:
        report['error'] = f'{type(exc).__name__}: {exc}'
        if not (directory / 'preflight.json').exists():
            write_json(directory / 'preflight.json', {'status': 'blocked', 'error': report['error']})
    finally:
        try:
            after = protected_inventory(project, sp, sv)
            changed = sorted(p for p in set(before) | set(after) if before.get(p) != after.get(p))
            report['preservation'] = {'files_checked': len(before), 'unchanged': not changed, 'changed_paths': changed}
            if changed:
                report.update(status='failed', error='Original source/model/results changed during reproduction')
            if pre:
                report['environment_unchanged'] = immutable_files(Path(pre['environment']['site'])) == pre['environment']['files']
                if not report['environment_unchanged']:
                    report.update(status='failed', error='Original dependency environment changed')
                computational = {n: v for n, v in pre['snapshot'].items() if n.startswith(('src/', 'configs/', 'requirements-')) or n == 'pyproject.toml'}
                report['code_and_configuration_unchanged'] = all(
                    (file_identity(project / n) == v if v is not None else not (project / n).exists()) for n, v in computational.items())
                if not report['code_and_configuration_unchanged']:
                    report.update(status='failed', error='Original code/configuration changed during reproduction')
        except Exception as exc:
            report.update(status='failed', error=f'Preservation verification failed: {exc}')
        report['finished_at_utc'] = utc_now()
        write_json(directory / 'report.json', report)
        render_report(report, directory)
    return report


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--config', type=Path, default=Path('configs/reproduction-step7d-v1.toml'))
    parser.add_argument('--run-name', required=True)
    parser.add_argument('--preflight-only', action='store_true')
    args = parser.parse_args(argv)
    try:
        result = run(args.config, args.run_name, args.preflight_only)
        print(f"Reproduction {result['status']}: {result.get('error', '')}")
        return 0 if result['status'] in {'complete', 'preflight_passed'} else 2
    except (OSError, ValueError, KeyError, subprocess.SubprocessError) as exc:
        parser.exit(2, f'Reproduction refused: {exc}\n')


if __name__ == '__main__':
    raise SystemExit(main())

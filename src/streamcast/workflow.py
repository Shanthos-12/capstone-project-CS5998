"""Restartable isolated preparation and frozen-model forecast verification.

python -m streamcast.workflow --config configs/workflow-step7c-v1.toml --run-name NAME
SQLite is publication authority; summaries and worker receipts are not checkpoints.
"""

import argparse
from contextlib import closing, contextmanager
from datetime import timedelta
import fcntl
import hashlib
import json
from pathlib import Path
import os
import platform
import re
import shutil
import sqlite3
import subprocess
import sys
import time
import tomllib
from zoneinfo import TZPATH

from streamcast import benchmark as bench
from streamcast.config import load_config, storage_path
from streamcast.ingestion import sha256, utc_now, write_json

STAGES = ('sources', 'preprocess', 'split', 'features', 'forecasts')


def digest(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, separators=(',', ':')).encode()).hexdigest()


def simple_name(value):
    if not re.fullmatch(r'[A-Za-z0-9_-]+', value):
        raise ValueError('Use a simple workflow run name')
    return value


def safe_path(root, relative):
    relative = Path(relative)
    if relative.is_absolute() or '..' in relative.parts:
        raise ValueError('Invalid workflow artifact path')
    path = root / relative
    bench.no_symlink(path)
    if not path.resolve().is_relative_to(root.resolve()):
        raise ValueError('Workflow artifact escapes its run')
    return path


def protocol(path):
    path = Path(path).resolve()
    config = tomllib.loads(path.read_text())
    w = config['workflow']
    source_path = (path.parent / w['source_config']).resolve()
    serving_path = (path.parent / w['serving_config']).resolve()
    source, serving = load_config(source_path), load_config(serving_path)
    allowed = source_path.parent.parent / 'artifacts/workflows'
    root = path.parent / w['output_root']
    bench.no_symlink(allowed)
    bench.no_symlink(root)
    root = root.resolve()
    if not root.is_relative_to(allowed.resolve()):
        raise ValueError('Workflow outputs must stay in artifacts/workflows')
    for cp, c in [(source_path, source), (serving_path, serving)]:
        for key in ['raw', 'processed', 'reports', 'artifacts']:
            if key not in c['storage']:
                continue
            other = storage_path(cp, c, key)
            if root == other or other.is_relative_to(root) or (root.is_relative_to(other) and key != 'artifacts'):
                raise ValueError('Workflow output overlaps protected data/results')
    timeout = w['stage_timeout_seconds']
    if type(timeout) is not int or not 1 <= timeout <= 7200:
        raise ValueError('Invalid workflow stage timeout')
    f = config['forecast']
    if type(f['enabled']) is not bool:
        raise ValueError('forecast.enabled must be boolean')
    start, end = bench._utc(f['start']), bench._utc(f['end'])
    if any((v.minute or v.second or v.microsecond) for v in [start, end]) or not start < end or end - start > timedelta(hours=168):
        raise ValueError('Use increasing whole UTC forecast hours, at most 168')
    if f['enabled']:
        declared = (serving_path.parent / serving['ablation']['source_config']).resolve()
        if declared != source_path:
            raise ValueError('Forecast verification requires the frozen annual source configuration')
    return config, source_path, source, serving_path, root


def code_files():
    return {p.resolve() for p in Path(__file__).parent.glob('*.py')} | {
        p.resolve() for p in Path(__file__).with_name('dashboard').glob('*') if p.is_file()}


def input_identity(path, config, source_path, source, serving_path):
    raw = storage_path(source_path, source, 'raw')
    paths = {path, source_path, serving_path} | code_files()
    for name in ['taxi_zone_lookup.csv', *[f'yellow_tripdata_{m}.parquet' for m in sorted(source['data']['months'])]]:
        paths.update([raw / name, raw / (name + '.manifest.json')])
    tz = next((Path(p) / source['data']['timezone'] for p in TZPATH if (Path(p) / source['data']['timezone']).is_file()), None)
    if tz:
        paths.add(tz)
    if config['forecast']['enabled']:
        from streamcast.benchmark_step7b import training_spec
        spec = training_spec(serving_path)  # Read-only frozen schema/version/input checks.
        paths.update(Path(p) for p in spec['inputs'])
        reports = storage_path(source_path, source, 'reports')
        paths.add(reports / 'split-report.json')
        paths.add(storage_path(source_path, source, 'processed') / 'modeling-hourly.parquet')
    return {'schema': 'workflow-v1', 'files': bench.fingerprints(paths),
            'python': platform.python_version(), 'sqlite': sqlite3.sqlite_version,
            'versions': bench.hardware(source_path.parent.parent)['versions']}


def protected_inventory(source_path, serving_path):
    artifacts = source_path.parent.parent / 'artifacts'
    excluded = [artifacts / 'workflows']
    # Include prior benchmark directories and preservation snapshots even when
    # they are outside the storage roots named by the original experiments.
    roots = bench.protected_roots(source_path, serving_path) | {artifacts}
    return bench.fingerprints(bench._files(roots, excluded))


@contextmanager
def transaction(db):
    db.execute('BEGIN IMMEDIATE')
    try:
        yield
        db.execute('COMMIT')
    except BaseException:
        db.execute('ROLLBACK')
        raise


def event(db, stage, action, detail=None):
    db.execute('INSERT INTO events(at_utc,stage,action,detail) VALUES (?,?,?,?)',
               [utc_now(), stage, action, json.dumps(detail, default=str)])


def connect(directory, plan=None, readonly=False):
    path = safe_path(directory, 'state.sqlite3')
    if readonly and not path.exists():
        raise ValueError('Workflow checkpoint does not exist')
    new = not path.exists()
    db = sqlite3.connect(f'file:{path}?mode=ro' if readonly else str(path), uri=readonly, isolation_level=None)
    db.row_factory = sqlite3.Row
    try:
        if db.execute('PRAGMA quick_check').fetchall()[0][0] != 'ok':
            raise ValueError('Workflow checkpoint failed integrity checking')
        if new:
            if plan is None:
                raise ValueError('New workflow requires a declared plan')
            db.execute('PRAGMA synchronous=FULL')
            with transaction(db):
                db.execute('CREATE TABLE metadata(id INTEGER PRIMARY KEY CHECK(id=1),plan TEXT NOT NULL)')
                db.execute('CREATE TABLE stages(name TEXT PRIMARY KEY,status TEXT NOT NULL,attempt INTEGER NOT NULL,manifest TEXT)')
                db.execute('CREATE TABLE attempts(stage TEXT,number INTEGER,directory TEXT,state TEXT,worker_pid INTEGER,error TEXT,PRIMARY KEY(stage,number))')
                db.execute('CREATE TABLE events(id INTEGER PRIMARY KEY,at_utc TEXT,stage TEXT,action TEXT,detail TEXT)')
                db.execute('INSERT INTO metadata VALUES (1,?)', [json.dumps(plan)])
                db.executemany('INSERT INTO stages VALUES (?, ?, 0, NULL)', [(s, 'pending') for s in plan['stages']])
        elif not readonly:
            db.execute('PRAGMA synchronous=FULL')
        if db.execute('SELECT COUNT(*) FROM metadata').fetchone()[0] != 1:
            raise ValueError('Workflow metadata is inconsistent')
        return db
    except BaseException:
        db.close()
        raise


def read_plan(db):
    return json.loads(db.execute('SELECT plan FROM metadata WHERE id=1').fetchone()[0])


def rows_by_stage(db):
    return {r['name']: dict(r) for r in db.execute('SELECT * FROM stages')}


def verify_manifest(directory, manifest):
    attempt = safe_path(directory, manifest['directory'])
    expected = manifest['files']
    actual = payload_files(attempt)
    if set(actual) != set(expected):
        raise ValueError('Published workflow output set changed')
    for name, identity in expected.items():
        p = safe_path(attempt, name)
        if p.stat().st_size != identity['size_bytes'] or sha256(p) != identity['sha256']:
            raise ValueError(f'Published workflow output changed: {p}')
    return attempt


def validate_checkpoint(db, directory, plan):
    rows = rows_by_stage(db)
    if set(rows) != set(plan['stages']):
        raise ValueError('Workflow stage graph changed')
    manifests = {}
    incomplete = False
    for stage in plan['stages']:
        r = rows[stage]
        if r['status'] not in {'pending', 'running', 'failed', 'complete'}:
            raise ValueError('Invalid workflow stage state')
        if r['status'] == 'complete':
            if incomplete or r['manifest'] is None:
                raise ValueError('Workflow completion is not a valid dependency prefix')
            manifest = json.loads(r['manifest'])
            if manifest['stage'] != stage or manifest['directory'] != f"attempts/{stage}-{r['attempt']:04d}":
                raise ValueError('Workflow attempt publication is inconsistent')
            if manifest['dependencies'] != {s: digest(m) for s, m in manifests.items()} or manifest['input_identity'] != digest(plan['identity']):
                raise ValueError('Workflow upstream identities differ')
            verify_manifest(directory, manifest)
            manifests[stage] = manifest
        else:
            incomplete = True
            if r['manifest'] is not None:
                raise ValueError('Unfinished workflow stage has a published manifest')
        attempts = list(db.execute('SELECT * FROM attempts WHERE stage=? ORDER BY number', [stage]))
        if [a['number'] for a in attempts] != list(range(1, r['attempt'] + 1)):
            raise ValueError('Workflow attempt ledger is inconsistent')
        if attempts:
            latest = attempts[-1]
            matching_state = latest['state'] == r['status'] or (r['status'] == 'pending' and latest['state'] == 'interrupted')
            if (latest['directory'] != f"attempts/{stage}-{r['attempt']:04d}" or not matching_state):
                raise ValueError('Workflow attempt and stage states disagree')
    return manifests


def payload_files(attempt):
    files = {'pipeline.toml': attempt / 'pipeline.toml'}
    for folder in ['processed', 'reports']:
        base = attempt / folder
        if base.exists():
            for p in base.rglob('*'):
                bench.no_symlink(p)
                if p.is_file() and not p.name.endswith('.lock'):
                    if p.suffix not in {'.json', '.parquet'}:
                        raise ValueError(f'Unexpected partial output cannot be published: {p}')
                    files[str(p.relative_to(attempt))] = p
    return files


def checksummed_outputs(attempt, report, expected):
    outputs = report['outputs']
    if {o['file'] for o in outputs} != set(expected) or len(outputs) != len(expected):
        raise ValueError('Stage declared an unexpected output set')
    for o in outputs:
        p = safe_path(attempt / 'processed', o['file'])
        if p.stat().st_size != o['size_bytes'] or sha256(p) != o['sha256']:
            raise ValueError('Stage output does not match its report checksum')


def validate_payload(attempt, stage, config, seeds=()):
    cp = attempt / 'pipeline.toml'
    pipeline = load_config(cp)
    produced = []
    if stage == 'sources':
        report = json.loads((attempt / 'reports/source-report.json').read_text())
        if report['complete'] is not True or len(report['files']) != len(pipeline['data']['months']) + 1:
            raise ValueError('Source verification is incomplete')
    elif stage in {'preprocess', 'split', 'features'}:
        name = {'preprocess': 'preprocessing', 'split': 'split', 'features': 'feature'}[stage]
        report = json.loads((attempt / f'reports/{name}-report.json').read_text())
        if report['configuration'] != pipeline:
            raise ValueError('Stage output configuration differs')
        if stage == 'preprocess':
            expected = [f'{prefix}-{m}.parquet' for m in pipeline['data']['months'] for prefix in ['validated-pickups', 'rejected-pickups', 'hourly-demand']]
            if [m['month'] for m in report['months']] != sorted(pipeline['data']['months']) or not all(m['checks'] and all(m['checks'].values()) for m in report['months']):
                raise ValueError('Preprocessing checks failed')
        elif stage == 'split':
            expected = [f'{s}.parquet' for s in ['train', 'validation', 'test', 'modeling-hourly', 'split-hours']]
            if not report['checks'] or not all(report['checks'].values()):
                raise ValueError('Split checks failed')
            selected = attempt / 'reports/selected-zones.json'
            if sha256(selected) != report['zone_selection_file']['sha256']:
                raise ValueError('Zone-selection artifact differs')
        else:
            expected = [f'features-{s}.parquet' for s in ['all', 'train', 'validation', 'test']]
            if sum(s['all_rows'] for s in report['splits']) != sum(s['rows'] for s in report['split_boundaries']):
                raise ValueError('Feature eligibility changed split counts')
        checksummed_outputs(attempt, report, expected)
        produced = [f'processed/{n}' for n in sorted(expected)]
    elif stage == 'forecasts':
        report = json.loads((attempt / 'reports/forecasts.json').read_text())
        expected = int((bench._utc(config['forecast']['end']) - bench._utc(config['forecast']['start'])).total_seconds() / 3600)
        if report['history_matches_frozen'] is not True or len(report['forecasts']) != expected:
            raise ValueError('Frozen forecast verification is incomplete')
        produced = ['reports/forecasts.json']
    else:
        raise ValueError('Unknown workflow stage')
    files = payload_files(attempt)
    reports = {'sources': ['source-report'], 'preprocess': ['preprocessing-report'],
               'split': ['split-report', 'selected-zones'], 'features': ['feature-report'], 'forecasts': ['forecasts']}[stage]
    expected_files = {'pipeline.toml', *seeds, *produced, *[f'reports/{name}.json' for name in reports]}
    if set(files) != expected_files:
        raise ValueError('Stage produced an unexpected or incomplete payload set')
    for p in files.values():
        bench.no_symlink(p)
    return {str(p.relative_to(attempt)): {'size_bytes': p.stat().st_size, 'sha256': sha256(p)} for p in files.values()}, produced


def seed(attempt, manifest, directory, names):
    upstream = verify_manifest(directory, manifest)
    result = {}
    for name in names:
        if name not in manifest['files']:
            raise ValueError('Upstream artifact was not published')
        target = safe_path(attempt, name)
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(safe_path(upstream, name), target)
        result[name] = manifest['files'][name]
    return result


def launch_stage(db, lock, directory, stage, manifests, plan, config, source_path, source, serving_path, hook):
    previous = rows_by_stage(db)[stage]
    number = previous['attempt'] + 1
    relative = f'attempts/{stage}-{number:04d}'
    attempt = safe_path(directory, relative)
    # Allocate durably before even copying inputs. A kill during setup must also
    # leave a retryable attempt number rather than an unrecorded directory.
    with transaction(db):
        db.execute('UPDATE stages SET status=?,attempt=? WHERE name=?', ['running', number, stage])
        db.execute('INSERT INTO attempts VALUES (?,?,?,?,NULL,NULL)', [stage, number, relative, 'running'])
        event(db, stage, 'started', {'attempt': number, 'directory': relative})
    attempt.mkdir(parents=True, exist_ok=False)
    bench.write_pipeline_config(attempt / 'pipeline.toml', source, source_path, sorted(source['data']['months']), source['splits'])
    config_sha256 = sha256(attempt / 'pipeline.toml')
    seeds = {}
    if stage == 'split':
        names = ['reports/preprocessing-report.json'] + [n for n in manifests['preprocess']['files'] if n.startswith('processed/hourly-demand-')]
        seeds = seed(attempt, manifests['preprocess'], directory, names)
    if stage in {'features', 'forecasts'}:
        seeds = seed(attempt, manifests['split'], directory, ['processed/modeling-hourly.parquet', 'processed/split-hours.parquet', 'reports/split-report.json', 'reports/selected-zones.json'])
    if stage == 'forecasts':
        seeds.update(seed(attempt, manifests['features'], directory, ['reports/feature-report.json']))
    job = {'stage': stage, 'pipeline_config': str(attempt / 'pipeline.toml'), 'serving_config': str(serving_path),
           'forecast': config['forecast'], 'directory': str(attempt), 'seeds': seeds,
           'workflow_config': plan['workflow_config']}
    write_json(attempt / 'job.json', job)
    if hook:
        hook('started', stage, attempt)
    started = time.perf_counter()
    with (attempt / 'worker.log').open('wb') as log:
        process = subprocess.Popen([sys.executable, '-m', 'streamcast.workflow_worker', '--job', str(attempt / 'job.json')],
            stdout=log, stderr=subprocess.STDOUT, pass_fds=(lock.fileno(),),
            env=dict(os.environ, MPLCONFIGDIR=str(attempt / 'cache/matplotlib')))
        with transaction(db):
            db.execute('UPDATE attempts SET worker_pid=? WHERE stage=? AND number=?', [process.pid, stage, number])
        try:
            try:
                process.wait(timeout=config['workflow']['stage_timeout_seconds'])
            except subprocess.TimeoutExpired as exc:
                raise ValueError('Workflow worker timed out; partial attempt was not published') from exc
        finally:
            if process.poll() is None:
                bench._stop(process)
    receipt = attempt / 'receipt.json'
    if process.returncode != 0 or not receipt.exists() or json.loads(receipt.read_text())['status'] != 'complete':
        raise ValueError(f'{stage} worker failed; see {attempt}/worker.log')
    if sha256(attempt / 'pipeline.toml') != config_sha256:
        raise ValueError('Private stage configuration changed during execution')
    for name, expected in seeds.items():
        p = safe_path(attempt, name)
        if p.stat().st_size != expected['size_bytes'] or sha256(p) != expected['sha256']:
            raise ValueError('Stage changed its copied upstream input')
    files, produced = validate_payload(attempt, stage, config, seeds)
    # Flush payloads before publishing their one SQLite manifest pointer.
    for name in files:
        with safe_path(attempt, name).open('rb') as handle:
            os.fsync(handle.fileno())
    for folder in [p for p in attempt.rglob('*') if p.is_dir()] + [attempt, attempt.parent]:
        bench.no_symlink(folder)
        fd = os.open(folder, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)
    if hook:
        hook('before_publish', stage, attempt)
    if input_identity(Path(plan['workflow_config']), config, source_path, source, serving_path) != plan['identity']:
        raise ValueError('Workflow inputs changed before stage publication')
    manifest = {'stage': stage, 'directory': relative, 'input_identity': digest(plan['identity']),
                'dependencies': {s: digest(m) for s, m in manifests.items()},
                'files': files, 'produced': produced, 'elapsed_seconds': time.perf_counter() - started}
    verify_manifest(directory, manifest)
    with transaction(db):
        db.execute('UPDATE stages SET status=?,manifest=? WHERE name=?', ['complete', json.dumps(manifest), stage])
        db.execute('UPDATE attempts SET state=? WHERE stage=? AND number=?', ['complete', stage, number])
        event(db, stage, 'published', {'attempt': number, 'manifest_sha256': digest(manifest)})
    if hook:
        hook('after_publish', stage, attempt)
    return manifest


def snapshot(db, directory, status, reused, preservation, error=None):
    plan = read_plan(db)
    result = {'schema_version': 'workflow-report-v1', 'reported_at_utc': utc_now(), 'directory': str(directory),
        'status': status, 'stages': [rows_by_stage(db)[s] for s in plan['stages']],
        'attempts': [dict(r) for r in db.execute('SELECT * FROM attempts ORDER BY stage,number')],
        'reused_stages': reused, 'preservation': preservation, 'error': error,
        'notes': ['SQLite is the publication authority; this JSON is replaceable.',
                  'Restart retries an entire unfinished stage, retaining its old attempt. No raw/model/assessment writes or model fitting.']}
    for r in result['stages']:
        if r['manifest']:
            r['manifest'] = json.loads(r['manifest'])
    write_json(directory / 'report.json', result)
    return result


def run(config_path, run_name, stop_after=None, *, hook=None):
    config_path = Path(config_path).resolve()
    config, source_path, source, serving_path, root = protocol(config_path)
    simple_name(run_name)
    stages = STAGES if config['forecast']['enabled'] else STAGES[:-1]
    if stop_after is not None and stop_after not in stages:
        raise ValueError('Unknown stop-after stage')
    from streamcast.benchmark_step7b import resource_check
    resource_check(config['resources'], source_path.parent.parent)
    directory = safe_path(root, run_name)
    directory.mkdir(parents=True, exist_ok=True)
    with safe_path(directory, '.workflow.lock').open('a') as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            raise ValueError('Another workflow controller/worker holds this run lock') from exc
        identity = input_identity(config_path, config, source_path, source, serving_path)
        protected = protected_inventory(source_path, serving_path)
        plan = {'created_at_utc': utc_now(), 'identity': identity, 'configuration': config, 'workflow_config': str(config_path),
                'stages': list(stages), 'protected_inputs': protected, 'hardware': bench.hardware(directory)}
        with closing(connect(directory, plan)) as db:
            plan = read_plan(db)
            if identity != plan['identity'] or config != plan['configuration'] or list(stages) != plan['stages']:
                raise ValueError('Workflow source/configuration/model/code/dependency identity changed; use a new run name')
            if protected != plan['protected_inputs']:
                raise ValueError('Protected original inputs/results changed; preserve this run for review')
            manifests = validate_checkpoint(db, directory, plan)
            reused = []
            error = None
            status = 'failed'
            try:
                for stage in stages:
                    if stage in manifests:
                        reused.append(stage)
                        with transaction(db):
                            event(db, stage, 'reused', {'manifest_sha256': digest(manifests[stage])})
                    else:
                        r = rows_by_stage(db)[stage]
                        if r['status'] == 'running':
                            with transaction(db):
                                db.execute('UPDATE attempts SET state=? WHERE stage=? AND number=?', ['interrupted', stage, r['attempt']])
                                db.execute('UPDATE stages SET status=? WHERE name=?', ['pending', stage])
                                event(db, stage, 'recovered_interruption', {'attempt': r['attempt']})
                        print(f'Workflow {run_name}: {stage}', flush=True)
                        manifests[stage] = launch_stage(db, lock, directory, stage, manifests, plan, config, source_path, source, serving_path, hook)
                    if stage == stop_after:
                        break
                validate_checkpoint(db, directory, plan)
                status = 'complete' if len(manifests) == len(stages) else 'paused'
            except (Exception, KeyboardInterrupt) as exc:
                error = f'{type(exc).__name__}: {exc}'
                with transaction(db):
                    for r in db.execute("SELECT * FROM stages WHERE status='running'").fetchall():
                        db.execute('UPDATE stages SET status=? WHERE name=?', ['failed', r['name']])
                        db.execute('UPDATE attempts SET state=?,error=? WHERE stage=? AND number=?', ['failed', error, r['name'], r['attempt']])
                    event(db, None, 'invocation_failed', error)
            finally:
                try:
                    after = protected_inventory(source_path, serving_path)
                    unchanged = after == plan['protected_inputs']
                    preservation = {'files_checked': len(protected), 'unchanged': unchanged,
                        'changed_paths': sorted(p for p in set(after) | set(protected) if after.get(p) != protected.get(p))}
                    if input_identity(config_path, config, source_path, source, serving_path) != identity:
                        status, error = 'failed', 'Inputs/model/code changed during workflow execution'
                    if not unchanged:
                        status, error = 'failed', 'Protected original inputs/results changed during execution'
                except Exception as exc:
                    preservation = {'files_checked': len(protected), 'unchanged': False, 'error': str(exc)}
                    status, error = 'failed', f'Final preservation/identity verification failed: {exc}'
                result = snapshot(db, directory, status, reused, preservation, error)
            return result


def read_completed(config_path, run_name):
    config_path = Path(config_path).resolve()
    config, source_path, source, serving_path, root = protocol(config_path)
    directory = safe_path(root, simple_name(run_name))
    with closing(connect(directory, readonly=True)) as db:
        plan = read_plan(db)
        if plan['identity'] != input_identity(config_path, config, source_path, source, serving_path):
            raise ValueError('Completed workflow identity no longer matches')
        manifests = validate_checkpoint(db, directory, plan)
        if len(manifests) != len(plan['stages']):
            raise ValueError('Workflow is not completely published')
        return directory, plan, manifests


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--config', type=Path, default=Path('configs/workflow-step7c-v1.toml'))
    parser.add_argument('--run-name', required=True)
    parser.add_argument('--stop-after', choices=STAGES)
    args = parser.parse_args(argv)
    try:
        report = run(args.config, args.run_name, args.stop_after)
        print(f"Workflow {report['status']}: {report['directory']}/report.json")
        if report['error']:
            print(report['error'], file=sys.stderr)
        return 0 if report['status'] in {'complete', 'paused'} else 2
    except (OSError, ValueError, KeyError, sqlite3.Error) as exc:
        parser.exit(2, f'Workflow refused: {exc}\n')


if __name__ == '__main__':
    raise SystemExit(main())

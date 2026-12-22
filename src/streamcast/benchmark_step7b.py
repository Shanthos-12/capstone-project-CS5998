"""Isolated workload scaling and fixed, train-only fitting-cost measurements.

python -m streamcast.benchmark_step7b --config configs/benchmark-step7b-v1.toml --run-name NAME
"""

import argparse
from datetime import datetime
from importlib.metadata import version
import json
import math
import os
from pathlib import Path
import subprocess
import sys
import time
import traceback

from streamcast import benchmark as bench
from streamcast.config import load_config, storage_path
from streamcast.ingestion import sha256, utc_now, write_json


def checked(path, identity):
    if path.stat().st_size != identity['size_bytes'] or sha256(path) != identity['sha256']:
        raise ValueError(f'Frozen training input/artifact changed: {path}')


def training_spec(serving_path):
    """Verify only training data plus saved metadata/artifacts; no held-out rows."""
    serving_path = Path(serving_path).resolve()
    config = load_config(serving_path)
    source_path = (serving_path.parent / config['ablation']['source_config']).resolve()
    source = load_config(source_path)
    directory = storage_path(serving_path, config, 'artifacts') / 'validation-ablation'
    freeze_path = directory / 'freeze.json'
    freeze = json.loads(freeze_path.read_text())
    if freeze['schema_version'] != 'validation-ablation-v1' or freeze['configuration'] != config:
        raise ValueError('Frozen training configuration differs')
    from streamcast.validation_ablation import CANDIDATES
    name = freeze['selected_method']
    if name not in CANDIDATES or name not in freeze['models']:
        raise ValueError('Selected method is not a frozen ML candidate')
    model = freeze['models'][name]
    rounds = model['selected_iteration']
    if type(rounds) is not int or not 1 <= rounds <= model['num_boost_round']:
        raise ValueError('Invalid frozen iteration count')
    if model['features'] != CANDIDATES[name]:
        raise ValueError('Frozen feature order differs')
    for module in ['features.py', 'forecast_candidates.py', 'spatial.py', 'modelling.py']:
        if sha256(Path(__file__).with_name(module)) != freeze['code_sha256'][module]:
            raise ValueError(f'Frozen feature/training kernel differs: {module}')
    for package, expected in freeze['versions'].items():
        if version(package) != expected:
            raise ValueError(f'Frozen dependency version differs: {package}')
    processed = storage_path(source_path, source, 'processed')
    reports = storage_path(source_path, source, 'reports')
    inputs = [serving_path, source_path, processed / 'train.parquet',
              processed / 'features-train.parquet', *[reports / f'{n}.json' for n in
              ['feature-report', 'split-report', 'selected-zones', 'coverage-report', 'preprocessing-report']]]
    for path in inputs:
        checked(path, freeze['inputs'][str(path)])
    for filename in [model['model_file'], 'adjacency.json']:
        if Path(filename).name != filename:
            raise ValueError('Frozen artifact must be a simple file name')
        checked(directory / filename, freeze['artifacts'][filename])
        inputs.append(directory / filename)
    feature = json.loads((reports / 'feature-report.json').read_text())
    if feature != freeze['feature_report'] or not json.loads((reports / 'coverage-report.json').read_text())['complete']:
        raise ValueError('Frozen feature metadata/coverage differs')
    zones = feature['selected_zone_ids']
    if freeze['zone_mapping'] != {str(z): i for i, z in enumerate(sorted(zones))}:
        raise ValueError('Frozen zone encoding differs')
    interval = next(r for r in feature['split_boundaries'] if r['name'] == 'train')
    return {'serving_config': str(serving_path), 'source_config': str(source_path),
            'freeze_file': str(freeze_path), 'freeze_sha256': sha256(freeze_path),
            'processed': str(processed), 'method': name, 'features': model['features'],
            'parameters': model['parameters'], 'rounds': rounds, 'zone_mapping': freeze['zone_mapping'],
            'train_interval': interval, 'expected_rows': next(r['eligible_rows'] for r in feature['splits'] if r['split'] == 'train'),
            'inputs': bench.fingerprints(set(inputs) | {freeze_path})}


def train_only_rows(spec, feature, adjacency):
    """Use train files exclusively, including spatial history strictly at H-1."""
    import duckdb
    from streamcast.eda import records
    from streamcast.forecast_candidates import add_candidate_features
    from streamcast.modelling import load_rows
    from streamcast.spatial import add_spatial_view
    processed = Path(spec['processed'])
    temporal = load_rows(processed, 'train', feature)
    if 'neighbour_count' in spec['features']:
        start = datetime.fromisoformat(spec['train_interval']['start_utc_inclusive']).replace(tzinfo=None)
        end = datetime.fromisoformat(spec['train_interval']['end_utc_exclusive']).replace(tzinfo=None)
        with duckdb.connect() as con:
            con.execute('SET threads=2')
            con.read_parquet(str(processed / 'features-train.parquet')).create_view('temporal')
            con.read_parquet(str(processed / 'train.parquet')).create_view('observations')
            bad = con.execute("SELECT COUNT(*) FROM observations WHERE split IS DISTINCT FROM 'train' OR pickup_hour_utc IS NULL OR pickup_hour_utc < ? OR pickup_hour_utc >= ?", [start, end]).fetchone()[0]
            if bad:
                raise ValueError('Training history contains observations outside the training interval')
            add_spatial_view(con, adjacency)
            rows = records(con, 'SELECT * FROM spatial_features ORDER BY hour_start,zone_id')
        if [(r['hour_start'], r['zone_id']) for r in rows] != [(r['hour_start'], r['zone_id']) for r in temporal]:
            raise ValueError('Training spatial/temporal keys differ')
    else:
        rows = temporal
    return add_candidate_features(rows)


def execute_training(job, directory):
    """Fresh-worker operation; returns costs, no evaluation or selection metrics."""
    from streamcast.benchmark_worker import usage
    started = time.perf_counter()
    spec = training_spec(Path(job['serving_config']))
    if spec != job['spec']:
        raise ValueError('Training inputs changed after the declared plan')
    import lightgbm as lgb
    from streamcast.modelling import matrix
    freeze = json.loads(Path(spec['freeze_file']).read_text())
    adjacency = json.loads(Path(spec['freeze_file']).with_name('adjacency.json').read_text())
    verified = time.perf_counter()
    rows = train_only_rows(spec, freeze['feature_report'], adjacency)
    if len(rows) != spec['expected_rows']:
        raise ValueError('Training row count differs')
    xtrain = matrix(rows, spec['features'], spec['zone_mapping'])
    labels = [r['pickup_count'] for r in rows]
    dataset = lgb.Dataset(xtrain, label=labels, feature_name=spec['features'], categorical_feature=['zone_id'])
    prepared = time.perf_counter()
    before_fit = usage()
    # Fixed validation-selected iteration count; no valid_sets or early stopping.
    model = lgb.train(spec['parameters'], dataset, num_boost_round=spec['rounds'])
    fitted = time.perf_counter()
    after_fit = usage()
    output = directory / 'trained'
    bench.no_symlink(output)
    output.mkdir(exist_ok=False)
    path = output / 'model.txt'
    model.save_model(str(path))
    loaded = lgb.Booster(model_file=str(path))
    if loaded.feature_name() != spec['features'] or not 1 <= loaded.current_iteration() <= spec['rounds']:
        raise ValueError('Disposable model serialization failed')
    return {'method': spec['method'], 'rows': len(rows), 'feature_count': len(spec['features']),
            'requested_rounds': spec['rounds'], 'actual_rounds': loaded.current_iteration(),
            'parameters': spec['parameters'], 'train_interval': spec['train_interval'],
            'verification_seconds': verified - started, 'preparation_seconds': prepared - verified,
            'fit_seconds': fitted - prepared, 'serialization_seconds': time.perf_counter() - fitted,
            'fit_cpu_user_seconds': after_fit['cpu_user_seconds'] - before_fit['cpu_user_seconds'],
            'fit_cpu_system_seconds': after_fit['cpu_system_seconds'] - before_fit['cpu_system_seconds'],
            'peak_rss_before_fit_bytes': before_fit['peak_rss_bytes'], 'peak_rss_after_fit_bytes': after_fit['peak_rss_bytes'],
            'model_size_bytes': path.stat().st_size, 'model_sha256': sha256(path),
            'validation_rows_read': False, 'test_rows_read': False, 'accuracy_scored': False,
            'activated': False}


def training_worker(job_path):
    from streamcast.benchmark_worker import usage
    job = json.loads(job_path.read_text())
    started = time.perf_counter()
    result = {'stage': 'fixed_train_only_fit', 'status': 'failed'}
    try:
        config, source_path, _, _, _, _ = bench.protocol(Path(job['config']), 'internal-training-validation')
        allowed = source_path.parent.parent / 'artifacts/benchmarks'
        bench.no_symlink(job_path)
        if not job_path.resolve().is_relative_to(allowed.resolve()):
            raise ValueError('Training outputs must stay inside artifacts/benchmarks')
        if sha256(Path(job['config'])) != job['protocol_sha256']:
            raise ValueError('Training protocol changed')
        result['details'] = execute_training(job, job_path.parent)
        result['status'] = 'complete'
    except BaseException as exc:
        result['error'] = f'{type(exc).__name__}: {exc}'
        traceback.print_exc()
    finally:
        result.update(elapsed_seconds=time.perf_counter() - started, **usage())
        write_json(job_path.parent / 'result.json', result)
    return 0 if result['status'] == 'complete' else 2


def measure_training(job, directory, timeout):
    directory.mkdir(exist_ok=False)
    job_path = directory / 'job.json'
    write_json(job_path, job)
    started = time.perf_counter()
    timed_out = False
    with (directory / 'worker.log').open('wb') as log:
        process = subprocess.Popen([sys.executable, '-m', 'streamcast.benchmark_step7b', '--job', str(job_path)],
                                   stdout=log, stderr=subprocess.STDOUT, start_new_session=True,
                                   env=dict(os.environ, MPLCONFIGDIR=str(directory / 'matplotlib-cache')))
        try:
            try:
                process.wait(timeout=timeout)
            except subprocess.TimeoutExpired:
                timed_out = True
                bench._stop(process)
        finally:
            if process.poll() is None:
                bench._stop(process)
    result_path = directory / 'result.json'
    result = json.loads(result_path.read_text()) if result_path.is_file() else {'status': 'failed', 'error': 'Training worker exited without a result'}
    result.update(process_elapsed_seconds=time.perf_counter() - started, returncode=process.returncode, timed_out=timed_out)
    if timed_out or process.returncode != 0:
        result['status'] = 'failed'
    write_json(directory / 'measurement.json', result)
    return result


def resource_check(settings, directory):
    for key in ['minimum_free_disk_gib', 'minimum_available_memory_gib']:
        v = settings[key]
        if type(v) not in {int, float} or not math.isfinite(v) or v <= 0:
            raise ValueError('Resource limits must be positive finite GiB values')
    observed = bench.hardware(directory)
    if observed['output_filesystem_free_bytes'] < settings['minimum_free_disk_gib'] * 2**30:
        raise ValueError('Insufficient disk space for the declared benchmark guard')
    available = observed['memory'].get('MemAvailable')
    if available is None or available < settings['minimum_available_memory_gib'] * 2**30:
        raise ValueError('Available memory is unknown or below the declared benchmark guard')
    return observed


def validate(config):
    t = config['training']
    if t['method'] != 'frozen_selected_fixed_rounds_train_only' or config['api']['enabled']:
        raise ValueError('Step 7B requires fixed train-only fitting and API load disabled')
    for key, high in [('repetitions', 10), ('timeout_seconds', 7200)]:
        if type(t[key]) is not int or not 1 <= t[key] <= high:
            raise ValueError(f'Invalid training {key}')


def render_report(report, directory):
    scaling = report.get('scaling', {})
    stages = scaling.get('stages', [])
    table = []
    for workload in dict.fromkeys(s['workload'] for s in stages if s['stage'] != 'replay'):
        group = [s for s in stages if s['workload'] == workload]
        row = {'workload': workload, 'failures': sum(s['status'] != 'complete' for s in group)}
        for stage in bench.STAGES:
            subset = [s for s in group if s['stage'] == stage and s['status'] == 'complete']
            row[f'{stage}_median_seconds'] = bench.summary([s['elapsed_seconds'] for s in subset])['p50']
        sources = [s for s in group if s['stage'] == 'source_verification' and s['status'] == 'complete']
        features = [s for s in group if s['stage'] == 'features' and s['status'] == 'complete']
        row.update(completed_repetitions=len(features), raw_rows=sources[0]['details']['raw_rows'] if sources else None,
                   input_bytes=sources[0]['details']['input_bytes'] if sources else None,
                   max_process_rss_bytes=max((s['peak_rss_bytes'] for s in group if s.get('peak_rss_bytes')), default=None),
                   median_output_bytes=bench.summary([s['output_bytes'] for s in features])['p50'])
        table.append(row)
    training = [{'repetition': r['repetition'], 'status': r['status'],
                 **{k: r.get(k) for k in ['elapsed_seconds', 'process_elapsed_seconds', 'peak_rss_bytes', 'cpu_user_seconds', 'cpu_system_seconds']},
                 **r.get('details', {})} for r in report['training']]
    bench._csv(directory / 'pipeline-comparison.csv', table, list(table[0]) if table else ['workload', 'failures'])
    bench._csv(directory / 'training.csv', training, ['repetition', 'status', 'rows', 'feature_count', 'requested_rounds', 'actual_rounds',
               'verification_seconds', 'preparation_seconds', 'fit_seconds', 'serialization_seconds', 'elapsed_seconds',
               'process_elapsed_seconds', 'cpu_user_seconds', 'cpu_system_seconds', 'fit_cpu_user_seconds', 'fit_cpu_system_seconds',
               'peak_rss_bytes', 'peak_rss_before_fit_bytes', 'peak_rss_after_fit_bytes', 'model_size_bytes', 'model_sha256'])
    passed = [r for r in training if r['status'] == 'complete']
    report['pipeline_comparison'] = table
    report['training_summary'] = {'fit_seconds': bench.summary([r['fit_seconds'] for r in passed]),
        'worker_seconds': bench.summary([r['elapsed_seconds'] for r in passed]),
        'peak_rss_bytes': bench.summary([r['peak_rss_bytes'] for r in passed if r.get('peak_rss_bytes') is not None]),
        'failures': sum(r['status'] != 'complete' for r in training)}
    def fmt(v):
        return 'unavailable' if v is None else f'{v:.3f}'
    p = report.get('preservation', {})
    h = report['hardware']
    spec = report['training_spec']
    lines = ['# StreamCast Step 7B scaling and training-cost report', '',
        f"Status: **{report['status']}**. Generated {report['finished_at_utc']}.", '',
        f"Run: `{directory.name}`. Protocol SHA-256: `{report['protocol_sha256']}`.",
        f"Protected files checked: {p.get('files_checked', 'unavailable')}; unchanged: {p.get('unchanged', 'unavailable')}.", '',
        '## Machine and protocol', '',
        f"CPU: {h['cpu_model']}; allowed CPUs: {h['allowed_cpus']}; Python: {h['python']}; platform: {h['platform']}.",
        f"Memory bytes: `{h['memory']}`. Initial free disk bytes: {h['output_filesystem_free_bytes']}.",
        f"Dependency versions: `{h['versions']}`.",
        f"Prefix order: {report['protocol']['benchmark']['month_counts']}; {report['protocol']['benchmark']['repetitions']} repetitions each, sequential fresh workers. Fixed fitting follows all scaling/replay work.", '',
        '## Preparation scaling', '',
        '| Months | Repeats completed | Raw rows | Input bytes | Verify median s | Preprocess median s | Split median s | Features median s | Max process RSS MiB | Median prepared output bytes | Failed stages |',
        '| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |']
    for r in table:
        values = [r[f'{s}_median_seconds'] for s in bench.STAGES]
        rss = r['max_process_rss_bytes']
        lines.append(f"| {r['workload']} | {r['completed_repetitions']} | {r['raw_rows']} | {r['input_bytes']} | " + ' | '.join(fmt(v) for v in values) + f" | {fmt(rss / 2**20 if rss else None)} | {r['median_output_bytes']} | {r['failures']} |")
    lines += ['', 'Timings are worker operation medians. Verification is an extra audit; preprocessing includes its own verification, validation, coverage-aware aggregation, hashing and writes. Outputs are cumulative processed/report bytes after features, not incremental stage sizes. RSS is the maximum lifetime high-water mark of any preparation worker, not a sum or fitting-only memory.',
        'Benchmark-only 70/15/15 chronological splits select their zones from their training portion. They do not redefine annual splits, zones or accuracy. The 12-month case exercises the existing New York DST quarantine and missing-history rules.',
        f"Raw scaling measurements, per-stage p95/CPU/RSS, source identities and repeated two-hour replay checks: `{report['scaling_directory']}`. API load is disabled; Step 7A remains the serving benchmark. The reused scaling engine retains its original Step 7A report title.", '',
        '## Controlled fitting cost', '',
        f"Frozen method: `{spec['method']}`; {len(spec['features'])} features; {spec['rounds']} fixed boosting rounds; parameters: `{spec['parameters']}`.",
        f"Training interval: [{spec['train_interval']['start_utc_inclusive']}, {spec['train_interval']['end_utc_exclusive']}); expected eligible rows: {spec['expected_rows']}.",
        f"Freeze SHA-256: `{spec['freeze_sha256']}`.", '',
        '| Repeat | Status | Rows | Actual rounds | Verify s | Preparation s | Fit s | Serialization s | Whole worker operation s | Peak worker RSS MiB | Model bytes |',
        '| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |']
    for r in training:
        rss = r.get('peak_rss_bytes')
        lines.append(f"| {r['repetition']} | {r['status']} | {r.get('rows', 'unavailable')} | {r.get('actual_rounds', 'unavailable')} | " + ' | '.join(fmt(r.get(k)) for k in ['verification_seconds', 'preparation_seconds', 'fit_seconds', 'serialization_seconds', 'elapsed_seconds']) + f" | {fmt(rss / 2**20 if rss else None)} | {r.get('model_size_bytes', 'unavailable')} |")
    stats = report['training_summary']
    lines += ['', f"Fit median seconds: {fmt(stats['fit_seconds']['p50'])}; p95: {fmt(stats['fit_seconds']['p95'])}; successful repeats: {stats['fit_seconds']['n']}; failed repeats: {stats['failures']}.",
        'Fit timing wraps lgb.train, including lazy Dataset construction/binning. Preparation includes training-row reads, spatial H−1 history, calendar/trend features and matrix/label creation. Verification/imports and model serialization/reload are recorded separately; process wall time also includes interpreter startup. Training RSS includes the whole fresh worker and native allocations; pre/post-fit RSS are cumulative high-water marks, not incremental fitting allocations.',
        'The saved validation choice supplies settings and the fixed iteration count. Only train.parquet and features-train.parquet supply training rows; no validation/test Dataset, early stopping, prediction accuracy scoring, model selection or deployment activation occurs. Disposable model copies stay in this run. Integrity hashing may read protected held-out files as bytes; it does not materialize their targets for fitting.', '',
        '## Limits and preservation', '',
        'OS caches are uncontrolled and may be warmed by hashing or earlier repetitions; no cache eviction or unrelated process shutdown occurs. Small repeated samples are descriptive. The earlier one-month Step 7A report remains a separate-session reference, not a controlled speedup baseline. Preparation scaling does not establish full-year event-replay throughput or distributed scalability. Fitting measures the fixed annual training cohort, not a growing-data learning experiment or a new accuracy result.',
        'Before/after hashes include existing raw/prepared/model/result roots, existing benchmark outputs, current code and this protocol. New outputs occupy fresh sibling benchmark directories. Existing paths are never used for writes. A stage, training, timeout or preservation failure prevents completion. Independent reproduction, broader recovery and final handoff remain Step 7 work.']
    if report.get('error'):
        lines += ['', f"Execution error: `{report['error']}`"]
    write_json(directory / 'report.json', report)
    (directory / 'report.md').write_text('\n'.join(lines) + '\n')


def run(config_path, run_name):
    config_path = Path(config_path).resolve()
    config, source_path, _, serving_path, _, directory = bench.protocol(config_path, run_name)
    validate(config)
    scaling_directory = directory.with_name(run_name + '-scaling')
    bench.no_symlink(directory)
    bench.no_symlink(scaling_directory)
    if directory.exists() or scaling_directory.exists():
        raise FileExistsError('Preserve existing Step 7B outputs; use a new run name')
    spec = training_spec(serving_path)
    # This parent exists in the source project even on the first benchmark run.
    machine = resource_check(config['resources'], source_path.parent.parent)
    directory.parent.mkdir(parents=True, exist_ok=True)
    directory.mkdir(exist_ok=False)
    roots = bench.protected_roots(source_path, serving_path) | {directory.parent}
    excluded = [directory, scaling_directory]
    code = {p.resolve() for p in Path(__file__).parent.glob('*.py')}
    code.update(p.resolve() for p in Path(__file__).with_name('dashboard').glob('*') if p.is_file())
    def inventory():
        return bench.fingerprints(bench._files(roots, excluded) | code | {config_path})
    before = inventory()
    plan = {'schema_version': 'benchmark-step7b-v1', 'started_at_utc': utc_now(), 'protocol': config,
            'protocol_sha256': sha256(config_path), 'hardware': machine, 'training_spec': spec,
            'protected_inputs': before, 'scaling_directory': str(scaling_directory),
            'code_sha256': {p.name: sha256(p) for p in sorted(code)},
            'measurement_order': 'declared prefix order and repetitions, replay, then fixed training repetitions; fresh workers; uncontrolled OS caches'}
    write_json(directory / 'plan.json', plan)
    report = {**plan, 'status': 'failed', 'training': []}
    try:
        report['scaling'] = bench.run_benchmark(config_path, scaling_directory.name)
        if report['scaling']['status'] != 'complete':
            raise ValueError('Scaling benchmark failed; training was not started')
        for repetition in range(1, config['training']['repetitions'] + 1):
            resource_check(config['resources'], directory)
            print(f'Step 7B fixed train-only fit, repetition {repetition}', flush=True)
            result = measure_training({'config': str(config_path), 'protocol_sha256': plan['protocol_sha256'],
                                       'serving_config': str(serving_path), 'spec': spec},
                                      directory / f'training-r{repetition}', config['training']['timeout_seconds'])
            result['repetition'] = repetition
            report['training'].append(result)
            if result['status'] != 'complete':
                raise ValueError('Training-cost worker failed; see its retained log and measurement')
        report['status'] = 'complete'
    except (Exception, KeyboardInterrupt) as exc:
        report['error'] = f'{type(exc).__name__}: {exc}'
    finally:
        try:
            after = inventory()
            changed = sorted(p for p in set(before) | set(after) if before.get(p) != after.get(p))
            report['preservation'] = {'files_checked': len(before), 'unchanged': not changed, 'changed_paths': changed}
            if changed:
                report.update(status='failed', error='Protected inputs, model, results, prior benchmarks or code changed')
        except Exception as exc:
            report.update(status='failed', error=f'Preservation verification failed: {exc}')
        report['finished_at_utc'] = utc_now()
        report['directory'] = str(directory)
        render_report(report, directory)
    return report


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--config', type=Path, default=Path('configs/benchmark-step7b-v1.toml'))
    parser.add_argument('--run-name')
    parser.add_argument('--job', type=Path, help=argparse.SUPPRESS)
    args = parser.parse_args(argv)
    if args.job:
        return training_worker(args.job)
    if not args.run_name:
        parser.error('--run-name is required')
    try:
        report = run(args.config, args.run_name)
        print(f"Step 7B {report['status']}: {report['directory']}/report.md")
        return 0 if report['status'] == 'complete' else 2
    except (OSError, ValueError, KeyError) as exc:
        parser.exit(2, f'Step 7B failed before measurement: {exc}\n')


if __name__ == '__main__':
    raise SystemExit(main())

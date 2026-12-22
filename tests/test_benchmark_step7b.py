"""Synthetic fixed-fit isolation, training-cutoff and benchmark failure cases."""

from importlib.metadata import version
import json
from pathlib import Path
import subprocess
import sys

import duckdb
import pytest

from streamcast import benchmark as bench
from streamcast import benchmark_step7b as step
from streamcast.config import load_config
from streamcast.ingestion import sha256, write_json
from streamcast.validation_ablation import CANDIDATES
from test_validation_ablation import project as ablation_project


def project(tmp_path):
    """Labelled synthetic freeze, not an actual validation selection or result."""
    serving = ablation_project(tmp_path)
    source = serving.with_name('pilot.toml')
    # The original modelling fixture predates the benchmark's explicit DST field.
    source.write_text(source.read_text().replace('[data]', '[data]\nambiguous_time_policy="quarantine_hours"'))
    config = load_config(serving)
    directory = tmp_path / 'artifacts/ablation/validation-ablation'
    directory.mkdir()
    reports = tmp_path / 'docs/reports'
    processed = tmp_path / 'data/processed'
    feature = json.loads((reports / 'feature-report.json').read_text())
    name = 'spatial_holiday_trend'
    (directory / 'synthetic-reference.txt').write_text('synthetic identity marker; never loaded as a model')
    write_json(directory / 'adjacency.json', {'fixture': 'synthetic', 'neighbours': {'1': [2], '2': [1]}})
    paths = {serving, source, processed / 'train.parquet', processed / 'features-train.parquet',
             *[reports / f'{n}.json' for n in ['feature-report', 'split-report', 'selected-zones', 'coverage-report', 'preprocessing-report']]}
    freeze = {'fixture': 'synthetic', 'schema_version': 'validation-ablation-v1',
        'configuration': config, 'selected_method': name,
        'models': {name: {'features': CANDIDATES[name], 'selected_iteration': 3, 'num_boost_round': 3,
            'model_file': 'synthetic-reference.txt', 'parameters': {'objective': 'poisson', 'metric': 'l1',
                'num_threads': 1, 'seed': 42, 'deterministic': True, 'force_col_wise': True,
                'verbosity': -1, 'num_leaves': 7, 'min_data_in_leaf': 5}}},
        'zone_mapping': {'1': 0, '2': 1}, 'feature_report': feature,
        'inputs': {str(p): {'size_bytes': p.stat().st_size, 'sha256': sha256(p)} for p in paths},
        'artifacts': {p.name: {'size_bytes': p.stat().st_size, 'sha256': sha256(p)} for p in directory.iterdir()},
        'code_sha256': {n: sha256(Path(step.__file__).with_name(n)) for n in ['features.py', 'forecast_candidates.py', 'spatial.py', 'modelling.py']},
        'versions': {n: version(n) for n in ['duckdb', 'lightgbm', 'numpy', 'scipy', 'shapely', 'streamcast-capstone']}}
    write_json(directory / 'freeze.json', freeze)
    protocol = serving.with_name('benchmark.toml')
    protocol.write_text('''[benchmark]
source_config="pilot.toml"
serving_config="ablation.toml"
output_root="../artifacts/benchmarks"
month_counts=[1]
repetitions=1
stage_timeout_seconds=30
[split]
method="chronological_whole_hours"
rounding="cumulative_floor"
train_fraction=0.7
validation_fraction=0.15
test_fraction=0.15
[replay]
start="2025-01-25T12:00:00Z"
end="2025-01-25T14:00:00Z"
batch_size=2
[api]
enabled=false
warmup_requests=1
requests_per_condition=4
concurrency=[1,2]
startup_timeout_seconds=15
request_timeout_seconds=5
warm_p95_target_ms=500
[training]
method="frozen_selected_fixed_rounds_train_only"
repetitions=1
timeout_seconds=30
[resources]
minimum_free_disk_gib=0.001
minimum_available_memory_gib=0.001
''')
    return protocol, serving, directory


def job_for(protocol, serving):
    return {'config': str(protocol), 'protocol_sha256': sha256(protocol),
            'serving_config': str(serving), 'spec': step.training_spec(serving)}


def test_fit_uses_only_train_files_and_never_a_validation_dataset(tmp_path, monkeypatch):
    protocol, serving, _ = project(tmp_path)
    job = job_for(protocol, serving)
    denied = ['validation.parquet', 'test.parquet', 'features-validation.parquet', 'features-test.parquet', 'modeling-hourly.parquet', 'features-all.parquet']
    for name in denied:
        (tmp_path / 'data/processed' / name).write_bytes(b'forbidden synthetic held-out/shared observations')
    real_open = Path.open
    def guarded(path, *args, **kwargs):
        if path.name in denied:
            raise AssertionError('Non-training source opened')
        return real_open(path, *args, **kwargs)
    monkeypatch.setattr(Path, 'open', guarded)
    import lightgbm as lgb
    real_train = lgb.train
    def train(*args, **kwargs):
        assert 'valid_sets' not in kwargs and 'callbacks' not in kwargs
        assert kwargs['num_boost_round'] == 3
        return real_train(*args, **kwargs)
    monkeypatch.setattr(lgb, 'train', train)
    output = tmp_path / 'worker'
    output.mkdir()
    details = step.execute_training(job, output)
    assert details['rows'] == 704 and details['feature_count'] == 17
    assert details['fit_seconds'] > 0 and details['model_size_bytes'] > 0
    assert not any(details[k] for k in ['validation_rows_read', 'test_rows_read', 'accuracy_scored', 'activated'])
    assert 'mae' not in details and (output / 'trained/model.txt').exists()


def test_fresh_training_worker_resource_measurement_and_saved_model(tmp_path):
    protocol, serving, _ = project(tmp_path)
    output = tmp_path / 'artifacts/benchmarks/synthetic-training'
    output.parent.mkdir(parents=True)
    result = step.measure_training(job_for(protocol, serving), output, 30)
    assert result['status'] == 'complete', (output / 'worker.log').read_text()
    assert result['returncode'] == 0 and not result['timed_out']
    assert result['peak_rss_bytes'] > 0 and result['process_elapsed_seconds'] >= result['elapsed_seconds']
    assert result['details']['rows'] == 704
    assert sha256(output / 'trained/model.txt') == result['details']['model_sha256']
    with pytest.raises(FileExistsError):
        step.measure_training(job_for(protocol, serving), output, 30)


@pytest.mark.parametrize('target', ['train.parquet', 'features-train.parquet', 'synthetic-reference.txt', 'adjacency.json'])
def test_changed_frozen_inputs_refuse_training(tmp_path, target):
    _, serving, directory = project(tmp_path)
    path = (directory if target in ['synthetic-reference.txt', 'adjacency.json'] else tmp_path / 'data/processed') / target
    path.write_bytes(b'explicit synthetic corruption')
    with pytest.raises(ValueError, match='changed'):
        step.training_spec(serving)


def test_spatial_training_history_outside_cutoff_is_refused(tmp_path):
    _, serving, directory = project(tmp_path)
    spec = step.training_spec(serving)
    path = tmp_path / 'data/processed/train.parquet'
    staged = path.with_suffix('.new.parquet')
    with duckdb.connect() as con:
        con.read_parquet(str(path)).create_view('original')
        con.sql("SELECT * REPLACE (TIMESTAMP '2026-01-01' AS pickup_hour_utc) FROM original").write_parquet(str(staged))
    staged.replace(path)
    freeze = json.loads((directory / 'freeze.json').read_text())
    with pytest.raises(ValueError, match='outside the training interval'):
        step.train_only_rows(spec, freeze['feature_report'], json.loads((directory / 'adjacency.json').read_text()))


@pytest.mark.parametrize('change', [('method', 'retune'), ('repetitions', True), ('repetitions', 0), ('timeout_seconds', 0)])
def test_invalid_training_protocol_refuses(change):
    config = {'training': {'method': 'frozen_selected_fixed_rounds_train_only', 'repetitions': 3, 'timeout_seconds': 30}, 'api': {'enabled': False}}
    config['training'][change[0]] = change[1]
    with pytest.raises(ValueError):
        step.validate(config)


def test_resource_guard_refuses_before_output_creation(tmp_path, monkeypatch):
    protocol, _, _ = project(tmp_path)
    monkeypatch.setattr(bench, 'hardware', lambda p: {'output_filesystem_free_bytes': 0, 'memory': {'MemAvailable': 0}})
    with pytest.raises(ValueError, match='disk space'):
        step.run(protocol, 'insufficient')
    assert not (tmp_path / 'artifacts/benchmarks/insufficient').exists()


def test_timeout_stops_training_child_and_retains_failure(tmp_path, monkeypatch):
    real = subprocess.Popen
    children = []
    def launch(*args, **kwargs):
        p = real([sys.executable, '-c', 'import time; time.sleep(20)'], **kwargs)
        children.append(p)
        return p
    monkeypatch.setattr(step.subprocess, 'Popen', launch)
    result = step.measure_training({'fixture': 'synthetic timeout'}, tmp_path / 'worker', 0.05)
    assert result['status'] == 'failed' and result['timed_out'] and children[0].poll() is not None


def test_failed_scaling_stops_fits_and_retains_failed_report(tmp_path, monkeypatch):
    protocol, _, _ = project(tmp_path)
    monkeypatch.setattr(bench, 'run_benchmark', lambda *a: {'status': 'failed', 'stages': []})
    monkeypatch.setattr(step, 'measure_training', lambda *a: pytest.fail('Fit must not follow failed scaling'))
    result = step.run(protocol, 'failed-scaling')
    assert result['status'] == 'failed' and result['training'] == [] and result['preservation']['unchanged']
    directory = Path(result['directory'])
    assert (directory / 'report.md').exists() and (directory / 'training.csv').exists()
    assert result['training_summary']['fit_seconds']['n'] == 0
    with pytest.raises(FileExistsError):
        step.run(protocol, 'failed-scaling')


def test_prior_benchmark_mutation_invalidates_otherwise_complete_run(tmp_path, monkeypatch):
    protocol, _, _ = project(tmp_path)
    prior = tmp_path / 'artifacts/benchmarks/prior-evidence/report.md'
    prior.parent.mkdir(parents=True)
    prior.write_text('synthetic original benchmark evidence')
    def scaling(*args):
        prior.write_text('synthetic alteration detected by outer preservation check')
        return {'status': 'complete', 'stages': []}
    monkeypatch.setattr(bench, 'run_benchmark', scaling)
    monkeypatch.setattr(step, 'measure_training', lambda *a: {'status': 'complete', 'details': {'fit_seconds': 0.1}, 'elapsed_seconds': 0.2})
    report = step.run(protocol, 'mutation')
    assert report['status'] == 'failed' and not report['preservation']['unchanged']
    assert str(prior) in report['preservation']['changed_paths']


def test_changed_planned_training_spec_fails_before_fitting(tmp_path):
    protocol, serving, _ = project(tmp_path)
    job = job_for(protocol, serving)
    job['spec']['rounds'] += 1
    directory = tmp_path / 'artifacts/benchmarks/changed-plan'
    directory.parent.mkdir(parents=True)
    result = step.measure_training(job, directory, 30)
    assert result['status'] == 'failed' and result['returncode'] != 0
    assert 'changed after' in result['error'] and not (directory / 'trained').exists()


def test_successful_driver_report_keeps_training_costs_separate(tmp_path, monkeypatch):
    protocol, _, _ = project(tmp_path)
    monkeypatch.setattr(bench, 'run_benchmark', lambda *a: {'status': 'complete', 'stages': []})
    report = step.run(protocol, 'synthetic-complete')
    assert report['status'] == 'complete' and report['preservation']['unchanged']
    assert len(report['training']) == 1 and report['training_summary']['fit_seconds']['n'] == 1
    assert report['training'][0]['details']['rows'] == 704
    directory = Path(report['directory'])
    assert 'fit_seconds' in (directory / 'training.csv').read_text()
    assert 'no validation/test Dataset' in (directory / 'report.md').read_text()

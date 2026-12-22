"""Synthetic stage publication, corruption, restart and owned-process failure cases."""

from contextlib import closing
from dataclasses import replace
import fcntl
import json
import os
from pathlib import Path
import shutil
import signal
import sqlite3
import subprocess
import sys
import time

import pytest

from streamcast import workflow as wf
from streamcast import workflow_verification as verification
from streamcast.ingestion import sha256, write_json
from streamcast.prediction import utc
from test_benchmark import project as benchmark_project


def project(tmp_path):
    _, source, predictor = benchmark_project(tmp_path)
    with source.open('a') as handle:
        handle.write('''\n[splits]
method="chronological_whole_hours"
rounding="cumulative_floor"
train_fraction=0.7
validation_fraction=0.15
test_fraction=0.15
''')
    config = source.with_name('workflow.toml')
    config.write_text('''[workflow]
source_config="pilot.toml"
serving_config="pilot.toml"
output_root="../artifacts/workflows"
stage_timeout_seconds=30
[forecast]
enabled=false
start="2025-01-25T12:00:00Z"
end="2025-01-25T14:00:00Z"
[resources]
minimum_free_disk_gib=0.001
minimum_available_memory_gib=0.001
''')
    return config, source, predictor


def directory(config, name):
    return config.parent.parent / 'artifacts/workflows' / name


def ledger(config, name):
    with closing(wf.connect(directory(config, name), readonly=True)) as db:
        return wf.rows_by_stage(db), [dict(r) for r in db.execute('SELECT * FROM attempts ORDER BY stage,number')]


def test_pause_resume_and_completed_reuse_equal_independent_outputs(tmp_path):
    config, source, _ = project(tmp_path)
    raw = source.parent.parent / 'data/raw/yellow_tripdata_2025-01.parquet'
    original = sha256(raw)
    paused = wf.run(config, 'resumed', 'split')
    assert paused['status'] == 'paused'
    assert [r['status'] for r in paused['stages']] == ['complete', 'complete', 'complete', 'pending']
    resumed = wf.run(config, 'resumed')
    assert resumed['status'] == 'complete' and resumed['reused_stages'] == ['sources', 'preprocess', 'split']
    assert wf.run(config, 'reference')['status'] == 'complete'
    comparison = verification.compare(config, 'resumed', 'reference', tmp_path / 'comparison')
    assert comparison['equal'] and len(comparison['parquet_outputs']) == 12
    assert all(r['byte_identical'] for r in comparison['parquet_outputs'])
    before = ledger(config, 'resumed')[1]
    (directory(config, 'resumed') / 'report.json').write_text('interrupted non-authoritative summary export')
    repeated = wf.run(config, 'resumed')
    assert repeated['status'] == 'complete' and repeated['reused_stages'] == list(wf.STAGES[:-1])
    assert ledger(config, 'resumed')[1] == before
    assert repeated['preservation']['unchanged'] and sha256(raw) == original


@pytest.mark.parametrize('stage', ['preprocess', 'split', 'features'])
@pytest.mark.parametrize('boundary', ['before_publish', 'after_publish'])
def test_failure_at_publication_boundaries_recovers_without_partial_reuse(tmp_path, stage, boundary):
    config, _, _ = project(tmp_path)
    def fail(phase, name, attempt):
        if phase == boundary and name == stage:
            raise RuntimeError('labelled synthetic publication failure')
    failed = wf.run(config, 'interrupted', hook=fail)
    assert failed['status'] == 'failed'
    rows, attempts = ledger(config, 'interrupted')
    assert rows[stage]['status'] == ('failed' if boundary == 'before_publish' else 'complete')
    if boundary == 'before_publish':
        assert rows[stage]['manifest'] is None
    recovered = wf.run(config, 'interrupted')
    assert recovered['status'] == 'complete', recovered['error']
    rows, attempts = ledger(config, 'interrupted')
    assert rows[stage]['attempt'] == (2 if boundary == 'before_publish' else 1)
    assert recovered['preservation']['unchanged']


def test_failure_during_input_copy_allocates_a_new_attempt_on_retry(tmp_path, monkeypatch):
    config, _, _ = project(tmp_path)
    assert wf.run(config, 'copy-failure', 'preprocess')['status'] == 'paused'
    real = wf.seed
    def fail(*args):
        real(*args)
        raise OSError('labelled synthetic input-copy interruption')
    monkeypatch.setattr(wf, 'seed', fail)
    assert wf.run(config, 'copy-failure')['status'] == 'failed'
    monkeypatch.setattr(wf, 'seed', real)
    assert wf.run(config, 'copy-failure')['status'] == 'complete'
    rows, _ = ledger(config, 'copy-failure')
    assert rows['split']['attempt'] == 2


@pytest.mark.parametrize('kind', ['changed', 'missing', 'extra', 'symlink'])
def test_published_corruption_refuses_downstream_reuse(tmp_path, kind):
    config, _, _ = project(tmp_path)
    wf.run(config, 'published', 'preprocess')
    rows, before = ledger(config, 'published')
    manifest = json.loads(rows['preprocess']['manifest'])
    attempt = directory(config, 'published') / manifest['directory']
    path = attempt / 'processed/hourly-demand-2025-01.parquet'
    if kind == 'changed':
        data = bytearray(path.read_bytes()); data[-10] ^= 1; path.write_bytes(data)
    elif kind == 'missing':
        path.unlink()
    elif kind == 'extra':
        (attempt / 'processed/unpublished.parquet').write_bytes(b'synthetic unexpected payload')
    else:
        original = tmp_path / 'original-published-data.parquet'
        path.rename(original)
        path.symlink_to(original)
    with pytest.raises((ValueError, OSError), match='changed|symlinks'):
        wf.run(config, 'published')
    assert ledger(config, 'published')[1] == before


@pytest.mark.parametrize('target', ['source', 'configuration', 'manifest'])
def test_changed_inputs_require_a_new_run_identity(tmp_path, target):
    config, source, _ = project(tmp_path)
    wf.run(config, 'fixed', 'sources')
    if target == 'source':
        path = source.parent.parent / 'data/raw/yellow_tripdata_2025-01.parquet'
        data = bytearray(path.read_bytes()); data[-10] ^= 1; path.write_bytes(data)
    elif target == 'configuration':
        source.write_text(source.read_text() + '\n# synthetic identity change\n')
    else:
        path = source.parent.parent / 'data/raw/yellow_tripdata_2025-01.parquet.manifest.json'
        path.write_text(path.read_text() + '\n')
    with pytest.raises(ValueError, match='identity changed'):
        wf.run(config, 'fixed')


def test_missing_input_and_failed_source_validation_never_create_zero_demand(tmp_path):
    config, source, _ = project(tmp_path)
    raw = source.parent.parent / 'data/raw/yellow_tripdata_2025-01.parquet'
    manifest = raw.with_name(raw.name + '.manifest.json')
    document = json.loads(manifest.read_text())
    document['size_bytes'] += 1
    write_json(manifest, document)
    result = wf.run(config, 'invalid-source')
    assert result['status'] == 'failed'
    rows, _ = ledger(config, 'invalid-source')
    assert rows['sources']['manifest'] is None and rows['preprocess']['attempt'] == 0
    raw.unlink()
    with pytest.raises(FileNotFoundError):
        wf.run(config, 'missing-source')


def test_one_controller_lock_and_symlink_namespace_refusal(tmp_path):
    config, _, _ = project(tmp_path)
    wf.run(config, 'locked', 'sources')
    with (directory(config, 'locked') / '.workflow.lock').open('a') as handle:
        fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
        with pytest.raises(ValueError, match='run lock'):
            wf.run(config, 'locked')
    target = tmp_path / 'redirect'
    target.mkdir()
    directory(config, 'symlink').symlink_to(target, target_is_directory=True)
    with pytest.raises(ValueError, match='symlinks'):
        wf.run(config, 'symlink')
    assert not list(target.iterdir())


def test_checkpoint_dependency_tampering_is_refused(tmp_path):
    config, _, _ = project(tmp_path)
    wf.run(config, 'ledger', 'preprocess')
    with closing(wf.connect(directory(config, 'ledger'))) as db:
        row = db.execute("SELECT manifest FROM stages WHERE name='preprocess'").fetchone()
        manifest = json.loads(row[0]); manifest['dependencies']['sources'] = 'synthetic altered digest'
        db.execute("UPDATE stages SET manifest=? WHERE name='preprocess'", [json.dumps(manifest)])
    with pytest.raises(ValueError, match='upstream identities'):
        wf.run(config, 'ledger')


def test_worker_timeout_stops_owned_process_and_keeps_stage_unpublished(tmp_path, monkeypatch):
    config, _, _ = project(tmp_path)
    config.write_text(config.read_text().replace('stage_timeout_seconds=30', 'stage_timeout_seconds=1'))
    real = subprocess.Popen
    children = []
    def launch(*args, **kwargs):
        p = real([sys.executable, '-c', 'import time; time.sleep(20)'], **kwargs)
        children.append(p)
        return p
    monkeypatch.setattr(wf.subprocess, 'Popen', launch)
    result = wf.run(config, 'timeout')
    assert result['status'] == 'failed' and 'timed out' in result['error']
    assert all(p.poll() is not None for p in children)
    rows, _ = ledger(config, 'timeout')
    assert rows['sources']['status'] == 'failed' and rows['sources']['manifest'] is None


def test_actual_process_group_kill_resume_and_comparison(tmp_path):
    config, _, _ = project(tmp_path)
    report = verification.verify(config, 'actual-kill')
    assert report['status'] == 'complete', report.get('error')
    assert report['interruption']['controller_returncode'] == -signal.SIGKILL
    assert report['resumed_reused_stages'] == ['sources', 'preprocess', 'split']
    assert report['complete_run_reused_stages'] == list(wf.STAGES[:-1])
    assert report['comparison']['equal'] and report['preservation']['unchanged']
    rows, attempts = ledger(config, 'actual-kill-resumed')
    assert rows['features']['attempt'] == 2
    assert [a['state'] for a in attempts if a['stage'] == 'features'] == ['interrupted', 'complete']
    with pytest.raises(FileExistsError):
        verification.verify(config, 'actual-kill')


def test_forecasts_use_private_rebuilt_history_and_refuse_incompatible_data(tmp_path, monkeypatch):
    from streamcast.annual_prediction import AnnualHistory, AnnualPredictor
    from streamcast.workflow_worker import forecast_from_prepared
    config, source, synthetic = project(tmp_path)
    assert wf.run(config, 'forecast-inputs')['status'] == 'complete'
    root, _, manifests = wf.read_completed(config, 'forecast-inputs')
    split_attempt = root / manifests['split']['directory']
    feature_attempt = root / manifests['features']['directory']
    target = tmp_path / 'private-forecast'
    (target / 'processed').mkdir(parents=True)
    (target / 'reports').mkdir()
    for name in ['split-report', 'selected-zones']:
        shutil.copyfile(split_attempt / f'reports/{name}.json', target / f'reports/{name}.json')
    shutil.copyfile(feature_attempt / 'reports/feature-report.json', target / 'reports/feature-report.json')
    own = target / 'processed/modeling-hourly.parquet'
    shutil.copyfile(split_attempt / 'processed/modeling-hourly.parquet', own)
    cp = target / 'pipeline.toml'
    c = wf.load_config(source)
    wf.bench.write_pipeline_config(cp, c, source, c['data']['months'], c['splits'])
    reference = tmp_path / 'synthetic-frozen-history.parquet'
    shutil.copyfile(own, reference)
    split = json.loads((target / 'reports/split-report.json').read_text())
    end = utc(split['splits'][0]['end_utc_exclusive'])
    bundle = replace(synthetic.bundle, training_end=end)
    base = AnnualPredictor(bundle, AnnualHistory(reference, synthetic.history.start, synthetic.history.end, synthetic.history.zone_names))
    monkeypatch.setattr('streamcast.annual_prediction.load_dashboard_predictor', lambda path: base)
    seen = []
    real = AnnualHistory.features_at
    def capture(self, *args, **kwargs):
        seen.append(self.path)
        return real(self, *args, **kwargs)
    monkeypatch.setattr(AnnualHistory, 'features_at', capture)
    result = forecast_from_prepared(cp, source, {'start': '2025-01-25T12:00:00Z', 'end': '2025-01-25T14:00:00Z'})
    assert result['history_matches_frozen'] and len(result['forecasts']) == 2
    assert seen == [own, own]
    own.write_bytes(b'synthetic changed rebuilt history')
    with pytest.raises(ValueError, match='differs from the frozen'):
        forecast_from_prepared(cp, source, {'start': '2025-01-25T12:00:00Z', 'end': '2025-01-25T14:00:00Z'})


def test_missing_ordinary_source_hour_blocks_preprocessing_publication(tmp_path):
    import duckdb
    from test_preprocessing import stamp_manifest
    config, source, _ = project(tmp_path)
    raw = source.parent.parent / 'data/raw/yellow_tripdata_2025-01.parquet'
    temporary = raw.with_suffix('.staged.parquet')
    with duckdb.connect() as con:
        con.read_parquet(str(raw)).create_view('synthetic')
        con.sql("SELECT * FROM synthetic WHERE tpep_pickup_datetime IS DISTINCT FROM TIMESTAMP '2025-01-30 12:00:00'").write_parquet(str(temporary))
    temporary.replace(raw)
    stamp_manifest(raw, 'https://example.invalid/yellow_tripdata_2025-01.parquet', 'trips')
    result = wf.run(config, 'coverage-gap')
    assert result['status'] == 'failed'
    rows, _ = ledger(config, 'coverage-gap')
    assert rows['sources']['status'] == 'complete'
    assert rows['preprocess']['status'] == 'failed' and rows['preprocess']['manifest'] is None
    assert rows['split']['attempt'] == 0


def test_resume_after_interruption_recovery_was_itself_interrupted(tmp_path):
    config, _, _ = project(tmp_path)
    def crash(phase, stage, attempt):
        if phase == 'started' and stage == 'preprocess':
            raise SystemExit('labelled synthetic abrupt exit before worker start')
    with pytest.raises(SystemExit):
        wf.run(config, 'double-interruption', hook=crash)
    with closing(wf.connect(directory(config, 'double-interruption'))) as db:
        # Represent a crash after adoption of the abandoned attempt, before a
        # fresh attempt is allocated. This is a valid, durable intermediate state.
        with wf.transaction(db):
            db.execute("UPDATE stages SET status='pending' WHERE name='preprocess'")
            db.execute("UPDATE attempts SET state='interrupted' WHERE stage='preprocess'")
    result = wf.run(config, 'double-interruption')
    assert result['status'] == 'complete'
    assert ledger(config, 'double-interruption')[0]['preprocess']['attempt'] == 2


def test_corrupt_sqlite_authority_is_preserved_and_refused(tmp_path):
    config, _, _ = project(tmp_path)
    wf.run(config, 'broken-db', 'sources')
    db = directory(config, 'broken-db') / 'state.sqlite3'
    db.write_bytes(b'not a sqlite file: explicit synthetic corruption')
    original = db.read_bytes()
    with pytest.raises(sqlite3.DatabaseError):
        wf.run(config, 'broken-db')
    assert db.read_bytes() == original


def test_frozen_model_compatibility_failure_prevents_input_contract(tmp_path, monkeypatch):
    config, source, _ = project(tmp_path)
    settings = wf.protocol(config)[0]
    settings['forecast']['enabled'] = True
    def incompatible(path):
        raise ValueError('labelled synthetic incompatible frozen model')
    monkeypatch.setattr('streamcast.benchmark_step7b.training_spec', incompatible)
    with pytest.raises(ValueError, match='incompatible frozen model'):
        wf.input_identity(config, settings, source, wf.load_config(source), source)
    assert not (config.parent.parent / 'artifacts/workflows').exists()


def test_payload_changed_after_validation_is_never_published(tmp_path):
    config, _, _ = project(tmp_path)
    def damage(phase, stage, attempt):
        if phase == 'before_publish' and stage == 'preprocess':
            (attempt / 'processed/hourly-demand-2025-01.parquet').write_bytes(b'labelled synthetic last-moment data corruption')
    result = wf.run(config, 'late-change', hook=damage)
    assert result['status'] == 'failed'
    rows, _ = ledger(config, 'late-change')
    assert rows['preprocess']['manifest'] is None and rows['split']['attempt'] == 0


@pytest.mark.parametrize('variant,expected', [('encoding', True), ('duplicates', False), ('schema', False)])
def test_comparison_preserves_nulls_multiplicity_and_exact_schema(tmp_path, variant, expected):
    import duckdb
    a, b = tmp_path / 'a.parquet', tmp_path / 'b.parquet'
    with duckdb.connect() as con:
        con.sql("SELECT * FROM (VALUES (1::INTEGER,NULL::VARCHAR),(1,NULL),(2,'x')) t(id,label)").write_parquet(str(a), compression='zstd')
        query = { 'encoding': "SELECT * FROM (VALUES (2::INTEGER,'x'::VARCHAR),(1,NULL),(1,NULL)) t(id,label)",
                  'duplicates': "SELECT * FROM (VALUES (1::INTEGER,NULL::VARCHAR),(2,'x'),(2,'x')) t(id,label)",
                  'schema': "SELECT * FROM (VALUES (1::BIGINT,NULL::VARCHAR),(1,NULL),(2,'x')) t(id,label)"}[variant]
        con.sql(query).write_parquet(str(b), compression='uncompressed')
    assert sha256(a) != sha256(b)
    assert verification.parquet_equal(a, b, tmp_path / 'temp') is expected


def test_orphaned_worker_keeps_run_locked_after_controller_is_killed(tmp_path):
    config, _, _ = project(tmp_path)
    # Only this owned subprocess replaces its worker with a sleep, preserving
    # pass_fds. No production module or source file is changed for the test.
    script = '''import sys,subprocess,time
from pathlib import Path
from streamcast import workflow as wf
real=subprocess.Popen
def launch(args,**kwargs):
    if 'streamcast.workflow_worker' in args:
        return real([sys.executable,'-c','import time; time.sleep(20)'],**kwargs)
    return real(args,**kwargs)
wf.subprocess.Popen=launch
wf.run(Path(sys.argv[1]),'orphan-lock')
'''
    worker = None
    with (tmp_path / 'controller.log').open('wb') as log:
        p = subprocess.Popen([sys.executable, '-c', script, str(config)], stdout=log, stderr=subprocess.STDOUT, start_new_session=True,
                             env=dict(os.environ, MPLCONFIGDIR=str(tmp_path / 'mpl-cache')))
        try:
            deadline = time.monotonic() + 15
            while time.monotonic() < deadline and p.poll() is None:
                try:
                    with closing(wf.connect(directory(config, 'orphan-lock'), readonly=True)) as db:
                        row = db.execute("SELECT worker_pid FROM attempts WHERE stage='sources'").fetchone()
                        if row and row[0]:
                            worker = row[0]
                            break
                except (ValueError, sqlite3.OperationalError):
                    pass
                time.sleep(.05)
            assert worker is not None
            assert os.getpgid(worker) == p.pid
            p.kill()  # Parent only; worker intentionally survives with the lock FD.
            p.wait(timeout=5)
            with pytest.raises(ValueError, match='run lock'):
                wf.run(config, 'orphan-lock')
        finally:
            try:
                os.killpg(p.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            p.wait(timeout=5)
    lock = directory(config, 'orphan-lock') / '.workflow.lock'
    deadline = time.monotonic() + 5
    with lock.open('a') as handle:
        while True:
            try:
                fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
                break
            except BlockingIOError:
                assert time.monotonic() < deadline
                time.sleep(.05)
    assert wf.run(config, 'orphan-lock')['status'] == 'complete'


def test_prior_benchmark_changes_invalidate_workflow_preservation(tmp_path):
    config, _, _ = project(tmp_path)
    prior = tmp_path / 'artifacts/benchmarks/previous/report.json'
    prior.parent.mkdir(parents=True)
    prior.write_text('labelled synthetic original benchmark evidence')
    def mutate(phase, stage, attempt):
        if phase == 'after_publish' and stage == 'sources':
            prior.write_text('labelled synthetic benchmark mutation')
    report = wf.run(config, 'protected-benchmark', stop_after='sources', hook=mutate)
    assert report['status'] == 'failed' and not report['preservation']['unchanged']
    assert str(prior) in report['preservation']['changed_paths']

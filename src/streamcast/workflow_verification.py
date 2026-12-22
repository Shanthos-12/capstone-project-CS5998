"""Compare published workflows and demonstrate actual owned-process crash recovery."""

import argparse
from contextlib import closing
import json
import os
from pathlib import Path
import signal
import sqlite3
import subprocess
import sys
import time

from streamcast import workflow as wf
from streamcast.ingestion import sha256, utc_now, write_json


def semantic_reports(attempt, stage):
    def read(name):
        return json.loads((attempt / f'reports/{name}.json').read_text())
    pipeline = json.loads(json.dumps(wf.load_config(attempt / 'pipeline.toml')))
    pipeline.pop('storage')
    if stage == 'sources':
        report = read('source-report')
        result = report
    elif stage == 'preprocess':
        r = read('preprocessing-report')
        result = {k: r[k] for k in ['pipeline_version', 'timezone', 'dst_policy', 'zero_fill_policy', 'scope_borough', 'source_manifests', 'months']}
    elif stage == 'split':
        r = read('split-report')
        result = {k: r[k] for k in ['pipeline_version', 'total_hours', 'total_selected_rows', 'splits', 'selected_zone_ids_in_training_rank_order', 'checks']}
        z = read('selected-zones')
        result['selection'] = {k: z[k] for k in ['selection', 'tie_break', 'training_interval', 'candidate_count', 'selected_count', 'zones']}
    elif stage == 'features':
        r = read('feature-report')
        result = {k: r[k] for k in ['pipeline_version', 'feature_columns', 'categorical_features', 'selected_zone_ids', 'split_boundaries',
                  'lags_elapsed_hours', 'rolling_windows_previous_hours', 'rolling_shift_hours', 'splits', 'null_counts_retained_in_full_dataset']}
    else:
        result = read('forecasts')
    return {'configuration_without_storage': pipeline, 'results': result}


def parquet_equal(left, right, temporary):
    """Full multiset equality when serialization differs; preserve NULLs/duplicates."""
    import duckdb
    with duckdb.connect() as con:
        con.execute('SET threads=2')
        con.execute("SET memory_limit='1GB'")
        con.execute('SET temp_directory=?', [str(temporary)])
        a, b = con.read_parquet(str(left)), con.read_parquet(str(right))
        if a.columns != b.columns or list(map(str, a.types)) != list(map(str, b.types)):
            return False
        a.create_view('left_data')
        b.create_view('right_data')
        return con.sql('SELECT COUNT(*) FROM ((SELECT * FROM left_data EXCEPT ALL SELECT * FROM right_data) UNION ALL (SELECT * FROM right_data EXCEPT ALL SELECT * FROM left_data))').fetchall()[0][0] == 0


def compare(config_path, left_name, right_name, output):
    """Read-only comparison of authorities, full output data and scientific report fields."""
    left, lp, lm = wf.read_completed(config_path, left_name)
    right, rp, rm = wf.read_completed(config_path, right_name)
    if left == right or lp['identity'] != rp['identity'] or list(lm) != list(rm):
        raise ValueError('Compare distinct, complete workflows with identical input contracts')
    output = Path(output)
    output.mkdir(parents=True, exist_ok=False)
    rows = []
    reports = []
    for stage in lm:
        a = wf.verify_manifest(left, lm[stage])
        b = wf.verify_manifest(right, rm[stage])
        if lm[stage]['produced'] != rm[stage]['produced']:
            raise ValueError('Produced output sets differ')
        reports.append({'stage': stage, 'equal': semantic_reports(a, stage) == semantic_reports(b, stage)})
        for name in lm[stage]['produced']:
            if not name.endswith('.parquet'):
                continue
            pa, pb = wf.safe_path(a, name), wf.safe_path(b, name)
            same_bytes = sha256(pa) == sha256(pb)
            equivalent = same_bytes
            if not same_bytes:
                equivalent = parquet_equal(pa, pb, output / 'duckdb-temp')
            rows.append({'stage': stage, 'file': name, 'byte_identical': same_bytes, 'data_equal': equivalent})
    result = {'generated_at_utc': utc_now(), 'left': left_name, 'right': right_name,
              'input_identity_sha256': wf.digest(lp['identity']), 'parquet_outputs': rows, 'semantic_reports': reports,
              'equal': all(r['data_equal'] for r in rows) and all(r['equal'] for r in reports),
              'metadata_policy': 'Compare full generated Parquet data and explicit scientific/report fields; storage paths, generation times, input-report digests, stage timings and attempt IDs may differ.'}
    if 'forecasts' in lm:
        report = json.loads((wf.verify_manifest(left, lm['forecasts']) / 'reports/forecasts.json').read_text())
        result['forecast_hours'] = len(report['forecasts'])
        result['zone_forecasts'] = sum(len(f['predictions']) for f in report['forecasts'])
    write_json(output / 'report.json', result)
    return result


def controller(config_path, name, log_path):
    log = log_path.open('wb')
    try:
        process = subprocess.Popen([sys.executable, '-m', 'streamcast.workflow', '--config', str(config_path), '--run-name', name],
            stdout=log, stderr=subprocess.STDOUT, start_new_session=True,
            env=dict(os.environ, MPLCONFIGDIR=str(log_path.parent / 'matplotlib-cache')))
        return process, log
    except BaseException:
        log.close()
        raise


def wait_controller(config_path, name, log_path, timeout):
    process, log = controller(config_path, name, log_path)
    try:
        code = process.wait(timeout=timeout)
        if code:
            raise ValueError(f'Workflow subprocess failed ({code}); see {log_path}')
    finally:
        if process.poll() is None:
            os.killpg(process.pid, signal.SIGKILL)
            process.wait(timeout=10)
        log.close()


def verify(config_path, run_name, *, interrupt_stage='features'):
    config_path = Path(config_path).resolve()
    config, source_path, _, serving_path, root = wf.protocol(config_path)
    wf.simple_name(run_name)
    stages = wf.STAGES if config['forecast']['enabled'] else wf.STAGES[:-1]
    if interrupt_stage not in stages or interrupt_stage == stages[0]:
        raise ValueError('Interrupt a later stage to demonstrate upstream reuse')
    directory = wf.safe_path(root, run_name)
    resumed, uninterrupted = run_name + '-resumed', run_name + '-uninterrupted'
    for name in [run_name, resumed, uninterrupted]:
        if wf.safe_path(root, name).exists():
            raise FileExistsError('Preserve existing verification outputs; use a new name')
    directory.mkdir(parents=True)
    before = wf.protected_inventory(source_path, serving_path)
    report = {'started_at_utc': utc_now(), 'status': 'failed', 'protocol_sha256': sha256(config_path),
              'configuration': config, 'hardware': wf.bench.hardware(directory), 'resumed_run': resumed, 'uninterrupted_run': uninterrupted}
    write_json(directory / 'plan.json', {**report, 'protected_inputs': before})
    process, log = controller(config_path, resumed, directory / 'interrupted.log')
    timeout = config['workflow']['stage_timeout_seconds'] * len(stages) + 120
    try:
        deadline = time.monotonic() + timeout
        observed = None
        while time.monotonic() < deadline and process.poll() is None:
            state = root / resumed / 'state.sqlite3'
            if state.exists():
                try:
                    with closing(wf.connect(root / resumed, readonly=True)) as db:
                        row = db.execute('SELECT s.status,s.attempt,a.worker_pid FROM stages s JOIN attempts a ON a.stage=s.name AND a.number=s.attempt WHERE s.name=?', [interrupt_stage]).fetchone()
                        if row and row['status'] == 'running' and row['worker_pid']:
                            observed = dict(row)
                            if os.getpgid(row['worker_pid']) != process.pid:
                                raise ValueError('Refuse to signal a worker outside the owned process group')
                            os.killpg(process.pid, signal.SIGKILL)
                            break
                except sqlite3.OperationalError:
                    pass  # Initialization not committed yet; never infer completion.
            time.sleep(0.05)
        if observed is None:
            raise ValueError('Owned workflow did not reach the requested interruption stage')
        process.wait(timeout=10)
        log.close()
        with closing(wf.connect(root / resumed, readonly=True)) as db:
            interrupted = wf.rows_by_stage(db)
            if interrupted[interrupt_stage]['status'] != 'running' or interrupted[interrupt_stage]['manifest'] is not None:
                raise ValueError('Interrupted stage was unexpectedly published')
            published = [s for s in stages if interrupted[s]['status'] == 'complete']
        report['interruption'] = {'signal': 'SIGKILL', 'controller_pid': process.pid, 'worker_pid': observed['worker_pid'],
            'stage': interrupt_stage, 'attempt': observed['attempt'], 'controller_returncode': process.returncode,
            'previously_published': published, 'unfinished_stage_published': False}
        print(f'Actual process-group interruption at {interrupt_stage}; published upstream: {published}', flush=True)
        wait_controller(config_path, resumed, directory / 'resumed.log', timeout)
        resumed_report = json.loads((root / resumed / 'report.json').read_text())
        if resumed_report['status'] != 'complete' or not set(published) <= set(resumed_report['reused_stages']):
            raise ValueError('Resume did not reuse the verified upstream stages')
        report['resumed_reused_stages'] = resumed_report['reused_stages']
        report['resumed_attempts'] = resumed_report['attempts']
        wait_controller(config_path, uninterrupted, directory / 'uninterrupted.log', timeout)
        report['comparison'] = compare(config_path, resumed, uninterrupted, directory / 'comparison')
        if not report['comparison']['equal']:
            raise ValueError('Resumed and uninterrupted data/forecasts differ')
        # Invoke the actual CLI again and prove it creates no additional stage attempts.
        attempts_before = resumed_report['attempts']
        wait_controller(config_path, resumed, directory / 'reused.log', timeout)
        reused = json.loads((root / resumed / 'report.json').read_text())
        if reused['status'] != 'complete' or reused['reused_stages'] != list(stages) or reused['attempts'] != attempts_before:
            raise ValueError('Completed workflow reuse unexpectedly reran work')
        report['complete_run_reused_stages'] = reused['reused_stages']
        report['status'] = 'complete'
    except (Exception, KeyboardInterrupt) as exc:
        report['error'] = f'{type(exc).__name__}: {exc}'
    finally:
        if process.poll() is None:
            os.killpg(process.pid, signal.SIGKILL)
            process.wait(timeout=10)
        log.close()
        after = wf.protected_inventory(source_path, serving_path)
        changed = sorted(p for p in set(before) | set(after) if before.get(p) != after.get(p))
        report['preservation'] = {'files_checked': len(before), 'unchanged': not changed, 'changed_paths': changed}
        if changed:
            report.update(status='failed', error='Protected source/model/results changed')
        report['finished_at_utc'] = utc_now()
        write_json(directory / 'report.json', report)
        render_report(report, directory)
    return report


def render_report(report, directory):
    comparison = report.get('comparison', {})
    rows = comparison.get('parquet_outputs', [])
    interruption = report.get('interruption', {})
    lines = ['# StreamCast Step 7C workflow recovery report', '',
        f"Status: **{report['status']}**. Finished {report['finished_at_utc']}.",
        f"Protocol SHA-256: `{report['protocol_sha256']}`.", '',
        '## Verified interruption and reuse', '',
        f"Interruption: `{interruption.get('signal', 'unavailable')}` at `{interruption.get('stage', 'unavailable')}`; original controller return code: {interruption.get('controller_returncode', 'unavailable')}.",
        f"Published before interruption: `{interruption.get('previously_published', [])}`. Unfinished stage published: {interruption.get('unfinished_stage_published', 'unavailable')}.",
        f"Resumed upstream reuse: `{report.get('resumed_reused_stages', [])}`.",
        f"Repeated completed CLI invocation reused: `{report.get('complete_run_reused_stages', [])}`; no additional stage attempts.", '',
        '## Resumed versus uninterrupted', '',
        f"Runs: `{report['resumed_run']}` and `{report['uninterrupted_run']}` in separate workflow directories.",
        f"Generated Parquet outputs compared: {len(rows)}; byte-identical: {sum(r['byte_identical'] for r in rows)}; data-equal: {sum(r['data_equal'] for r in rows)}.",
        f"Scientific report fields equal: {all(r['equal'] for r in comparison.get('semantic_reports', [])) if comparison else 'unavailable'}.",
        f"Forecast hours: {comparison.get('forecast_hours', 'disabled/unavailable')}; zone forecasts: {comparison.get('zone_forecasts', 'disabled/unavailable')}; all comparison checks passed: {comparison.get('equal', 'unavailable')}.", '',
        '| Stage | Attempt | State |', '| --- | ---: | --- |']
    for a in report.get('resumed_attempts', []):
        lines.append(f"| {a['stage']} | {a['number']} | {a['state']} |")
    lines += ['', '## Preservation and limits', '',
        f"Protected original source/model/result/benchmark files: {report['preservation']['files_checked']}; unchanged: {report['preservation']['unchanged']}.",
        'Original annual splits, forecast kernels and model weights are reused read-only. Forecast parity uses each workflow\'s rebuilt annual history, required to match the frozen history checksum. This is fixed-model walk-forward verification, not new accuracy scoring or an API/dashboard replay test.',
        'Publication authority is one FULL-synchronous SQLite transaction after payload checks and fsync. Restart retries an unfinished stage in a fresh attempt and retains the abandoned attempt. Consumers must resolve SQLite manifests; partial directory contents and JSON summaries are not completion markers.',
        'Storage paths, generation times, source-report hashes, attempt numbers and timing metadata can differ. Comparisons cover every generated Parquet payload, source identities, counts/exclusions, split/selection/eligibility contracts and forecast responses. Raw comparison details, events, logs and attempts remain in ignored artifacts/workflows.',
        'The actual failure is SIGKILL of an owned controller/worker process group. It does not simulate physical power loss, disk loss or distributed delivery. Stage-level recovery and a second isolated run on this machine do not certify clean-machine/environment reproduction. EDA, training, assessment publication and API deployment are outside this workflow; their original evidence stays preserved.']
    if report.get('error'):
        lines += ['', f"Execution error: `{report['error']}`"]
    (directory / 'report.md').write_text('\n'.join(lines) + '\n')


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--config', type=Path, default=Path('configs/workflow-step7c-v1.toml'))
    parser.add_argument('--run-name', required=True)
    args = parser.parse_args(argv)
    try:
        result = verify(args.config, args.run_name)
        print(f"Workflow verification {result['status']}: {args.run_name}/report.md")
        return 0 if result['status'] == 'complete' else 2
    except (OSError, ValueError, KeyError, sqlite3.Error) as exc:
        parser.exit(2, f'Workflow verification refused: {exc}\n')


if __name__ == '__main__':
    raise SystemExit(main())

"""Owned workflow worker. Only its fresh, unpublished attempt is writable."""

import argparse
from dataclasses import replace
from datetime import timedelta
import json
from pathlib import Path
import time
import traceback

from streamcast.ingestion import sha256, write_json


def forecast_from_prepared(config_path, serving_path, settings):
    from streamcast.annual_prediction import AnnualHistory, AnnualPredictor, load_dashboard_predictor
    from streamcast.config import load_config, storage_path
    from streamcast.prediction import signature, utc
    config = load_config(config_path)
    base = load_dashboard_predictor(serving_path)
    if not isinstance(base, AnnualPredictor):
        raise ValueError('Workflow requires the frozen annual model')
    processed = storage_path(config_path, config, 'processed')
    reports = storage_path(config_path, config, 'reports')
    split = json.loads((reports / 'split-report.json').read_text())
    feature = json.loads((reports / 'feature-report.json').read_text())
    history = processed / 'modeling-hourly.parquet'
    # Full byte equality to the already-verified frozen history is deliberately strict.
    # It proves the newly rebuilt observations supply exactly the existing model contract.
    if sha256(history) != sha256(base.history.path):
        raise ValueError('Rebuilt history differs from the frozen annual history')
    if (set(split['selected_zone_ids_in_training_rank_order']) != set(base.zones)
        or feature['split_boundaries'] != split['splits']
        or utc(split['splits'][0]['end_utc_exclusive']) != base.bundle.training_end):
        raise ValueError('Rebuilt cohort or split contract differs from the frozen model')
    private = AnnualHistory(history, base.history.start, base.history.end, base.history.zone_names,
                            unavailable=base.history.unavailable)
    bundle = replace(base.bundle, files={**base.bundle.files, str(history): signature(history)})
    predictor = AnnualPredictor(bundle, private)
    first, end = utc(settings['start']), utc(settings['end'])
    forecasts = [predictor.predict(first + timedelta(hours=i)) for i in range(int((end - first).total_seconds() / 3600))]
    return {'model_id': bundle.model_id, 'history_matches_frozen': True,
            'history_sha256': sha256(history), 'forecasts': forecasts,
            'evaluation_mode': 'fixed-model walk-forward forecast parity; no fitting or accuracy scoring'}


def operation(job):
    from streamcast.config import load_config
    from streamcast.workflow import safe_path
    cp = Path(job['pipeline_config'])
    attempt = Path(job['directory'])
    if cp != attempt / 'pipeline.toml':
        raise ValueError('Invalid private stage configuration')
    config = load_config(cp)
    for name in ['processed', 'reports', 'artifacts']:
        if Path(config['storage'][name]) != attempt / name:
            raise ValueError('Worker output must stay in its attempt')
        safe_path(attempt, name).mkdir(exist_ok=True)
    stage = job['stage']
    if stage == 'sources':
        from streamcast.benchmark_worker import operation as verify
        details = verify({'stage': 'source_verification', 'pipeline_config': str(cp), 'serving_config': job['serving_config']})
        write_json(attempt / 'reports/source-report.json', {'complete': True, **details})
    elif stage == 'preprocess':
        from streamcast.preprocessing import preprocess
        preprocess(cp)
    elif stage == 'split':
        from streamcast.splitting import prepare_splits
        prepare_splits(cp)
    elif stage == 'features':
        from streamcast.features import generate_features
        generate_features(cp)
    elif stage == 'forecasts':
        result = forecast_from_prepared(cp, Path(job['serving_config']), job['forecast'])
        write_json(attempt / 'reports/forecasts.json', result)
    else:
        raise ValueError('Unknown workflow worker stage')


def main():
    from streamcast.benchmark_worker import usage
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--job', type=Path, required=True)
    args = parser.parse_args()
    job = json.loads(args.job.read_text())
    from streamcast.workflow import protocol, STAGES
    from streamcast.benchmark import no_symlink
    _, _, _, _, root = protocol(Path(job['workflow_config']))
    attempt = Path(job['directory'])
    no_symlink(attempt)
    if (args.job.resolve() != (attempt / 'job.json').resolve() or not attempt.resolve().is_relative_to(root)
        or job['stage'] not in STAGES or attempt.parent.name != 'attempts'):
        parser.error('Worker job must belong to an isolated workflow attempt')
    started = time.perf_counter()
    result = {'stage': job['stage'], 'status': 'failed'}
    try:
        operation(job)
        result['status'] = 'complete'
    except BaseException as exc:
        result['error'] = f'{type(exc).__name__}: {exc}'
        traceback.print_exc()
    finally:
        result.update(elapsed_seconds=time.perf_counter() - started, **usage())
        write_json(args.job.parent / 'receipt.json', result)
    return 0 if result['status'] == 'complete' else 2


if __name__ == '__main__':
    raise SystemExit(main())

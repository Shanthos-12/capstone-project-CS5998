"""Isolated validation comparisons; never opens held-out or shared observations."""

import csv
from datetime import datetime
import fcntl
from importlib.metadata import version
import json
from pathlib import Path
import tempfile

import duckdb

from streamcast.config import load_config, storage_path
from streamcast.eda import training_input, records
from streamcast.evaluation import baseline_predictions, evaluate
from streamcast.forecast_candidates import (HOLIDAY_FEATURES, TREND_FEATURES, HOLIDAY_SOURCE,
    HOLIDAYS_2025, add_candidate_features, fit_historical_average, historical_average_predictions)
from streamcast.ingestion import sha256, utc_now, write_json
from streamcast.modelling import (TEMPORAL, SPATIAL, _fingerprints, _check_fingerprints,
    fit_model, matrix, load_rows, save_metrics, code_identity, git_identity)
from streamcast.spatial import add_spatial_view, build_adjacency

CANDIDATES = {'calendar':TEMPORAL[:4], 'temporal':TEMPORAL,
              'temporal_holiday':TEMPORAL+HOLIDAY_FEATURES,
              'temporal_trend':TEMPORAL+TREND_FEATURES,
              'temporal_holiday_trend':TEMPORAL+HOLIDAY_FEATURES+TREND_FEATURES,
              'spatial':TEMPORAL+SPATIAL,
              'spatial_holiday_trend':TEMPORAL+SPATIAL+HOLIDAY_FEATURES+TREND_FEATURES}


def development_inputs(path, config):
    source_path = (path.resolve().parent/config['ablation']['source_config']).resolve()
    source = load_config(source_path)
    for key in ['data','zones','splits','features','evaluation','modelling']:
        actual, expected = dict(config[key]), dict(source[key])
        if key=='modelling':
            actual.pop('run_name'); expected.pop('run_name')
        if actual != expected:
            raise ValueError(f'Ablation must preserve source {key} settings')
    if str(source_path) not in [str((path.resolve().parent/p).resolve()) for p in config['experiment']['protected_configs']]:
        raise ValueError('Prepared source configuration must be protected')
    processed, reports = [storage_path(source_path,source,k) for k in ['processed','reports']]
    paths = [path, source_path, reports/'feature-report.json',reports/'split-report.json',
             reports/'selected-zones.json',reports/'coverage-report.json',reports/'preprocessing-report.json']
    feature=json.loads((reports/'feature-report.json').read_text())
    split=json.loads((reports/'split-report.json').read_text())
    if not json.loads((reports/'coverage-report.json').read_text())['complete']:
        raise ValueError('Prepared source coverage is incomplete')
    for key in ['data','zones','splits','features']:
        if source[key] != feature['configuration'][key]:
            raise ValueError('Prepared feature configuration differs from source')
    if (feature['feature_columns'] != TEMPORAL or feature['split_boundaries'] != split['splits']
        or sha256(reports/'split-report.json') != feature['source']['split_report_sha256']
        or sha256(reports/'selected-zones.json') != feature['source']['selected_zones_sha256']):
        raise ValueError('Prepared feature/split definitions disagree')
    # Restrict fingerprints and reads to development files, never test/shared files.
    for name in ['train.parquet','validation.parquet','features-train.parquet','features-validation.parquet']:
        outputs = feature['outputs'] if name.startswith('features-') else split['outputs']
        item=next(i for i in outputs if i['file']==name)
        p=processed/name
        if p.stat().st_size != item['size_bytes'] or sha256(p) != item['sha256']:
            raise ValueError(f'Development source integrity failed: {name}')
        paths.append(p)
    return source_path, source, processed, feature, _fingerprints(paths)


def load_development_rows(source_path, source, processed, feature, adjacency):
    # Independently validate complete training counts before fitting historical averages.
    with duckdb.connect() as con:
        provenance=training_input(source_path,source,con)
        full_train=records(con,'SELECT zone_id,pickup_hour_local,pickup_count,split FROM training')
    if set(provenance['selected_zone_ids']) != set(feature['selected_zone_ids']):
        raise ValueError('Prepared zone definitions disagree')
    datasets=[]
    for split in ['train','validation']:
        rows=load_rows(processed,split,feature)
        with duckdb.connect() as con:
            con.execute('SET threads=2')
            con.read_parquet(str(processed/f'features-{split}.parquet')).create_view('temporal')
            history_files=[str(processed/'train.parquet')]
            if split=='validation': history_files.append(str(processed/'validation.parquet'))
            end=next(i['end_utc_exclusive'] for i in feature['split_boundaries'] if i['name']==split)
            cutoff=datetime.fromisoformat(end).replace(tzinfo=None).isoformat()
            con.read_parquet(history_files).filter(f"pickup_hour_utc<TIMESTAMP '{cutoff}'").create_view('observations')
            add_spatial_view(con,adjacency)
            spatial=records(con,'SELECT * FROM spatial_features ORDER BY hour_start,zone_id')
        if [(r['hour_start'],r['zone_id']) for r in rows] != [(r['hour_start'],r['zone_id']) for r in spatial]:
            raise ValueError('Spatial and temporal keys differ; no row dropping allowed')
        datasets.append(add_candidate_features(spatial,source['data']['timezone']))
    return full_train, datasets[0], datasets[1]


def save_validation_predictions(directory, rows, methods):
    directory.mkdir()
    path=directory/'predictions.csv'
    with path.open('w',newline='') as handle:
        writer=csv.writer(handle)
        writer.writerow(['hour_start','zone_id','actual_count','forecast','model_id'])
        for name,values in methods.items():
            writer.writerows((r['hour_start'].isoformat(),r['zone_id'],r['pickup_count'],p,name) for r,p in zip(rows,values))
    with duckdb.connect() as con:
        con.read_csv(str(path),header=True).write_parquet(str(directory/'predictions.parquet'),compression='zstd')


def run_validation_ablation(path: Path):
    config=load_config(path)
    ablation=config['ablation']
    names=ablation['candidates']
    if (not names or len(set(names))!=len(names) or any(n not in CANDIDATES for n in names)
        or ablation['holiday_calendar']!='us_federal_observed_2025'
        or ablation['trend_definition']!='lag_1h_minus_lag_2h_and_rolling_3h_minus_24h'
        or ablation['selection_rule']!='minimum_validation_mae_all_methods_then_name_ascending'):
        raise ValueError('Unsupported candidate/calendar/trend/selection protocol')
    if len(names)>config['experiment']['max_candidate_fits']:
        raise ValueError('Candidate count exceeds fit budget')
    artifacts=storage_path(path,config,'artifacts')
    definition=artifacts/'experiment-definition.json'
    if not definition.is_file():
        raise ValueError('Initialize this isolated experiment before fitting candidates')
    artifacts.mkdir(parents=True,exist_ok=True)
    with (artifacts/'.ablation.lock').open('a') as lock:
        fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
        destination=artifacts/'validation-ablation'
        attempt=artifacts/'validation-attempt.json'
        if destination.exists() or attempt.exists():
            raise ValueError('Prior validation attempt exists; preserve it and define a new experiment for additional fits')
        source_path, source, processed, feature, inputs=development_inputs(path,config)
        inputs.update(_fingerprints([definition]))
        boundary=(path.resolve().parent/config['modelling']['boundary_file']).resolve()
        inputs.update(_fingerprints([boundary,boundary.with_suffix(boundary.suffix+'.acquired-at.txt')]))
        adjacency=build_adjacency(boundary,feature['selected_zone_ids'],config['modelling']['boundary_url'])
        full_train, train, validation=load_development_rows(source_path,source,processed,feature,adjacency)
        fitted=fit_historical_average(full_train)
        mapping={str(z):i for i,z in enumerate(sorted(feature['selected_zone_ids']))}
        methods=baseline_predictions(validation)
        methods['historical_average']=historical_average_predictions(validation,fitted)
        ledger={'started_at_utc':utc_now(),'configuration_sha256':sha256(path),'fit_budget':config['experiment']['max_candidate_fits'],
                'attempted_candidates':[],'test_accessed':False}
        write_json(attempt,ledger)
        with tempfile.TemporaryDirectory(prefix='.ablation-',dir=artifacts) as temporary:
            stage=Path(temporary)/'result';stage.mkdir()
            models={}
            for name in names:
                ledger['attempted_candidates'].append(name)
                write_json(attempt,ledger)  # A failed fit still consumes this attempt.
                print(f'Fit {len(models)+1}/{len(names)}: {name}',flush=True)
                columns=CANDIDATES[name]
                model,prediction,metadata=fit_model(train,validation,columns,mapping,config)
                model.save_model(str(stage/f'{name}.txt'),num_iteration=model.best_iteration)
                import lightgbm as lgb
                import numpy as np
                loaded=lgb.Booster(model_file=str(stage/f'{name}.txt'))
                np.testing.assert_allclose(loaded.predict(matrix(validation,columns,mapping),num_threads=config['modelling']['num_threads']),prediction,atol=1e-12,rtol=0)
                methods[name]=prediction
                models[name]={**metadata,'features':columns,'model_file':f'{name}.txt',
                              'importance_gain':dict(zip(columns,model.feature_importance(importance_type='gain').tolist()))}
            expected=next(r['hours'] for r in feature['split_boundaries'] if r['name']=='validation')
            results=evaluate(validation,methods,feature['selected_zone_ids'],config['modelling']['peak_hours'],config['evaluation']['top_k'],expected)
            selected=min(results,key=lambda n:(results[n]['overall']['mae'],n))
            save_validation_predictions(stage/'validation',validation,methods)
            save_metrics(stage/'validation',results)
            write_json(stage/'historical-average.json',fitted)
            write_json(stage/'adjacency.json',adjacency)
            render_comparison(stage,results)
            _check_fingerprints(inputs)
            snapshot=stage/'implementation/streamcast';snapshot.mkdir(parents=True)
            for p in Path(__file__).parent.glob('*.py'):
                (snapshot/p.name).write_bytes(p.read_bytes())
            freeze={'schema_version':'validation-ablation-v1','frozen_at_utc':utc_now(),'configuration':config,'inputs':inputs,
                    'code_sha256':code_identity(),'git':git_identity(),
                    'versions':{n:version(n) for n in ['duckdb','numpy','lightgbm','scipy','shapely','streamcast-capstone']},
                    'selected_method':selected,'models':models,'zone_mapping':mapping,'validation_metrics':results,
                    'holiday':{'calendar':'US nationwide federal observed dates, 2025 only','dates':HOLIDAYS_2025,'source':HOLIDAY_SOURCE,
                               'reviewed_on':'2026-12-18','scope':'Scheduled dates knowable before H; excludes DC-only Inauguration Day, local holidays and one-off closures'},
                    'feature_report':feature,'test_accessed':False,'candidate_fits':len(models),
                    'protocol':{'split':'validation','fit_parameters':'training only; early stopping on validation MAE',
                                'eligibility':'Same source complete-history keys for all candidates, including calendar model and baselines',
                                'clipping':'None; Poisson ML predictions and historical averages are nonnegative',
                                'refit':False,'historical_average_fit':'All covered selected-zone training counts, including warm-up',
                                'tie_break':'method name ascending on exact validation MAE tie',
                                'final_test':'Reserved; this custom freeze needs a dedicated Step 5 evaluator, not the legacy evaluate command'}}
            freeze['artifacts']={str(p.relative_to(stage)):{'size_bytes':p.stat().st_size,'sha256':sha256(p)} for p in sorted(stage.rglob('*')) if p.is_file()}
            write_json(stage/'freeze.json',freeze)
            stage.rename(destination)
        ledger.update(completed_at_utc=utc_now(),selected_method=selected)
        write_json(attempt,ledger)
        return {'directory':str(destination),'selected_method':selected,'metrics':results}


def render_comparison(stage, results):
    import os
    os.environ.setdefault('MPLCONFIGDIR',str(stage.parent/'.matplotlib'))
    from matplotlib.figure import Figure
    from matplotlib.backends.backend_agg import FigureCanvasAgg
    ordered=sorted(results,key=lambda n:results[n]['overall']['mae'])
    fig=Figure(figsize=(12,7),layout='constrained');FigureCanvasAgg(fig)
    ax=fig.subplots()
    bars=ax.barh(ordered,[results[n]['overall']['mae'] for n in ordered],color='#156D85')
    ax.invert_yaxis();ax.bar_label(bars,fmt='%.2f',padding=4)
    ax.set(xlabel='Validation MAE (pickups per zone/hour)',title='Common-row validation comparison; September–October 2025')
    fig.savefig(stage/'comparison.png',dpi=140)

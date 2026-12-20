"""One-time final assessment of validation-ablation-v1 freezes; no fitting or selection."""

from datetime import datetime, timedelta, timezone
import fcntl
from importlib.metadata import version
import json
import math
from pathlib import Path
import tempfile

import duckdb

from streamcast.config import load_config, storage_path
from streamcast.eda import records
from streamcast.evaluation import baseline_predictions, evaluate, improvement
from streamcast.features import add_feature_view
from streamcast.forecast_candidates import add_candidate_features, historical_average_predictions
from streamcast.ingestion import sha256, utc_now, write_json
from streamcast.modelling import _check_fingerprints, matrix, save_metrics
from streamcast.preprocessing import month_hours
from streamcast.spatial import add_spatial_view
from streamcast.splitting import _validate_grid
from streamcast.validation_ablation import save_validation_predictions


def evaluator_identity():
    # CLI is dispatch only. All computational modules are included, including this evaluator.
    return {p.name:sha256(p) for p in sorted(Path(__file__).parent.glob('*.py')) if p.name!='cli.py'}


def verify_freeze(config_path):
    config=load_config(config_path)
    directory=storage_path(config_path,config,'artifacts')/'validation-ablation'
    frozen_path=directory/'freeze.json'
    freeze=json.loads(frozen_path.read_text())
    if freeze['schema_version']!='validation-ablation-v1' or config!=freeze['configuration']:
        raise ValueError('Configuration/schema differs from validation freeze')
    current=evaluator_identity()
    for name, expected in freeze['code_sha256'].items():
        if name!='cli.py' and current.get(name)!=expected:
            raise ValueError(f'Frozen runtime implementation differs: {name}')
    if set(current)-set(freeze['code_sha256'])-{'ablation_evaluation.py'}:
        raise ValueError('Unexpected runtime additions; explicit compatibility review required')
    for name, expected in freeze['versions'].items():
        if version(name)!=expected:
            raise ValueError(f'Frozen dependency version differs: {name}')
    _check_fingerprints(freeze['inputs'])
    _check_fingerprints({str(directory/name):meta for name,meta in freeze['artifacts'].items()})
    selected=min(freeze['validation_metrics'],key=lambda n:(freeze['validation_metrics'][n]['overall']['mae'],n))
    if freeze['selected_method']!=selected or freeze['protocol']['refit'] is not False:
        raise ValueError('Frozen selection/protocol is inconsistent')
    source_path=(config_path.resolve().parent/config['ablation']['source_config']).resolve()
    source=load_config(source_path)
    processed=storage_path(source_path,source,'processed')
    reports=storage_path(source_path,source,'reports')
    split=json.loads((reports/'split-report.json').read_text())
    feature=json.loads((reports/'feature-report.json').read_text())
    if feature!=freeze['feature_report'] or feature['split_boundaries']!=split['splits']:
        raise ValueError('Prepared feature/split definitions differ from freeze')
    return config,directory,freeze,source,processed,split


def _checked_path(processed, name, manifests):
    expected=next(i for i in manifests if i['file']==name)
    path=processed/name
    if not path.is_file() or path.stat().st_size!=expected['size_bytes'] or sha256(path)!=expected['sha256']:
        raise ValueError(f'Assessment input integrity failed: {name}')
    return path


def assessment_rows(processed, split_report, feature_report, source, adjacency, period):
    """Rebuild exact elapsed-hour history; joins use only times strictly before each H."""
    if period not in {'validation','test'}:
        raise ValueError('Assessment period must be validation or test')
    names=['train','validation']+(['test'] if period=='test' else [])
    intervals=[s for s in split_report['splits'] if s['name'] in names]
    start=datetime.fromisoformat(intervals[0]['start_utc_inclusive']).replace(tzinfo=None)
    end=datetime.fromisoformat(intervals[-1]['end_utc_exclusive']).replace(tzinfo=None)
    calendar=[]
    for month in sorted(source['data']['months']):
        hours=month_hours(month,source['data']['timezone'],source['data'].get('ambiguous_time_policy','fail_month'))[2]
        for hour in hours:
            if start<=hour[0]<end:
                label=next(s['name'] for s in intervals if datetime.fromisoformat(s['start_utc_inclusive']).replace(tzinfo=None)<=hour[0]<datetime.fromisoformat(s['end_utc_exclusive']).replace(tzinfo=None))
                calendar.append((*hour,label))
    paths=[_checked_path(processed,f'{name}.parquet',split_report['outputs']) for name in names]
    eligible_path=_checked_path(processed,f'features-{period}.parquet',feature_report['outputs'])
    ids=feature_report['selected_zone_ids']
    interval=next(s for s in intervals if s['name']==period)
    with duckdb.connect() as con:
        con.execute('SET threads=2')
        con.read_parquet([str(p) for p in paths]).create_view('hourly')
        con.execute('CREATE TABLE calendar(pickup_hour_utc TIMESTAMP,pickup_hour_local TIMESTAMP,utc_offset_minutes SMALLINT,split VARCHAR)')
        con.executemany('INSERT INTO calendar VALUES (?,?,?,?)',calendar)
        con.execute('CREATE TABLE candidates(zone_id INTEGER)')
        con.executemany('INSERT INTO candidates VALUES (?)',[(z,) for z in ids])
        _validate_grid(con,len(calendar)*len(ids),len(ids),source['zones']['borough'])
        if con.sql('SELECT COUNT(*) FROM hourly h JOIN calendar c USING(pickup_hour_utc) WHERE h.split IS NULL OR h.split<>c.split').fetchall()[0][0]:
            raise ValueError('Observation split labels violate frozen chronological boundaries')
        con.sql('SELECT * FROM hourly').create_view('observations')
        add_feature_view(con,feature_report['lags_elapsed_hours'],feature_report['rolling_windows_previous_hours'],
                         source['features'].get('coverage_history_policy')=='require_contiguous_lookback')
        con.sql(f"SELECT * FROM forecast_features WHERE split='{period}' AND feature_ready").create_view('temporal')
        con.read_parquet(str(eligible_path)).create_view('saved')
        # Checks target keys, every feature and labels, including the quarantine eligibility.
        columns=con.table('saved').columns
        if set(columns)!=set(con.table('temporal').columns):
            raise ValueError('Regenerated temporal feature schema differs')
        projection=','.join('"'+n+'"' for n in columns)
        differences=con.sql(f'''SELECT COUNT(*) FROM (
            (SELECT {projection} FROM temporal EXCEPT ALL SELECT {projection} FROM saved)
            UNION ALL (SELECT {projection} FROM saved EXCEPT ALL SELECT {projection} FROM temporal))''').fetchall()[0][0]
        if differences:
            raise ValueError('Regenerated temporal features/eligible keys differ from prepared features')
        add_spatial_view(con,adjacency)
        rows=records(con,'SELECT * FROM spatial_features ORDER BY hour_start,zone_id')
        expected=next(r for r in feature_report['splits'] if r['split']==period)
        if len(rows)!=expected['eligible_rows'] or not rows:
            raise ValueError('Assessment eligibility count differs from prepared report')
        grouped=con.sql(f"SELECT COUNT(*) FROM (SELECT hour_start FROM temporal GROUP BY 1 HAVING COUNT(DISTINCT zone_id)<>{len(ids)})").fetchall()[0][0]
        if grouped:
            raise ValueError('Incomplete-zone target hour; no method-specific row dropping allowed')
        coverage=records(con,f'''SELECT strftime(pickup_hour_local,'%Y-%m') AS month,
            COUNT(*) AS all_rows,COUNT(*) FILTER(WHERE pickup_count IS NULL) AS unavailable_target_rows,
            COUNT(*) FILTER(WHERE pickup_count IS NOT NULL AND NOT feature_ready) AS missing_history_rows,
            COUNT(*) FILTER(WHERE feature_ready) AS eligible_rows
            FROM forecast_features WHERE split='{period}' GROUP BY 1 ORDER BY 1''')
    return add_candidate_features(rows,source['data']['timezone']), coverage, interval


def frozen_predictions(directory, freeze, rows):
    import lightgbm as lgb
    methods=baseline_predictions(rows)
    fitted=json.loads((directory/'historical-average.json').read_text())
    methods['historical_average']=historical_average_predictions(rows,fitted)
    for name,meta in freeze['models'].items():
        model=lgb.Booster(model_file=str(directory/meta['model_file']))
        if model.feature_name()!=meta['features']:
            raise ValueError(f'Frozen model feature order differs: {name}')
        methods[name]=model.predict(matrix(rows,meta['features'],freeze['zone_mapping']),
                                   num_iteration=meta['selected_iteration'],
                                   num_threads=freeze['configuration']['modelling']['num_threads']).tolist()
    if set(methods)!=set(freeze['validation_metrics']):
        raise ValueError('Frozen comparison methods differ')
    return methods


def validation_parity(directory, freeze, processed, split, source):
    adjacency=json.loads((directory/'adjacency.json').read_text())
    rows,_,_=assessment_rows(processed,split,freeze['feature_report'],source,adjacency,'validation')
    methods=frozen_predictions(directory,freeze,rows)
    with duckdb.connect() as con:
        con.read_parquet(str(directory/'validation/predictions.parquet')).create_view('saved')
        stored=records(con,'SELECT * FROM saved ORDER BY model_id,hour_start,zone_id')
    keys={(r['hour_start'],r['zone_id']):i for i,r in enumerate(rows)}
    seen=set()
    for row in stored:
        name=row['model_id'];key=(row['hour_start'],row['zone_id']); full_key=(name,*key)
        if full_key in seen or name not in methods or key not in keys:
            raise ValueError('Saved validation prediction keys differ')
        seen.add(full_key);i=keys[key]
        if row['actual_count']!=rows[i]['pickup_count'] or not math.isclose(methods[name][i],row['forecast'],abs_tol=1e-10,rel_tol=0):
            raise ValueError('Regenerated validation predictions differ from frozen predictions')
    if len(seen)!=len(rows)*len(methods):
        raise ValueError('Missing saved validation predictions')
    return {'rows_per_method':len(rows),'methods':len(methods),'prediction_absolute_tolerance':1e-10,
            'temporal_feature_keys_and_values_match':True,'all_validation_predictions_match':True}


def evaluate_ablation(config_path: Path, verify_only=False):
    config=load_config(config_path)
    artifacts=storage_path(config_path,config,'artifacts')
    with (artifacts/'.ablation.lock').open('a') as lock:
        fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
        config,directory,freeze,source,processed,split=verify_freeze(config_path)
        frozen_path=directory/'freeze.json';freeze_hash=sha256(frozen_path)
        access_path=artifacts/'final-test-access.json'
        destination=artifacts/'final-test'
        runtime=evaluator_identity()
        if verify_only:
            parity=validation_parity(directory,freeze,processed,split,source)
            return {'verified':True,'freeze_sha256':freeze_hash,'validation_parity':parity,'test_accessed':False}
        if destination.exists():
            report=json.loads((destination/'report.json').read_text())
            access=json.loads(access_path.read_text())
            if (report['freeze_sha256']!=freeze_hash or access['freeze_sha256']!=freeze_hash
                or report['runtime_sha256']!=runtime or report['selected_method']!=freeze['selected_method']
                or report['access_record_sha256']!=sha256(access_path)):
                raise ValueError('Saved assessment identity differs')
            _check_fingerprints(report['assessment_inputs'])
            _check_fingerprints({str(destination/p):v for p,v in report['artifacts'].items()})
            return {**report,'reused_saved_results':True}
        if access_path.exists():
            raise ValueError('Prior final-test attempt did not complete; preserve access record and investigate explicitly')
        parity=validation_parity(directory,freeze,processed,split,source)
        # Check optional report dependencies before marking target access.
        from matplotlib.figure import Figure  # noqa: F401
        import numpy  # noqa: F401
        access={'started_at_utc':utc_now(),'freeze_sha256':freeze_hash,'selected_method':freeze['selected_method'],
                'runtime_sha256':runtime,'validation_parity':parity,
                'note':'Recorded before opening/hashing held-out counts or prepared test features. A failed attempt remains exposed.'}
        # Atomic exclusive creation; never replaces an earlier access record.
        with access_path.open('x') as handle:
            handle.write(json.dumps(access,indent=2)+'\n')
        print('Final-test access recorded; reconstructing held-out features.',flush=True)
        adjacency=json.loads((directory/'adjacency.json').read_text())
        rows,coverage,interval=assessment_rows(processed,split,freeze['feature_report'],source,adjacency,'test')
        test_paths=[processed/'test.parquet',processed/'features-test.parquet']
        assessment_inputs={str(p.resolve()):{'size_bytes':p.stat().st_size,'sha256':sha256(p)} for p in test_paths}
        methods=frozen_predictions(directory,freeze,rows)
        zones=freeze['feature_report']['selected_zone_ids'];k=config['evaluation']['top_k']
        results=evaluate(rows,methods,zones,config['modelling']['peak_hours'],k,interval['hours'])
        monthly={}
        for month in sorted({r['pickup_hour_local'].strftime('%Y-%m') for r in rows}):
            indices=[i for i,r in enumerate(rows) if r['pickup_hour_local'].strftime('%Y-%m')==month]
            hours=next(c['all_rows']//len(zones) for c in coverage if c['month']==month)
            monthly[month]=evaluate([rows[i] for i in indices],{n:[ps[i] for i in indices] for n,ps in methods.items()},zones,config['modelling']['peak_hours'],k,hours)
        with tempfile.TemporaryDirectory(prefix='.final-test-',dir=artifacts) as temporary:
            stage=Path(temporary)/'result';stage.mkdir()
            save_validation_predictions(stage/'predictions',rows,methods)
            save_metrics(stage,results)
            write_json(stage/'monthly-metrics.json',monthly)
            write_json(stage/'coverage.json',coverage)
            selected=freeze['selected_method']
            errors=sorted(({'hour_start':r['hour_start'].isoformat()+'Z','zone_id':r['zone_id'],
                           'observed_pickups':r['pickup_count'],'forecast':p,'absolute_error':abs(p-r['pickup_count'])}
                          for r,p in zip(rows,methods[selected])),key=lambda r:(-r['absolute_error'],r['hour_start'],r['zone_id']))[:20]
            write_json(stage/'largest-errors.json',errors)
            render_assessment(stage,freeze,results,monthly)
            write_assessment_report(stage,freeze,results,monthly,coverage,errors)
            _check_fingerprints(freeze['inputs'])
            _check_fingerprints({str(directory/n):m for n,m in freeze['artifacts'].items()})
            _check_fingerprints(assessment_inputs)
            if sha256(frozen_path)!=freeze_hash or evaluator_identity()!=runtime:
                raise ValueError('Freeze or evaluator changed during assessment')
            report={'evaluated_at_utc':utc_now(),'freeze_sha256':freeze_hash,'selected_method':selected,
                    'selection_changed_after_test':False,'refit':False,'metrics':results,'monthly_metrics':monthly,
                    'coverage':coverage,'test_interval':interval,'validation_parity':parity,'runtime_sha256':runtime,
                    'assessment_inputs':assessment_inputs,'access_record_sha256':sha256(access_path),
                    'artifacts':{str(p.relative_to(stage)):{'size_bytes':p.stat().st_size,'sha256':sha256(p)} for p in sorted(stage.rglob('*')) if p.is_file()}}
            write_json(stage/'report.json',report)
            stage.rename(destination)
        return {**report,'reused_saved_results':False}


def render_assessment(stage,freeze,results,monthly):
    import os
    os.environ.setdefault('MPLCONFIGDIR',str(stage.parent/'.matplotlib'))
    from matplotlib.figure import Figure
    from matplotlib.backends.backend_agg import FigureCanvasAgg
    selected=freeze['selected_method'];names=list(results)
    fig=Figure(figsize=(12,7),layout='constrained');FigureCanvasAgg(fig)
    ax=fig.subplots();bars=ax.barh(names,[results[n]['overall']['mae'] for n in names],color=['#E5A441' if n==selected else '#156D85' for n in names])
    ax.invert_yaxis();ax.bar_label(bars,fmt='%.2f',padding=3)
    ax.set(xlabel='MAE (pickups per eligible zone/hour)',title='Final assessment: fixed validation-selected model highlighted')
    fig.savefig(stage/'comparison.png',dpi=140)
    fig=Figure(figsize=(12,5),layout='constrained');FigureCanvasAgg(fig)
    ax=fig.subplots()
    for name in ['previous_week',selected]:
        pairs=sorted(results[name]['slices']['hour'].items(),key=lambda p:int(p[0]))
        ax.plot([int(h) for h,_ in pairs],[m['mae'] for _,m in pairs],label=name,marker='o')
    ax.set(xlabel='New York local hour',ylabel='MAE',title='Hourly error: preselected model and previous-week baseline');ax.legend()
    fig.savefig(stage/'hourly-errors.png',dpi=140)


def write_assessment_report(stage,freeze,results,monthly,coverage,errors):
    selected=freeze['selected_method'];m=results[selected]['overall'];rank=results[selected]['ranking']
    lines=['# StreamCast frozen-model final assessment','',f'Validation-selected method: **{selected}**. Selection remains fixed; no retraining or refitting.',
           '',f"Assessment uses {m['rows']:,} eligible zone/hour rows. WAPE is shown as percent; undefined denominators are stored as null.",
           '', '| Method | MAE | RMSE | WAPE (%) | Precision@K / Recall@K |','| --- | ---: | ---: | ---: | ---: |']
    for name,r in results.items():
        v=r['overall'];precision=next(v for k,v in r['ranking'].items() if k.startswith('precision_at_'))
        wape='undefined' if v['wape'] is None else f"{100*v['wape']:.3f}"
        lines.append(f"| {name} | {v['mae']:.4f} | {v['rmse']:.4f} | {wape} | {precision:.5f} |")
    lines+=['','## Coverage','', '| Local month | All rows | Eligible | Unknown targets | Missing history |','| --- | ---: | ---: | ---: | ---: |']
    lines += [f"| {r['month']} | {r['all_rows']} | {r['eligible_rows']} | {r['unavailable_target_rows']} | {r['missing_history_rows']} |" for r in coverage]
    lines += ['',f"Ranking uses {rank['eligible_hours']} complete-zone hours; {rank['excluded_hours']} clock hours excluded by frozen coverage/history eligibility.",
              'Two autumn folds have unknown counts; every target requiring those counts in its preceding history is excluded. Scores therefore do not cover the full calendar period uniformly.',
              '', '## Interpretation','',
              'Monthly, zone, local-hour, weekday/weekend and configured peak/off-peak metrics are saved. Review these alongside aggregate scores; largest-error examples identify failures but do not explain their causes.',
              'Daily/weekly lags mean 24/168 elapsed UTC hours, which may differ from local-clock matching across DST.',
              'Earlier observed validation/test counts enter later forecasts as the evaluation clock advances. Fitted models and historical averages remain fixed. Monthly public files support retrospective replay.',
              'All methods use identical eligible targets. Ranking ties use ascending zone ID; precision and recall coincide for equal-size top-K sets.',
              'Native feature gain importance is saved in the validation freeze and describes associations, not causation. Small score differences are not evidence of statistical significance.',
              'This final test has now been exposed and must not be reused for tuning followed by a claim of untouched assessment. Do not reselect a model using this table.',
              'One year, busy training-selected Manhattan zones, imperfect vendor reporting and excluded DST windows limit generalisation. Observed pickups proxy demand; unmet requests and optimal repositioning are not measured.',
              '', '![Final comparison](comparison.png)','', '![Hourly errors](hourly-errors.png)',
              '', 'Saved tables: comparison.csv, metrics.json, monthly-metrics.json, coverage.json, largest-errors.json and per-key predictions/. Provenance and evaluator identities: report.json.','']
    (stage/'report.md').write_text('\n'.join(lines))

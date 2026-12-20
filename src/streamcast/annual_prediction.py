"""Annual frozen-model serving and read-only access to historical/evaluation evidence."""

from datetime import timedelta
from importlib.metadata import version
import json
import logging
from pathlib import Path

import duckdb

from streamcast.config import load_config, storage_path
from streamcast.features import feature_settings
from streamcast.forecast_candidates import add_candidate_features
from streamcast.ingestion import sha256
from streamcast.prediction import (ModelBundle, ParquetHistory, Predictor, PredictionError,
                                  _verified, signature, utc, validate_hour, load_predictor)
from streamcast.preprocessing import month_hours
from streamcast.splitting import _validate_grid


class AnnualHistory(ParquetHistory):
    def __init__(self,*args,unavailable=(),**kwargs):
        super().__init__(*args,**kwargs)
        self.unavailable=list(unavailable)

    def features_at(self,hour,zones,lags,windows,adjacency=None):
        hour=validate_hour(hour)
        for gap in self.unavailable:
            if utc(gap['start'])<=hour<utc(gap['end']):
                raise PredictionError('insufficient_history','This hour is unavailable because of ambiguous DST observations and their history window.',409,
                                      {'available_after':gap['end']})
        lookback=max(lags+windows)
        required=set(zones)
        if adjacency:
            required.update(n for z in zones for n in adjacency['neighbours'][str(z)])
        self.check_file()
        first=(hour-timedelta(hours=lookback)).replace(tzinfo=None).isoformat()
        last=hour.replace(tzinfo=None).isoformat()
        with duckdb.connect() as con:
            con.read_parquet(str(self.path)).filter(f"pickup_hour_utc>=TIMESTAMP '{first}' AND pickup_hour_utc<TIMESTAMP '{last}' AND zone_id IN ({','.join(map(str,sorted(required)))})").create_view('prior')
            n=con.sql('SELECT COUNT(pickup_count) FROM prior').fetchall()[0][0]
        if n!=lookback*len(required):
            raise PredictionError('insufficient_history','The complete preceding history window is unavailable; unknown counts cannot be zero-filled.',409)
        return add_candidate_features(super().features_at(hour,zones,lags,windows,adjacency))

    def observed_before(self,hour,zone,hours):
        hour=validate_hour(hour)
        if zone not in self.zone_names or type(hours) is not int or not 1<=hours<=744:
            raise PredictionError('invalid_history_request','Select a supported zone and 1–744 prior hours.',422)
        if not self.start<hour<=self.end:
            raise PredictionError('outside_coverage','Historical cutoff is outside the observed source interval.',422)
        first=max(self.start,hour-timedelta(hours=hours))
        self.check_file()
        with duckdb.connect() as con:
            relation=con.read_parquet(str(self.path)).filter(f"zone_id={zone} AND pickup_hour_utc>=TIMESTAMP '{first.replace(tzinfo=None).isoformat()}' AND pickup_hour_utc<TIMESTAMP '{hour.replace(tzinfo=None).isoformat()}'").order('pickup_hour_utc')
            rows=relation.project('pickup_hour_utc,pickup_count,coverage_status').fetchall()
        self.check_file()
        return {'zone_id':zone,'as_of':hour,'timezone':'UTC','points':[
            {'hour':h.isoformat()+'Z','observed_pickups':count,'coverage_status':status} for h,count,status in rows]}


class AnnualPredictor(Predictor):
    def features(self,hour,zone_ids=None):
        hour=validate_hour(hour)
        if hour<self.bundle.training_end or hour>=self.history.end:
            raise PredictionError('outside_coverage','Annual replay forecasts are available after the training cutoff through the end of source coverage.',422)
        return super().features(hour,zone_ids)

    def metadata(self):
        return {**super().metadata(),'available_forecast_start':self.bundle.training_end,
                'unavailable_forecast_intervals':self.history.unavailable,
                'history_end_exclusive':self.history.end,'experiment_id':self.bundle.model_id.split('/')[0]}

    def historical(self,hour,zone,hours=72):
        self.ready()
        return self.history.observed_before(hour,zone,hours)


class SavedEvaluation:
    """Saved final metrics and selected-model predictions; never fits, scores or reselects."""
    def __init__(self,directory,freeze_path,selected):
        self.directory=directory
        self.freeze_path=freeze_path
        self.selected=selected
        self.files=None

    def load(self):
        try:
            if self.files:
                if any(signature(p)!=s for p,s in self.files.items()):raise ValueError('Evaluation changed')
                return self.report
            report_path=self.directory/'report.json'
            report=json.loads(report_path.read_text())
            access=self.directory.parent/'final-test-access.json'
            if (report['freeze_sha256']!=sha256(self.freeze_path) or report['selected_method']!=self.selected
                or report['selection_changed_after_test'] or report['refit']
                or sha256(access)!=report['access_record_sha256']):
                raise ValueError('Assessment does not match validation selection')
            required=[report_path,access]
            for name in ['metrics.json','predictions/predictions.parquet','monthly-metrics.json','coverage.json']:
                path=self.directory/name
                _verified(path,report['artifacts'][name]);required.append(path)
            if json.loads((self.directory/'metrics.json').read_text())!=report['metrics']:
                raise ValueError('Saved metric tables disagree')
            self.report=report
            self.files={p:signature(p) for p in required}
            return report
        except (OSError,ValueError,KeyError,TypeError) as exc:
            raise PredictionError('evaluation_unavailable','Saved final assessment is missing or incompatible; forecasting remains available.',503) from exc

    def summary(self):
        r=self.load()
        return {'selected_method':self.selected,'selection_changed_after_test':False,'refit':False,
                'test_start':r['test_interval']['start_utc_inclusive'],'test_end_exclusive':r['test_interval']['end_utc_exclusive'],
                'methods':[{'method':n,**v['overall'],**v['ranking']} for n,v in r['metrics'].items()],
                'monthly':[{'month':m,**methods[self.selected]['overall']} for m,methods in r['monthly_metrics'].items()],
                'coverage':r['coverage'],'note':'Final test is already exposed. Selection is fixed from validation; DST/history exclusions apply.'}

    def series(self,hour,zone,hours,zones):
        hour=validate_hour(hour);r=self.load()
        stop=hour+timedelta(hours=hours)
        if zone not in zones or not 1<=hours<=168 or hour<utc(r['test_interval']['start_utc_inclusive']) or stop>utc(r['test_interval']['end_utc_exclusive']):
            raise PredictionError('outside_evaluation','Choose a supported zone and up to 168 hours within the final-test interval.',422)
        with duckdb.connect() as con:
            rel=con.read_parquet(str(self.directory/'predictions/predictions.parquet'))
            rows=rel.filter(f"zone_id={zone} AND model_id='{self.selected}' AND hour_start>=TIMESTAMP '{hour.replace(tzinfo=None).isoformat()}' AND hour_start<TIMESTAMP '{stop.replace(tzinfo=None).isoformat()}'").project('hour_start,actual_count,forecast').fetchall()
        self.load()
        found={h:(actual,predicted) for h,actual,predicted in rows}
        return {'zone_id':zone,'selected_method':self.selected,'timezone':'UTC','points':[
            {'hour':(hour+timedelta(hours=i)).isoformat(),'observed_pickups':found.get((hour+timedelta(hours=i)).replace(tzinfo=None),(None,None))[0],
             'predicted_pickups':found.get((hour+timedelta(hours=i)).replace(tzinfo=None),(None,None))[1],
             'eligible':(hour+timedelta(hours=i)).replace(tzinfo=None) in found} for i in range(hours)]}


def load_dashboard_predictor(path):
    try:
        config=load_config(Path(path))
        if 'ablation' not in config:return load_predictor(path)
        return load_annual_predictor(Path(path),config)
    except PredictionError:raise
    except (OSError,ValueError,KeyError,TypeError,StopIteration,ImportError,duckdb.Error) as exc:
        logging.getLogger(__name__).exception('Annual serving bundle unavailable')
        raise PredictionError('artifacts_unavailable','Required model, metadata or historical data are missing or incompatible.') from exc


def load_annual_predictor(path,config):
    import lightgbm as lgb
    root=storage_path(path,config,'artifacts')
    directory=root/'validation-ablation';freeze_path=directory/'freeze.json'
    freeze=json.loads(freeze_path.read_text())
    if freeze['schema_version']!='validation-ablation-v1' or freeze['configuration']!=config:
        raise ValueError('Annual configuration differs from freeze')
    # Serving adapter is new; the unchanged forecasting kernels must match training.
    for name in ['features.py','forecast_candidates.py','spatial.py','modelling.py']:
        if sha256(Path(__file__).with_name(name))!=freeze['code_sha256'][name]:
            raise ValueError('Frozen forecasting kernel differs')
    for name in ['duckdb','numpy','lightgbm','scipy']:
        if version(name)!=freeze['versions'][name]:raise ValueError('Frozen dependency mismatch')
    selected=min(freeze['validation_metrics'],key=lambda n:(freeze['validation_metrics'][n]['overall']['mae'],n))
    if selected!=freeze['selected_method'] or selected not in freeze['models']:
        raise ValueError('Unsupported or inconsistent validation selection')
    meta=freeze['models'][selected]
    required=[path.resolve(),freeze_path]
    for name in [meta['model_file'],'adjacency.json']:
        if Path(name).name!=name:raise ValueError('Invalid bundle path')
        p=directory/name;_verified(p,freeze['artifacts'][name]);required.append(p)
    model=lgb.Booster(model_file=str(directory/meta['model_file']))
    if (model.feature_name()!=meta['features'] or model.num_trees()!=meta['selected_iteration']
        or meta['parameters']['objective']!='poisson'):
        raise ValueError('Selected model schema differs')
    adjacency=json.loads((directory/'adjacency.json').read_text())
    source_path=(path.resolve().parent/config['ablation']['source_config']).resolve()
    _verified(source_path,freeze['inputs'][str(source_path)]);required.append(source_path)
    source=load_config(source_path)
    report_path=storage_path(source_path,source,'reports')/'split-report.json'
    _verified(report_path,freeze['inputs'][str(report_path)]);required.append(report_path)
    split=json.loads(report_path.read_text())
    report=freeze['feature_report'];ids=sorted(report['selected_zone_ids'])
    mapping={str(z):i for i,z in enumerate(ids)}
    if freeze['zone_mapping']!=mapping or set(adjacency['neighbours'])!=set(mapping):raise ValueError('Cohort differs')
    for z,ns in adjacency['neighbours'].items():
        if int(z) in ns or len(ns)!=len(set(ns)) or not set(ns)<=set(ids) or any(int(z) not in adjacency['neighbours'][str(n)] for n in ns):
            raise ValueError('Invalid graph')
    history_path=storage_path(source_path,source,'processed')/'modeling-hourly.parquet'
    expected=next(i for i in split['outputs'] if i['file']==history_path.name)
    _verified(history_path,expected);required.append(history_path)
    calendar=[]
    for month in sorted(source['data']['months']):
        calendar.extend(month_hours(month,source['data']['timezone'],source['data']['ambiguous_time_policy'])[2])
    with duckdb.connect() as con:
        con.read_parquet(str(history_path)).create_view('hourly')
        con.execute('CREATE TABLE calendar(pickup_hour_utc TIMESTAMP,pickup_hour_local TIMESTAMP,utc_offset_minutes SMALLINT)')
        con.executemany('INSERT INTO calendar VALUES (?,?,?)',calendar)
        con.execute('CREATE TABLE candidates(zone_id INTEGER)')
        con.executemany('INSERT INTO candidates VALUES (?)',[(i,) for i in ids])
        _validate_grid(con,len(calendar)*len(ids),len(ids),source['zones']['borough'])
        labels=con.sql('SELECT zone_id,MIN(zone) FROM hourly GROUP BY 1').fetchall()
        unknown=[r[0] for r in con.sql('SELECT DISTINCT pickup_hour_utc FROM hourly WHERE pickup_count IS NULL ORDER BY 1').fetchall()]
    lags,windows=feature_settings(config);lookback=max(lags+windows)
    unavailable=[]
    for h in unknown:
        start=h.replace(tzinfo=__import__('datetime').timezone.utc);end=start+timedelta(hours=lookback+1)
        if unavailable and utc(unavailable[-1]['end'])>=start:unavailable[-1]['end']=end.isoformat()
        else:unavailable.append({'start':start.isoformat(),'end':end.isoformat(),'reason':'Ambiguous DST observations or incomplete preceding history'})
    first,last=report['split_boundaries'][0],report['split_boundaries'][-1]
    history=AnnualHistory(history_path,utc(first['start_utc_inclusive']),utc(last['end_utc_exclusive']),dict(labels),unavailable=unavailable)
    bundle=ModelBundle(model,f"{config['experiment']['id']}/{selected}",meta['features'],mapping,adjacency,lags,windows,
                       'annual-forecast-v1',utc(first['start_utc_inclusive']),utc(first['end_utc_exclusive']),
                       {str(p):signature(p) for p in required},config['modelling']['num_threads'])
    predictor=AnnualPredictor(bundle,history)
    predictor.evaluation=SavedEvaluation(root/'final-test',freeze_path,selected)
    predictor.ready()
    return predictor

"""Explicitly synthetic hourly data, fake predictor and native-model artifacts."""

from datetime import datetime, timedelta, timezone
from importlib.metadata import version
import json
from pathlib import Path

import duckdb
import numpy as np

from streamcast.config import load_config
from streamcast.ingestion import sha256, write_json
from streamcast.modelling import TEMPORAL, SPATIAL
from streamcast.prediction import ModelBundle, ParquetHistory, Predictor


START = datetime(2025,3,1,5,tzinfo=timezone.utc)
HOUR = START+timedelta(hours=200)
ZONES = list(range(1,7))
ADJACENCY = {"neighbours":{str(z):([2] if z==1 else [1] if z==2 else []) for z in ZONES},
             "scope":"selected_modelled_zones_only"}


def write_history(path, *, perturb_from=None, missing=None):
    path.parent.mkdir(parents=True,exist_ok=True)
    with duckdb.connect() as con:
        con.execute("CREATE TABLE synthetic(zone_id INTEGER,zone VARCHAR,pickup_hour_utc TIMESTAMP,pickup_count BIGINT)")
        rows = []
        for i in range(240):
            hour = START+timedelta(hours=i)
            for z in ZONES:
                if missing==(hour,z):
                    continue
                count = 0 if z==6 else z*10+i%24
                if perturb_from is not None and hour>=perturb_from:
                    count+=100000
                rows.append((z,f"Synthetic zone {z}",hour.replace(tzinfo=None),count))
        con.executemany("INSERT INTO synthetic VALUES (?,?,?,?)",rows)
        con.sql("SELECT * FROM synthetic ORDER BY pickup_hour_utc,zone_id").write_parquet(str(path))
    return path


class FakeModel:
    def predict(self, values, num_threads=1):
        return .5*values[:,TEMPORAL.index('lag_1h')]+.25*values[:,-1]+.125


def synthetic_predictor(tmp_path, *, perturb_from=None, missing=None):
    source = write_history(tmp_path/'synthetic.parquet',perturb_from=perturb_from,missing=missing)
    bundle = ModelBundle(FakeModel(),'synthetic/spatial',TEMPORAL+SPATIAL,{str(z):i for i,z in enumerate(ZONES)},
                         ADJACENCY,[1,2,24,168],[3,6,24],'elapsed-hour-features-v1',START,START+timedelta(hours=180),{},1)
    return Predictor(bundle,ParquetHistory(source,START,START+timedelta(hours=240),{z:f'Synthetic zone {z}' for z in ZONES}))


def native_bundle(tmp_path):
    """Tiny synthetic model; no production training, raw data or external access."""
    import lightgbm as lgb
    directory = tmp_path/'artifacts/experiments/synthetic'
    directory.mkdir(parents=True)
    source = write_history(tmp_path/'processed/modeling-hourly.parquet')
    config_path = tmp_path/'configs/synthetic.toml'
    config_path.parent.mkdir()
    config_path.write_text('''[project]
random_seed=42
[data]
months=["2025-03"]
timezone="America/New_York"
[storage]
artifacts="../artifacts"
processed="../processed"
[features]
lags_hours=[1,2,24,168]
rolling_windows_hours=[3,6,24]
rolling_shift_hours=1
[modelling]
run_name="synthetic"
''')
    config = load_config(config_path)
    schema = {'temporal_features':TEMPORAL,'spatial_features':SPATIAL,'zone_mapping':{str(z):i for i,z in enumerate(ZONES)},
              'categorical_features':['zone_id'],'unknown_category_policy':'refuse_unknown_zone',
              'matrix_dtype':'float64; zone_id contains contiguous integer categorical codes',
              'missing_policy':'fixed M2 complete-history eligibility; no imputation; no extra spatial row dropping'}
    write_json(directory/'feature-schema.json',schema)
    write_json(directory/'adjacency.json',ADJACENCY)
    X = np.asarray([[i%6,*([float(i%9+1)]*13)] for i in range(90)])
    model = lgb.train({'objective':'poisson','num_leaves':3,'min_data_in_leaf':2,'num_threads':1,'verbosity':-1,'seed':42},
                      lgb.Dataset(X,label=np.arange(90)%9+1,feature_name=TEMPORAL+SPATIAL,categorical_feature=['zone_id']),num_boost_round=3)
    model.save_model(str(directory/'lightgbm_spatial.txt'))
    intervals = []
    for name,first,last in [('train',0,180),('validation',180,210),('test',210,240)]:
        intervals.append({'name':name,'start_utc_inclusive':(START+timedelta(hours=first)).isoformat(),
                          'end_utc_exclusive':(START+timedelta(hours=last)).isoformat()})
    freeze = {'configuration':config,'versions':{n:version(n) for n in ['duckdb','lightgbm','numpy','scipy']},
              'selected_model':'lightgbm_spatial','schema':schema,
              'feature_report':{'pipeline_version':'elapsed-hour-features-v1','target':'pickup_count','selected_zone_ids':ZONES,'split_boundaries':intervals},
              'models':{'lightgbm_spatial':{'model_file':'lightgbm_spatial.txt','model_sha256':sha256(directory/'lightgbm_spatial.txt'),
                        'parameters':{'objective':'poisson'},'prediction_policy':'Poisson nonnegative fractional forecasts; no clipping',
                        'features':TEMPORAL+SPATIAL,'selected_iteration':model.num_trees()}},
              'validation_metrics':{'lightgbm_spatial':{'overall':{'mae':1.}}},
              'inputs':{str(source):{'size_bytes':source.stat().st_size,'sha256':sha256(source)}},
              'artifacts':{p.name:{'size_bytes':p.stat().st_size,'sha256':sha256(p)} for p in directory.iterdir()}}
    write_json(directory/'freeze.json',freeze)
    return config_path,directory,source

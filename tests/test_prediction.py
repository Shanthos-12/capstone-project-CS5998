"""Isolated synthetic replay, history bounds, missing coverage and artifact tests."""

from datetime import datetime,timedelta,timezone
import json

import duckdb
import pytest

pytest.importorskip('lightgbm')
import numpy as np

from streamcast.ingestion import sha256,write_json
from streamcast.prediction import PredictionError,load_predictor
from service_fixtures import START,HOUR,ZONES,synthetic_predictor,native_bundle


def test_target_only_features_fractional_forecasts_and_neighbour_output_subset(tmp_path,monkeypatch):
    predictor = synthetic_predictor(tmp_path)
    import streamcast.prediction as prediction
    real = prediction.add_temporal_values
    def bounded(con,*args,**kwargs):
        lo,hi,n = con.sql('SELECT MIN(pickup_hour_utc),MAX(pickup_hour_utc),COUNT(*) FROM observations').fetchall()[0]
        assert lo==(HOUR-timedelta(hours=168)).replace(tzinfo=None)
        assert hi==(HOUR-timedelta(hours=1)).replace(tzinfo=None) and n==168*2
        assert 'pickup_count' not in con.table('targets').columns
        return real(con,*args,**kwargs)
    monkeypatch.setattr(prediction,'add_temporal_values',bounded)
    f = predictor.features(HOUR,[1])[0]
    assert 'pickup_count' not in f and f['lag_1h']==17 and f['lag_168h']==18
    assert f['rolling_mean_3h']==16 and f['neighbour_sum_1h']==27
    response = predictor.predict(HOUR,[1])
    assert response['predictions'][0]['predicted_pickups']==15.375
    assert response['latest_observation_hour_used']==HOUR-timedelta(hours=1)


def test_H_and_future_perturbations_do_not_change_features_or_forecasts(tmp_path):
    original = synthetic_predictor(tmp_path/'before')
    changed = synthetic_predictor(tmp_path/'after',perturb_from=HOUR)
    assert original.features(HOUR)==changed.features(HOUR)
    assert original.predict(HOUR)==changed.predict(HOUR)


@pytest.mark.parametrize('lag,zone',[(1,1),(1,2),(168,1)])
def test_missing_temporal_or_neighbour_history_is_unavailable_not_zero(tmp_path,lag,zone):
    predictor = synthetic_predictor(tmp_path,missing=(HOUR-timedelta(hours=lag),zone))
    with pytest.raises(PredictionError) as error:
        predictor.predict(HOUR,[1])
    assert error.value.status==409 and error.value.code=='insufficient_history'


def test_observed_zero_and_structural_isolate_are_valid(tmp_path):
    predictor = synthetic_predictor(tmp_path)
    f = predictor.features(HOUR,[6])[0]
    assert f['lag_1h']==f['rolling_mean_24h']==f['neighbour_count']==f['neighbour_sum_1h']==0
    assert predictor.predict(HOUR,[6])['predictions'][0]['predicted_pickups']==.125


def test_spring_forward_calendar_and_elapsed_hours(tmp_path):
    predictor = synthetic_predictor(tmp_path)
    hour = datetime(2025,3,9,7,tzinfo=timezone.utc)
    f = predictor.features(hour,[1])[0]
    assert (f['hour_of_day'],f['day_of_week'],f['is_weekend'])==(3,6,True)
    assert f['lag_24h']==12  # 2025-03-08 07Z, New York 02:00 rather than 03:00.


def test_full_universe_hotspots_ties_match_predict(tmp_path):
    predictor = synthetic_predictor(tmp_path)
    class Flat:
        def predict(self,values,num_threads=1):return np.ones(len(values))*2.25
    predictor.bundle.model=Flat()
    all_rows = predictor.predict(HOUR)['predictions']
    expected = sorted(all_rows,key=lambda p:(-p['predicted_pickups'],p['zone_id']))[:5]
    ranked = predictor.hotspots(HOUR)['hotspots']
    assert [p['zone_id'] for p in ranked]==[p['zone_id'] for p in expected]==[1,2,3,4,5]
    assert [p['rank'] for p in ranked]==[1,2,3,4,5]


def test_warmup_outside_coverage_invalid_selection_and_k(tmp_path):
    predictor = synthetic_predictor(tmp_path)
    for hour,status in [(START,409),(START-timedelta(hours=1),422),(START+timedelta(hours=240),422)]:
        with pytest.raises(PredictionError) as error:predictor.predict(hour)
        assert error.value.status==status
    for zones in [[],[1,1],[999],[True]]:
        with pytest.raises(PredictionError) as error:predictor.predict(HOUR,zones)
        assert error.value.status==422
    for k in [0,7,True]:
        with pytest.raises(PredictionError) as error:predictor.hotspots(HOUR,k)
        assert error.value.status==422


def test_disappeared_or_changed_source_fails_readiness(tmp_path):
    predictor = synthetic_predictor(tmp_path)
    predictor.history.path.unlink()
    with pytest.raises(PredictionError) as error:predictor.ready()
    assert error.value.status==503


def test_native_bundle_loads_and_predictions_are_stable(tmp_path):
    config,directory,source = native_bundle(tmp_path)
    p=load_predictor(config)
    assert p.bundle.model_id=='synthetic/lightgbm_spatial'
    assert p.predict(HOUR,[1,2])==p.predict(HOUR,[1,2])
    assert p.metadata()['available_forecast_start']==START+timedelta(hours=168)


@pytest.mark.parametrize('broken',['model_missing','data_corrupt','schema_order','category_mapping','graph','version'])
def test_incompatible_artifacts_are_refused(tmp_path,broken):
    config,directory,source = native_bundle(tmp_path)
    freeze_path=directory/'freeze.json';freeze=json.loads(freeze_path.read_text())
    if broken=='model_missing':(directory/'lightgbm_spatial.txt').unlink()
    elif broken=='data_corrupt':source.write_bytes(b'corrupted synthetic parquet')
    elif broken in {'schema_order','category_mapping'}:
        schema=json.loads((directory/'feature-schema.json').read_text())
        if broken=='schema_order':freeze['models']['lightgbm_spatial']['features']=list(reversed(freeze['models']['lightgbm_spatial']['features']))
        else:schema['zone_mapping']['1']=9
        freeze['schema']=schema;write_json(directory/'feature-schema.json',schema)
        path=directory/'feature-schema.json';freeze['artifacts'][path.name]={'size_bytes':path.stat().st_size,'sha256':sha256(path)}
    elif broken=='graph':
        graph=json.loads((directory/'adjacency.json').read_text());graph['neighbours']['1']=[1]
        path=directory/'adjacency.json';write_json(path,graph);freeze['artifacts'][path.name]={'size_bytes':path.stat().st_size,'sha256':sha256(path)}
    else:freeze['versions']['lightgbm']='0.invalid'
    write_json(freeze_path,freeze)
    with pytest.raises(PredictionError) as error:load_predictor(config)
    assert error.value.status==503 and error.value.code=='artifacts_unavailable'

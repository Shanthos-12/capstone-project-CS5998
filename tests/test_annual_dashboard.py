"""Synthetic annual replay contracts and optional saved annual parity checks."""

from datetime import timedelta
import json
from pathlib import Path

import duckdb
import pytest

from streamcast.annual_prediction import AnnualHistory, AnnualPredictor, SavedEvaluation, load_dashboard_predictor
from streamcast.forecast_candidates import HOLIDAY_FEATURES, TREND_FEATURES
from streamcast.prediction import ModelBundle, PredictionError, utc
from streamcast.modelling import TEMPORAL, SPATIAL
from service_fixtures import START,HOUR,ZONES,ADJACENCY,FakeModel,write_history


def synthetic_annual(tmp_path, *, perturb=None,missing=None):
    path=write_history(tmp_path/'hourly.parquet',perturb_from=perturb)
    replacement=path.with_suffix('.tmp.parquet')
    with duckdb.connect() as con:
        con.read_parquet(str(path)).create_view('source')
        if missing:
            zone,hour=missing
            condition=f"zone_id={zone} AND pickup_hour_utc=TIMESTAMP '{hour.replace(tzinfo=None).isoformat()}'"
            con.sql(f"SELECT * REPLACE(CASE WHEN {condition} THEN NULL ELSE pickup_count END AS pickup_count),CASE WHEN {condition} THEN 'ambiguous_local_time' ELSE 'covered' END AS coverage_status FROM source").write_parquet(str(replacement))
        else:
            con.sql("SELECT *, 'covered' AS coverage_status FROM source").write_parquet(str(replacement))
    replacement.replace(path)
    names=TEMPORAL+SPATIAL+HOLIDAY_FEATURES+TREND_FEATURES
    bundle=ModelBundle(FakeModel(),'synthetic-annual/spatial_holiday_trend',names,{str(z):i for i,z in enumerate(ZONES)},
                       ADJACENCY,[1,2,24,168],[3,6,24],'annual-forecast-v1',START,START+timedelta(hours=180),{},1)
    return AnnualPredictor(bundle,AnnualHistory(path,START,START+timedelta(hours=240),{z:f'Synthetic zone {z}' for z in ZONES}))


def test_current_and_future_outcomes_do_not_enter_annual_features_or_forecasts(tmp_path):
    original=synthetic_annual(tmp_path/'original')
    changed=synthetic_annual(tmp_path/'changed',perturb=HOUR)
    assert original.features(HOUR)==changed.features(HOUR)
    assert original.predict(HOUR)==changed.predict(HOUR)
    assert all('pickup_count' not in r for r in original.features(HOUR))
    observed=original.historical(HOUR,1,24)
    assert len(observed['points'])==24
    assert all(utc(p['hour'])<HOUR for p in observed['points'])
    revealed=original.historical(HOUR+timedelta(hours=1),1,24)
    assert utc(revealed['points'][-1]['hour'])==HOUR


def test_entire_lookback_is_required_even_when_individual_features_have_values(tmp_path):
    # H−50 is outside the rolling windows and not one of the 1/2/24/168 lags.
    p=synthetic_annual(tmp_path,missing=(1,HOUR-timedelta(hours=50)))
    with pytest.raises(PredictionError) as exc:p.predict(HOUR,[1])
    assert exc.value.code=='insufficient_history'
    with pytest.raises(PredictionError):p.predict(HOUR,[2])  # Missing neighbour coverage matters too.


def test_training_cutoff_and_explicit_gap_and_null_history(tmp_path):
    p=synthetic_annual(tmp_path,missing=(1,HOUR-timedelta(hours=1)))
    p.history.unavailable=[{'start':HOUR.isoformat(),'end':(HOUR+timedelta(hours=168)).isoformat(),'reason':'synthetic'}]
    with pytest.raises(PredictionError) as exc:p.predict(START+timedelta(hours=179))
    assert exc.value.code=='outside_coverage'
    with pytest.raises(PredictionError) as exc:p.predict(HOUR)
    assert exc.value.details['available_after']==(HOUR+timedelta(hours=168)).isoformat()
    assert p.historical(HOUR,1,24)['points'][-1]['observed_pickups'] is None
    assert p.metadata()['available_forecast_start']==p.bundle.training_end


def test_annual_http_history_no_target_leak_and_unsupported_evaluation(tmp_path):
    from fastapi.testclient import TestClient
    from streamcast.api import create_app
    predictor=synthetic_annual(tmp_path)
    with TestClient(create_app(loader=lambda _:predictor)) as client:
        assert client.get('/ready').json()=={'ready':True}
        body={'forecast_hour':HOUR.isoformat(),'zone_id':1,'hours':24}
        response=client.post('/history',json=body)
        assert response.status_code==200
        assert all(utc(p['hour'])<HOUR for p in response.json()['points'])
        assert client.post('/history',json={**body,'zone_id':'1'}).status_code==422
        assert client.post('/history',json={**body,'hours':745}).status_code==422
        assert client.post('/predict',json={'forecast_hour':HOUR.isoformat()}).status_code==200
        assert client.get('/evaluation').status_code==409


ROOT=Path(__file__).resolve().parents[1]
HOURS=['2025-09-01T04:00:00Z','2025-11-02T04:00:00Z','2025-11-09T07:00:00Z',
       '2025-11-27T05:00:00Z','2025-12-25T05:00:00Z','2026-01-01T04:00:00Z']


@pytest.fixture(scope='module')
def real_annual():
    if not (ROOT/'artifacts/year2025-ablation-v1/final-test/report.json').is_file():
        pytest.skip('Local annual model/evaluation missing; never downloaded')
    return load_dashboard_predictor(ROOT/'configs/year2025-ablation-v1.toml')


@pytest.mark.real_artifacts
@pytest.mark.parametrize('hour',HOURS)
def test_real_annual_matches_frozen_validation_or_test_predictions(real_annual,hour):
    predictor=real_annual
    split='validation' if utc(hour)<utc('2025-11-01T04:00:00Z') else 'test'
    root=ROOT/'artifacts/year2025-ablation-v1'
    path=root/'validation-ablation/validation/predictions.parquet' if split=='validation' else root/'final-test/predictions/predictions.parquet'
    with duckdb.connect() as con:
        rows=con.read_parquet(str(path)).filter(f"model_id='spatial_holiday_trend' AND hour_start=TIMESTAMP '{utc(hour).replace(tzinfo=None).isoformat()}'").project('zone_id,forecast').fetchall()
    expected=dict(rows)
    result=predictor.predict(utc(hour))
    assert len(expected)==len(result['predictions'])==20
    assert {r['zone_id']:r['predicted_pickups'] for r in result['predictions']}==pytest.approx(expected,rel=0,abs=1e-10)
    assert predictor.predict(utc(hour),[161])['predictions'][0]['predicted_pickups']==pytest.approx(expected[161],rel=0,abs=1e-10)


@pytest.mark.real_artifacts
def test_real_annual_saved_evaluation_and_dst_readiness(real_annual):
    p=real_annual
    for hour in ['2025-11-02T05:00:00Z','2025-11-02T06:00:00Z','2025-11-09T06:00:00Z']:
        with pytest.raises(PredictionError) as exc:p.predict(utc(hour))
        assert exc.value.code=='insufficient_history'
    summary=p.evaluation.summary()
    assert summary['selected_method']=='spatial_holiday_trend'
    selected=next(m for m in summary['methods'] if m['method']==summary['selected_method'])
    assert selected['mae']==pytest.approx(19.433528131071,rel=0,abs=1e-9)
    series=p.evaluation.series(utc('2025-11-02T04:00:00Z'),161,4,p.zones)
    assert [r['eligible'] for r in series['points']]==[True,False,False,False]
    assert all(r['predicted_pickups'] is None for r in series['points'][1:])
    assert p.history.observed_before(utc('2025-11-02T07:00:00Z'),161,3)['points'][-1]['observed_pickups'] is None
    p.ready()


@pytest.mark.real_artifacts
def test_real_evaluation_removal_is_independent_of_forecast_readiness(real_annual,tmp_path):
    missing=SavedEvaluation(tmp_path/'missing',ROOT/'artifacts/year2025-ablation-v1/validation-ablation/freeze.json','spatial_holiday_trend')
    with pytest.raises(PredictionError) as exc:missing.summary()
    assert exc.value.code=='evaluation_unavailable'
    real_annual.ready()

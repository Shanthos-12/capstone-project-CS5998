"""Real-artifact replay verification; optional local inputs, never downloaded."""

from datetime import datetime,timezone
import json
from pathlib import Path

import duckdb
import pytest

pytest.importorskip('fastapi')
pytest.importorskip('lightgbm')
from fastapi.testclient import TestClient
from streamcast.api import create_app
from streamcast.features import add_feature_view
from streamcast.modelling import matrix


ROOT=Path(__file__).resolve().parents[1]
RUN=ROOT/'artifacts/q1-2025/experiments/q1-poisson-v2'
DATA=ROOT/'data/processed/q1-2025'
HOURS=['2025-01-08T05:00:00Z','2025-03-05T04:00:00Z','2025-03-09T06:00:00Z',
       '2025-03-09T07:00:00Z','2025-03-18T16:00:00Z','2025-03-19T12:00:00Z','2025-04-01T03:00:00Z']
pytestmark=pytest.mark.real_artifacts


@pytest.fixture(scope='module')
def real_client():
    required=[RUN/'freeze.json',RUN/'lightgbm_spatial.txt',DATA/'features-all.parquet',RUN/'test/predictions.parquet']
    if not all(p.is_file() for p in required):
        pytest.skip('Verified real Q1 artifacts are absent; no download is attempted')
    with TestClient(create_app(ROOT/'configs/q1-2025.toml')) as client:
        assert client.get('/ready').status_code==200
        yield client


@pytest.mark.parametrize('hour',HOURS)
def test_real_feature_and_prediction_parity(real_client,hour):
    predictor=real_client.app.state.predictor
    instant=datetime.fromisoformat(hour.replace('Z','+00:00'))
    actual_features=predictor.features(instant)
    with duckdb.connect() as con:
        relation=con.read_parquet(str(DATA/'features-all.parquet')).filter(f"hour_start=TIMESTAMP '{instant.replace(tzinfo=None).isoformat()}'").order('zone_id')
        offline=[dict(zip(relation.columns,r)) for r in relation.fetchall()]
        predictions={}
        for period in ['validation','test']:
            relation=con.read_parquet(str(RUN/period/'predictions.parquet')).filter(
                f"hour_start=TIMESTAMP '{instant.replace(tzinfo=None).isoformat()}' AND model_id='lightgbm_spatial'")
            predictions.update({r[1]:r[3] for r in relation.fetchall()})
    assert len(offline)==len(actual_features)==20
    for actual,expected in zip(actual_features,offline):
        assert 'pickup_count' not in actual
        for name in predictor.bundle.names:
            if name.startswith('neighbour_'):continue
            assert actual[name]==pytest.approx(expected[name],abs=1e-12)
    # The spatial features additionally match the verified offline generation path.
    from streamcast.modelling import load_rows
    freeze=json.loads((RUN/'freeze.json').read_text())
    period=offline[0]['split']
    full_spatial=load_rows(DATA,period,freeze['feature_report'],predictor.bundle.adjacency)
    expected_spatial={r['zone_id']:r for r in full_spatial if r['hour_start']==instant.replace(tzinfo=None)}
    for actual in actual_features:
        for name in ['neighbour_count','neighbour_sum_1h','neighbour_mean_1h']:
            assert actual[name]==pytest.approx(expected_spatial[actual['zone_id']][name],abs=1e-12)
    response=real_client.post('/predict',json={'forecast_hour':hour})
    assert response.status_code==200
    forecasts={r['zone_id']:r['predicted_pickups'] for r in response.json()['predictions']}
    if predictions:
        assert forecasts==pytest.approx(predictions,rel=0,abs=1e-10)
    else:
        expected=predictor.bundle.model.predict(matrix(list(expected_spatial.values()),predictor.bundle.names,predictor.bundle.mapping),num_threads=2)
        assert forecasts==pytest.approx(dict(zip(expected_spatial,expected)),rel=0,abs=1e-10)
    selected=real_client.post('/predict',json={'forecast_hour':hour,'zone_ids':[161,140]}).json()['predictions']
    assert {r['zone_id']:r['predicted_pickups'] for r in selected}==pytest.approx({z:forecasts[z] for z in [161,140]},rel=0,abs=1e-10)


def test_real_hotspots_match_all_zone_predictions(real_client):
    body={'forecast_hour':'2025-03-19T12:00:00Z'}
    predictions=real_client.post('/predict',json=body).json()['predictions']
    ranked=real_client.post('/hotspots',json=body).json()
    assert ranked['zone_universe_size']==20
    assert ranked['hotspots']==[dict(row,rank=i+1) for i,row in enumerate(sorted(predictions,key=lambda r:(-r['predicted_pickups'],r['zone_id']))[:5])]


def test_shared_kernel_preserves_all_real_offline_feature_rows(real_client):
    with duckdb.connect() as con:
        con.execute('SET threads=2')
        con.read_parquet(str(DATA/'modeling-hourly.parquet')).create_view('observations')
        add_feature_view(con,[1,2,24,168],[3,6,24])
        con.read_parquet(str(DATA/'features-all.parquet')).create_view('offline')
        differences=con.sql('''SELECT COUNT(*) FROM (
            (SELECT * FROM forecast_features EXCEPT ALL SELECT * FROM offline)
            UNION ALL (SELECT * FROM offline EXCEPT ALL SELECT * FROM forecast_features))''').fetchall()[0][0]
        assert differences==0

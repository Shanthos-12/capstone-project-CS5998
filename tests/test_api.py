"""HTTP contracts with explicitly synthetic observations and a fake model."""

from datetime import timedelta

import pytest

pytest.importorskip('fastapi')
pytest.importorskip('lightgbm')
from fastapi.testclient import TestClient

from streamcast.api import create_app
from service_fixtures import HOUR,START,synthetic_predictor


@pytest.fixture(scope='module')
def client(tmp_path_factory):
    predictor=synthetic_predictor(tmp_path_factory.mktemp('synthetic-api'))
    loads=[]
    def loader(path):
        loads.append(path)
        return predictor
    with TestClient(create_app(loader=loader)) as client:
        yield client
        assert len(loads)==1  # Readiness and repeated requests never reload the model.


def request_time(hour=HOUR):
    return hour.isoformat().replace('+00:00','Z')


def test_health_ready_zones_and_safe_model_metadata(client):
    assert client.get('/health').json()=={'status':'ok'}
    assert client.get('/ready').json()=={'ready':True}
    assert [r['zone_id'] for r in client.get('/zones').json()['zones']]==list(range(1,7))
    response=client.get('/model')
    assert response.status_code==200
    data=response.json()
    assert data['mode']=='historical_replay' and data['forecast_horizon_hours']==1
    assert data['supported_zone_count']==6 and data['feature_schema_version']=='elapsed-hour-features-v1'
    assert data['available_forecast_start']==request_time(START+timedelta(hours=168))
    assert 'files' not in data and 'mapping' not in data and '/tmp/' not in response.text


def test_selected_and_full_predictions_and_no_actual_target_disclosure(client):
    body={'forecast_hour':request_time(),'zone_ids':[2,1]}
    response=client.post('/predict',json=body)
    assert response.status_code==200
    result=response.json()
    assert [p['zone_id'] for p in result['predictions']]==[2,1]
    assert result['forecast_start']==request_time() and result['forecast_end']==request_time(HOUR+timedelta(hours=1))
    assert result['latest_observation_hour_used']==request_time(HOUR-timedelta(hours=1))
    assert result['timezone']=='UTC' and result['mode']=='historical_replay'
    assert 'actual' not in response.text and 'pickup_count' not in response.text
    all_rows=client.post('/predict',json={'forecast_hour':request_time()}).json()['predictions']
    assert result['predictions']==[p for z in [2,1] for p in all_rows if p['zone_id']==z]


def test_hotspots_matches_full_universe_prediction_ranking(client):
    predictions=client.post('/predict',json={'forecast_hour':request_time()}).json()['predictions']
    response=client.post('/hotspots',json={'forecast_hour':request_time()})
    assert response.status_code==200
    data=response.json()
    expected=sorted(predictions,key=lambda r:(-r['predicted_pickups'],r['zone_id']))[:5]
    assert data['hotspots']==[dict(r,rank=i+1) for i,r in enumerate(expected)]
    assert data['zone_universe_size']==6 and data['k']==5


@pytest.mark.parametrize('hour',[
    'not-a-time','2025-03-09T02:00:00','2025-11-02T01:00:00',
    '2025-11-02T01:00:00-04:00','2025-03-09T02:00:00-05:00',
    '2025-03-19T12:30:00Z','2025-03-19T12:00:01Z','2025-03-19T12:00:00.001Z',1742385600,
])
def test_invalid_unsupported_or_ambiguous_time_representations(client,hour):
    response=client.post('/predict',json={'forecast_hour':hour})
    assert response.status_code==422
    assert response.json()['error']['code']=='invalid_request'


@pytest.mark.parametrize('ids',[[],[1,1],[999],['1'],[True],[-1]])
def test_invalid_zone_selections(client,ids):
    response=client.post('/predict',json={'forecast_hour':request_time(),'zone_ids':ids})
    assert response.status_code==422 and 'error' in response.json()


@pytest.mark.parametrize('k',[0,-1,7,True,2.5,'5'])
def test_invalid_hotspot_K(client,k):
    response=client.post('/hotspots',json={'forecast_hour':request_time(),'k':k})
    assert response.status_code==422 and 'error' in response.json()


def test_hotspots_cannot_silently_rank_an_output_subset(client):
    assert client.post('/hotspots',json={'forecast_hour':request_time(),'zone_ids':[1]}).status_code==422


def test_warmup_and_outside_coverage_have_distinct_errors(client):
    response=client.post('/predict',json={'forecast_hour':request_time(START)})
    assert response.status_code==409 and response.json()['error']['code']=='insufficient_history'
    response=client.post('/predict',json={'forecast_hour':'2026-01-01T00:00:00Z'})
    assert response.status_code==422 and response.json()['error']['code']=='outside_coverage'


def test_missing_artifacts_keep_health_up_and_readiness_down(tmp_path):
    with TestClient(create_app(tmp_path/'missing.toml')) as client:
        assert client.get('/health').status_code==200
        response=client.get('/ready')
        assert response.status_code==503 and response.json()['ready'] is False
        for route in ['/zones','/model']:
            assert client.get(route).status_code==503
        response=client.post('/predict',json={'forecast_hour':request_time()})
        assert response.status_code==503 and response.json()['error']['code']=='artifacts_unavailable'
        assert str(tmp_path) not in response.text


def test_missing_history_during_prediction_and_removed_source(tmp_path):
    predictor=synthetic_predictor(tmp_path,missing=(HOUR-timedelta(hours=1),2))
    with TestClient(create_app(loader=lambda _:predictor)) as client:
        response=client.post('/predict',json={'forecast_hour':request_time(),'zone_ids':[1]})
        assert response.status_code==409 and response.json()['error']['code']=='insufficient_history'
        predictor.history.path.unlink()
        assert client.get('/health').status_code==200 and client.get('/ready').status_code==503
        assert client.post('/predict',json={'forecast_hour':request_time()}).status_code==503


def test_prediction_failure_is_a_structured_service_error(tmp_path):
    predictor=synthetic_predictor(tmp_path)
    class Broken:
        def predict(self,*args,**kwargs):raise ValueError('internal diagnostic')
    predictor.bundle.model=Broken()
    with TestClient(create_app(loader=lambda _:predictor)) as client:
        response=client.post('/predict',json={'forecast_hour':request_time()})
        assert response.status_code==503 and response.json()['error']['code']=='prediction_failed'
        assert 'internal diagnostic' not in response.text

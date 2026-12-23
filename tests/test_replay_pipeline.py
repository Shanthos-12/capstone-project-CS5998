"""Synthetic trips → transactional runner → HTTP → dashboard asset/clock contracts."""

from datetime import timedelta
import fcntl
import json

from fastapi.testclient import TestClient
import pytest

from streamcast.api import create_app
from streamcast.ingestion import sha256
from streamcast.prediction import PredictionError,utc
from streamcast.replay_service import ReplayService,load_replay_service
from streamcast.trip_replay import TripReplay
from test_trip_replay import fixture_project


def make_pipeline(tmp_path):
    config,predictor,start=fixture_project(tmp_path)
    boundary=tmp_path/'zones.geojson'
    boundary.write_text(json.dumps({'type':'FeatureCollection','features':[
        {'type':'Feature','properties':{'locationid':z,'zone':name,'borough':'Manhattan'},
         'geometry':{'type':'Polygon','coordinates':[[[x,40],[x+.005,40],[x+.005,40.005],[x,40.005],[x,40]]]}}
        for z,name,x in [(1,'Synthetic A',-74),(2,'Synthetic B',-73.99)]]}))
    predictor.bundle.adjacency['source_sha256']=sha256(boundary)
    config.write_text(config.read_text().replace('reports = "../docs/reports"','reports = "../docs/reports"\nartifacts = "../artifacts"')+
                      '\n[modelling]\nboundary_file="../zones.geojson"\nboundary_url="https://example.invalid/synthetic-zones"\n')
    runner=TripReplay(config,start.isoformat(),(start+timedelta(hours=3)).isoformat(),'synthetic-pipeline',2,predictor=predictor)
    runner.run(prepare_only=True)
    return config,predictor,start,runner


def application(parts):
    config,predictor,_,runner=parts
    # Exercise the real attach loader, hashes and output directory resolution.
    return create_app(config,loader=lambda _:predictor,replay_run=runner.directory.name)


def advance(client,state):
    response=client.post('/replay/advance',json={'expected_revision':state['revision']})
    assert response.status_code==200,response.text
    return response.json()


def test_full_raw_trip_to_api_map_contract_and_shared_clock(tmp_path):
    parts=make_pipeline(tmp_path);_,_,start,_=parts
    with TestClient(application(parts)) as client:
        assert client.get('/ready').json()=={'ready':True}
        meta=client.get('/model').json();assert meta['replay']['run_id']=='synthetic-pipeline'
        assert 'Process next batch' in client.get('/dashboard').text
        for asset in ['app.mjs','replay-ui.mjs','annual-ui.mjs','style.css']:
            assert client.get('/dashboard-assets/'+asset).status_code==200
        boundaries=client.get('/zone-boundaries').json()
        state=client.get('/replay').json()
        assert state['events_committed']==0 and state['last_completed'] is None
        assert state['clock']==start.isoformat() and state['forecast']['predictions'][0]['predicted_pickups']==2.625
        assert all(p['source']=='bootstrap' for p in state['history']['points'])
        assert client.post('/predict',json={'forecast_hour':(start+timedelta(hours=1)).isoformat()}).status_code==409
        for _ in range(2):
            state=advance(client,state)
            assert state['clock']==start.isoformat() and state['last_completed'] is None
            assert state['forecast']['predictions'][0]['predicted_pickups']==2.625
        assert state['pending_events']==4
        state=advance(client,state)
        assert state['clock']==(start+timedelta(hours=1)).isoformat() and state['pending_events']==0
        assert state['last_completed']['observed_pickups']==2 and state['last_completed']['counts_match']
        assert state['history']['points'][-1]['observed_pickups']==2
        assert state['history']['points'][-1]['source']=='trip_replay'
        assert state['forecast']['predictions'][0]['predicted_pickups']==3.625
        forecast=client.post('/predict',json={'forecast_hour':state['clock']}).json()
        assert forecast['replay_run_id']==state['run_id'] and utc(forecast['simulation_clock'])==utc(state['clock'])
        assert forecast['predictions']==state['forecast']['predictions']
        assert {f['properties']['zone_id'] for f in boundaries['features']}=={p['zone_id'] for p in forecast['predictions']}
        ranked=client.post('/hotspots',json={'forecast_hour':state['clock'],'k':2}).json()['hotspots']
        assert ranked==state['hotspots']
        assert client.post('/history',json={'forecast_hour':(start+timedelta(hours=2)).isoformat(),'zone_id':1}).status_code==409
        assert client.get('/evaluation').status_code==409
        assert client.post('/evaluation/series',json={'forecast_hour':start.isoformat(),'zone_id':1}).status_code==409
        selected=client.post('/replay/snapshot',json={'zone_id':2,'hours':2,'k':1}).json()
        assert selected['last_completed']['observed_pickups']==3 and len(selected['hotspots'])==1
        assert 'inputs' not in state and str(tmp_path) not in json.dumps(state)


def test_api_restart_restores_clock_pending_counts_and_saved_forecast(tmp_path):
    parts=make_pipeline(tmp_path)
    with TestClient(application(parts)) as client:
        initial=client.get('/replay').json();saved=advance(client,initial)
    # Attach a new runner/service, as after a server process restart. Retrieval
    # must use the checkpointed forecast even if a model call would now fail.
    original=parts[1].bundle.model
    class NoPrediction:
        def predict(self,*args,**kwargs):raise AssertionError('Saved forecast must be reused')
    parts[1].bundle.model=NoPrediction()
    with TestClient(application(parts)) as client:
        restored=client.get('/replay').json()
        assert restored==saved
        assert client.post('/predict',json={'forecast_hour':saved['clock']}).status_code==200
    parts[1].bundle.model=original
    with TestClient(application(parts)) as client:
        state=client.get('/replay').json()
        while state['status']!='complete':state=advance(client,state)
        assert state['events_committed']==7 and state['hours_completed']==3
        assert state['last_completed']['observed_pickups']==0
        assert advance(client,state)==state


def test_stale_and_concurrent_advance_cannot_process_twice(tmp_path):
    parts=make_pipeline(tmp_path)
    with TestClient(application(parts)) as client:
        before=client.get('/replay').json();after=advance(client,before)
        response=client.post('/replay/advance',json={'expected_revision':before['revision']})
        assert response.status_code==409 and response.json()['error']['code']=='replay_advanced'
        assert client.get('/replay').json()==after
        with (parts[3].directory/'.writer.lock').open('a') as lock:
            fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
            response=client.post('/replay/advance',json={'expected_revision':after['revision']})
            assert response.status_code==409 and response.json()['error']['code']=='replay_busy'
        assert client.get('/replay').json()==after


def test_publication_and_next_forecast_are_atomic_and_retryable(tmp_path):
    parts=make_pipeline(tmp_path);config,predictor,start,runner=parts
    bridge=ReplayService(runner)
    app=create_app(config,loader=lambda _:predictor,replay_run=runner.directory.name,replay_loader=lambda *_:bridge)
    forecast=runner._forecast
    observations=[]
    def fail_next(db,hour):
        if hour>start:
            observations.append(bridge.snapshot())  # independent read during uncommitted clock advance
            raise PredictionError('synthetic_failure','Injected next-forecast failure')
        return forecast(db,hour)
    with TestClient(app) as client:
        state=client.get('/replay').json();state=advance(client,state);state=advance(client,state)
        runner._forecast=fail_next
        response=client.post('/replay/advance',json={'expected_revision':state['revision']})
        assert response.status_code==503
        state=client.get('/replay').json()
        assert state['clock']==start.isoformat() and state['hours_completed']==0 and state['pending_events']==5
        assert observations[0]['clock']==start.isoformat() and observations[0]['last_completed'] is None
        runner._forecast=forecast
        state=advance(client,state)
        assert state['clock']==(start+timedelta(hours=1)).isoformat() and state['pending_events']==0


def test_external_cli_commits_are_seen_by_the_same_api_clock(tmp_path):
    parts=make_pipeline(tmp_path)
    with TestClient(application(parts)) as client:
        before=client.get('/replay').json()
        parts[3].run(max_batches=3)
        after=client.get('/replay').json()
        assert after['hours_completed']==1 and after['clock']!=before['clock']
        assert after['last_completed']['counts_match']


def test_final_publication_includes_terminal_status_before_runner_returns(tmp_path):
    parts=make_pipeline(tmp_path);runner=parts[3];bridge=ReplayService(runner)
    publish=runner._publish;seen=[]
    def observe(db,hour):
        publish(db,hour)
        state=bridge.snapshot()
        if hour+timedelta(hours=1)==runner.end:seen.append(state)
    runner._publish=observe
    runner.run()
    assert seen[0]['status']=='complete' and seen[0]['clock']==runner.end.isoformat()


def test_missing_or_changed_run_fails_closed_without_offline_fallback(tmp_path):
    parts=make_pipeline(tmp_path)
    with TestClient(create_app(parts[0],loader=lambda _:parts[1],replay_run='missing')) as client:
        assert client.get('/ready').status_code==503
        assert client.post('/predict',json={'forecast_hour':parts[2].isoformat()}).status_code==503
    with TestClient(application(parts)) as client:
        parts[1].history.path.unlink()
        assert client.get('/ready').status_code==503 and client.get('/replay').status_code==503


@pytest.mark.parametrize('body',[{'expected_revision':True},{'expected_revision':-1},{'expected_revision':0,'max_batches':11},{'expected_revision':0,'forecast_hour':'2025-01-01T00:00:00Z'}])
def test_replay_control_request_validation(tmp_path,body):
    parts=make_pipeline(tmp_path)
    with TestClient(application(parts)) as client:
        assert client.post('/replay/advance',json=body).status_code==422


def test_annual_browsing_does_not_advance_or_leak_into_replay(tmp_path):
    parts=make_pipeline(tmp_path)
    predictor,start=parts[1],parts[2]
    future=start+timedelta(hours=2)
    predictor.historical=lambda hour,zone,hours: {'as_of':hour.isoformat(),'zone_id':zone,'points':[]}
    class SavedResults:
        def summary(self):return {'selected_method':'synthetic-selected','saved':True}
        def series(self,hour,zone,hours,zones):return {'zone_id':zone,'saved':True}
    predictor.evaluation=SavedResults()
    with TestClient(application(parts)) as client:
        before=client.get('/replay').json()
        body={'forecast_hour':future.isoformat(),'zone_id':1,'hours':2}
        assert client.post('/annual/history',json=body).json()['as_of']==future.isoformat()
        assert client.get('/evaluation').json()['saved'] is True
        assert client.post('/evaluation/series',json=body).json()['saved'] is True
        # Forecast-context history still cannot read ahead of the committed clock.
        assert client.post('/history',json=body).status_code==409
        assert client.get('/replay').json()==before

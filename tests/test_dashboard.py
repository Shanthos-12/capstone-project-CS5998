"""Dashboard delivery and geometry contracts using labelled synthetic polygons."""
import hashlib
import json
from pathlib import Path
from types import SimpleNamespace

import pytest
pytest.importorskip('fastapi')
pytest.importorskip('shapely')
from fastapi.testclient import TestClient
from streamcast.api import create_app
from streamcast.dashboard import load_boundaries
from streamcast.prediction import PredictionError


def fixture(tmp_path):
    features=[]
    for zone, x in [(1,-74),(1,-73.99),(2,-73.98)]:
        features.append({'type':'Feature','properties':{'locationid':zone,'zone':f'Synthetic {zone}','borough':'Manhattan'},
                         'geometry':{'type':'Polygon','coordinates':[[[x,40],[x+.005,40],[x+.005,40.005],[x,40.005],[x,40]]]}})
    path=tmp_path/'zones.geojson'
    path.write_text(json.dumps({'type':'FeatureCollection','features':features}))
    config=tmp_path/'test.toml'
    config.write_text('[data]\nmonths=["2025-01"]\n[modelling]\nboundary_file="zones.geojson"\nboundary_url="https://example.invalid/synthetic"\n')
    predictor=SimpleNamespace(zones=[1,2],history=SimpleNamespace(zone_names={1:'Synthetic 1',2:'Synthetic 2'}),
        bundle=SimpleNamespace(adjacency={'source_sha256':hashlib.sha256(path.read_bytes()).hexdigest()}),ready=lambda:None)
    return config,path,predictor


def test_synthetic_multipart_dissolve_and_stable_ids(tmp_path):
    config,path,predictor=fixture(tmp_path)
    data,source,_=load_boundaries(config,predictor)
    assert source==path
    assert [f['properties']['zone_id'] for f in data['features']]==[1,2]
    assert data['features'][0]['geometry']['type']=='MultiPolygon'
    assert 'pickup_count' not in json.dumps(data)


@pytest.mark.parametrize('failure',['checksum','missing_zone','name','geometry'])
def test_refuses_incompatible_synthetic_map(tmp_path,failure):
    config,path,predictor=fixture(tmp_path)
    data=json.loads(path.read_text())
    if failure=='missing_zone':data['features']=data['features'][:-1]
    if failure=='name':data['features'][0]['properties']['zone']='Wrong'
    if failure=='geometry':data['features'][0]['geometry']['coordinates']=[[[0,0],[1,1],[1,0],[0,1],[0,0]]]
    path.write_text(json.dumps(data)+' ')
    if failure!='checksum':predictor.bundle.adjacency['source_sha256']=hashlib.sha256(path.read_bytes()).hexdigest()
    with pytest.raises(PredictionError,match='Local zone boundaries'):load_boundaries(config,predictor)


def test_dashboard_available_without_model_and_no_external_assets(tmp_path):
    with TestClient(create_app(tmp_path/'missing.toml')) as client:
        page=client.get('/dashboard')
        assert page.status_code==200 and 'Historical replay' in page.text
        for name in ['app.mjs','logic.mjs','style.css']:
            assert client.get('/dashboard-assets/'+name).status_code==200
        assert client.get('/zone-boundaries').status_code==503
        assert 'src="https://' not in page.text


def test_cached_boundary_disappearance_does_not_break_prediction_readiness(tmp_path):
    config,path,predictor=fixture(tmp_path)
    with TestClient(create_app(config,loader=lambda _:predictor)) as client:
        assert client.get('/zone-boundaries').status_code==200
        path.unlink()
        response=client.get('/zone-boundaries')
        assert response.status_code==503 and response.json()['error']['code']=='boundaries_unavailable'
        assert client.get('/ready').status_code==200

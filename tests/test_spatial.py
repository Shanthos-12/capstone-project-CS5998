"""Synthetic adjacency and clock-alignment fixtures; no real data findings."""

from datetime import datetime, timedelta
import json

import duckdb
import pytest

from streamcast.spatial import add_spatial_view, build_adjacency
from streamcast.features import add_feature_view


MAPPING = {"neighbours": {"1": [2], "2": [1], "3": []}}


def fixture(con):
    con.execute("CREATE TABLE observations(zone_id INTEGER,pickup_hour_utc TIMESTAMP,pickup_hour_local TIMESTAMP,pickup_count BIGINT)")
    con.executemany("INSERT INTO observations VALUES (?,?,?,?)", [
        (z, datetime(2025,1,1)+timedelta(hours=h), datetime(2025,1,1)+timedelta(hours=h), z*100+h)
        for h in range(8) for z in (1,2,3)])


def views(con):
    add_feature_view(con,[1,2],[3])
    con.sql("SELECT * FROM forecast_features").create_view("temporal", replace=True)
    add_spatial_view(con,MAPPING)


def test_spatial_H_minus_one_zone_isolation_and_structural_isolate():
    with duckdb.connect() as con:
        fixture(con)
        views(con)
        query = "SELECT zone_id,neighbour_count,neighbour_sum_1h,neighbour_mean_1h FROM spatial_features WHERE hour_start=TIMESTAMP '2025-01-01 04:00:00' ORDER BY zone_id"
        assert con.sql(query).fetchall() == [(1,1,203,203.),(2,1,103,103.),(3,0,0,0.)]
        assert con.sql("SELECT neighbour_sum_1h FROM spatial_features WHERE zone_id=1 ORDER BY hour_start LIMIT 1").fetchall()[0][0] is None
        con.execute("DELETE FROM observations WHERE zone_id=2 AND pickup_hour_utc=TIMESTAMP '2025-01-01 03:00:00'")
        views(con)
        assert con.sql(query).fetchall()[0] == (1,1,None,None)


def test_current_and_future_changes_do_not_change_temporal_or_spatial_features_at_H():
    with duckdb.connect() as con:
        fixture(con)
        views(con)
        query = "SELECT zone_id,lag_1h,lag_2h,rolling_mean_3h,neighbour_sum_1h,neighbour_mean_1h FROM spatial_features WHERE hour_start=TIMESTAMP '2025-01-01 04:00:00' ORDER BY zone_id"
        before = con.sql(query).fetchall()
        con.execute("UPDATE observations SET pickup_count=pickup_count+99999 WHERE pickup_hour_utc>=TIMESTAMP '2025-01-01 04:00:00'")
        views(con)
        assert con.sql(query).fetchall() == before


def test_adjacency_requires_symmetric_no_self_no_duplicate_edges():
    with duckdb.connect() as con:
        fixture(con)
        views(con)
        for mapping in [{"1":[1]}, {"1":[2],"2":[]}, {"1":[2,2],"2":[1]}]:
            with pytest.raises(ValueError):
                add_spatial_view(con,{"neighbours":mapping})


def test_official_geometry_contract_point_contacts_and_isolates(tmp_path):
    pytest.importorskip("shapely")
    def polygon(x,y):
        return {"type":"Polygon", "coordinates":[[[x,y],[x+1,y],[x+1,y+1],[x,y+1],[x,y]]]}
    path = tmp_path/"synthetic.geojson"
    doc = {"type":"FeatureCollection", "features":[
        {"type":"Feature","properties":{"locationid":z},"geometry":polygon(x,y)}
        for z,x,y in [(1,0,0),(2,1,0),(3,2,1),(4,10,10)]]}
    path.write_text(json.dumps(doc))
    path.with_suffix('.geojson.acquired-at.txt').write_text("2026-11-21T00:00:00Z")
    result = build_adjacency(path,[1,2,3,4],"synthetic://fixture")
    assert result['neighbours'] == {'1':[2],'2':[1,3],'3':[2],'4':[]}
    assert result['isolated_zones'] == [4] and result['geometry_repaired_with_make_valid'] == []
    with pytest.raises(ValueError,match="omits"):
        build_adjacency(path,[99],"synthetic://fixture")
    doc['features'].append(doc['features'][0])
    path.write_text(json.dumps(doc))
    dissolved = build_adjacency(path,[1,2,3,4],"synthetic://fixture")
    assert dissolved['neighbours'] == result['neighbours']
    assert dissolved['multipart_zone_rows_dissolved'] == {'1':2}
    doc['features'][-1] = dict(doc['features'][0],properties={'locationid':1,'zone':'Conflicting synthetic identity'})
    path.write_text(json.dumps(doc))
    with pytest.raises(ValueError,match="Conflicting"):
        build_adjacency(path,[1],"synthetic://fixture")

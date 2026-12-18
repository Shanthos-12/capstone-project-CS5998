"""Synthetic fixtures only: unequal exposure, elapsed-hour alignment and held-out denial."""

from datetime import datetime, timedelta
from pathlib import Path
import json

import duckdb
import pytest

from streamcast.expanded_eda import expanded_tables, run_expanded_eda
from test_eda import eda_project


def test_partial_months_constant_series_isolates_and_elapsed_lag():
    with duckdb.connect() as con:
        con.execute('CREATE TABLE training(zone_id INTEGER,pickup_hour_utc TIMESTAMP,pickup_hour_local TIMESTAMP,pickup_count BIGINT)')
        # Two local hours on either side of midnight; very unequal pickup exposure.
        rows=[]
        for i, (utc,local) in enumerate([(datetime(2025,1,31,23),datetime(2025,1,31,18)),
                                       (datetime(2025,2,1,0),datetime(2025,1,31,19)),
                                       (datetime(2025,2,1,5),datetime(2025,2,1,0))]):
            rows.extend([(1,utc,local,i*10),(2,utc,local,7),(3,utc,local,4)])
        con.executemany('INSERT INTO training VALUES (?,?,?,?)',rows)
        result=expanded_tables(con,{'neighbours':{'1':[2],'2':[1],'3':[]}},'America/New_York')
    monthly=result['monthly']
    assert [r['observed_hours'] for r in monthly]==[2,1]
    assert [r['mean_pickups_per_hour'] for r in monthly]==[16,31]
    assert all(r['partial_month'] for r in monthly)
    assert [r['expected_calendar_hours'] for r in monthly]==[744,672]
    assert result['isolates'][0]['zone_id']==3
    assert len(result['pair_correlations'])==3
    assert sum(r['adjacent'] for r in result['pair_correlations'])==1
    assert all(r['same_hour_correlation'] is None for r in result['pair_correlations'])
    # Only the first two timestamps are consecutive: gap must not act like previous row.
    assert [r['aligned_hours'] for r in result['lagged_neighbour_correlations']]==[1,1]
    assert all(r['lagged_neighbour_correlation'] is None for r in result['lagged_neighbour_correlations'])


def test_h_minus_one_neighbour_direction_is_correct():
    values=[8,1,6,2,7,3,9,4,5]
    with duckdb.connect() as con:
        con.execute('CREATE TABLE training(zone_id INTEGER,pickup_hour_utc TIMESTAMP,pickup_hour_local TIMESTAMP,pickup_count BIGINT)')
        rows=[]
        for i, value in enumerate(values):
            hour=datetime(2025,1,1)+timedelta(hours=i)
            rows.extend([(1,hour,hour,values[i-1] if i else 0),(2,hour,hour,value)])
        con.executemany('INSERT INTO training VALUES (?,?,?,?)',rows)
        result=expanded_tables(con,{'neighbours':{'1':[2],'2':[1]}},'America/New_York')
    row=result['lagged_neighbour_correlations'][0]
    assert row['aligned_hours']==8
    assert row['lagged_neighbour_correlation']==pytest.approx(1)


def test_training_only_publication_provenance_and_refuse_overwrite(tmp_path,monkeypatch):
    config=eda_project(tmp_path)
    # Use an explicitly isolated synthetic experiment; no real sources are read.
    protected=config.with_name('protected.toml')
    protected.write_text('[storage]\nraw="../protected/raw"\nprocessed="../protected/processed"\nreports="../protected/reports"\nartifacts="../protected/artifacts"\n')
    config.write_text('[experiment]\nid="synthetic"\nprotected_configs=["protected.toml"]\n'+config.read_text().replace('[storage]','[storage]\nraw="../data/raw"')+'\n[modelling]\nboundary_file="../data/raw/fixture.geojson"\nboundary_url="https://example.invalid/fixture"\n')
    boundary=tmp_path/'data/raw/fixture.geojson'
    boundary.parent.mkdir(parents=True)
    boundary.write_text('synthetic geometry placeholder; mocked shape parsing')
    boundary.with_suffix('.geojson.acquired-at.txt').write_text('2026-12-17T00:00:00Z')
    from streamcast.ingestion import sha256
    monkeypatch.setattr('streamcast.expanded_eda.build_adjacency', lambda path,zones,url:{'neighbours':{'1':[2],'2':[1]},'source_sha256':sha256(path)})
    denied=[]
    for path in (tmp_path/'data/processed').glob('*.parquet'):
        if path.name!='train.parquet':
            denied.append(path.name)
            path.write_bytes(b'held-out access is forbidden')
    real_open=Path.open
    def guard(path,*args,**kwargs):
        if path.name in denied:raise AssertionError(f'Non-training source accessed: {path}')
        return real_open(path,*args,**kwargs)
    monkeypatch.setattr(Path,'open',guard)
    result=run_expanded_eda(config)
    directory=Path(result['directory'])
    manifest=json.loads((directory/'manifest.json').read_text())
    assert all(sha256(directory/i['file'])==i['sha256'] for i in manifest['files'])
    assert len(list(directory.glob('*.png')))==2
    with pytest.raises(ValueError,match='already exists'):
        run_expanded_eda(config)

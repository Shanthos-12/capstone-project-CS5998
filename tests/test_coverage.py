"""Synthetic source-coverage and schema-change auditing without downloads."""

import json

import duckdb
import pytest

from streamcast.coverage import assess_coverage
from streamcast.ingestion import sha256
from test_preprocessing import make_project, stamp_manifest


def test_missing_month_is_recorded_and_blocks_strict_rebuild(tmp_path):
    config=make_project(tmp_path)
    source=tmp_path/'data/raw/yellow_tripdata_2025-01.parquet'
    digest=sha256(source)
    config.write_text(config.read_text().replace('months = ["2025-01"]','months = ["2025-01", "2025-02"]'))
    report=assess_coverage(config)
    assert not report['complete']
    assert report['months'][0]['status']=='verified'
    assert report['months'][1]['status']=='unavailable_or_invalid'
    with pytest.raises(ValueError,match='missing/invalid'):
        assess_coverage(config,strict=True)
    assert sha256(source)==digest
    assert not (tmp_path/'data/processed').exists()
    assert (tmp_path/'docs/reports/coverage-report.json').exists()


def test_optional_column_differences_are_reported_from_actual_schema(tmp_path):
    config=make_project(tmp_path,months=('2025-01','2025-02'))
    path=tmp_path/'data/raw/yellow_tripdata_2025-02.parquet'
    staged=path.with_suffix('.tmp.parquet')
    with duckdb.connect() as con:
        con.read_parquet(str(path)).create_view('source')
        con.sql('SELECT * EXCLUDE(fare_amount), 1::INTEGER AS synthetic_added FROM source').write_parquet(str(staged))
    staged.replace(path)
    stamp_manifest(path,'https://example.invalid/yellow_tripdata_2025-02.parquet','trips')
    report=assess_coverage(config,strict=True)
    assert report['complete']
    assert report['months'][1]['schema_differences']=={'added':['synthetic_added'],'removed':['fare_amount'],'type_changes':{}}
    assert json.loads((tmp_path/'docs/reports/inspection-2025-02.json').read_text())['row_count']==672

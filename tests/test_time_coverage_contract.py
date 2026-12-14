"""Synthetic autumn sources: no real taxi outcomes or downloads used."""

from datetime import datetime
import json

import duckdb
import pytest

from streamcast.coverage import assess_coverage
from streamcast.features import generate_features
from streamcast.ingestion import sha256
from streamcast.preprocessing import month_hours, preprocess
from streamcast.splitting import prepare_splits, split_intervals
from streamcast.time_contract import quarantined_hours
from test_preprocessing import make_project


FIXED = {"method": "chronological_boundaries", "train_start_utc": "2025-11-01T04:00:00Z",
         "validation_start_utc": "2025-11-10T05:00:00Z", "test_start_utc": "2025-11-20T05:00:00Z",
         "test_end_utc": "2025-12-01T05:00:00Z"}


def autumn_project(tmp_path, skip_hour=None):
    config = make_project(tmp_path, months=("2025-11",), ambiguous_policy="quarantine_hours", skip_hour=skip_hour,
                          events={"2025-11": [("2025-11-02 01:15:00", None, 1, 1, 1, 10),
                                              ("2025-11-02 02:15:00", None, 1, 1, 1, 10)]})
    config.write_text(config.read_text().replace('count = 20', 'count = 2').replace(
        'selection = "training_pickup_volume"', 'selection = "training_pickup_volume"\nselection_tie_break = "location_id_ascending"')
        + '\n[splits]\n' + '\n'.join(f'{k} = "{v}"' for k, v in FIXED.items())
        + '\n[features]\nlags_hours = [1,2,24,168]\nrolling_windows_hours = [3,6,24]\nrolling_shift_hours = 1\ncoverage_history_policy = "require_contiguous_lookback"\n')
    return config


def test_fall_calendar_retains_both_unknown_utc_folds_without_guessing():
    hours = month_hours("2025-11", "America/New_York", "quarantine_hours")[2]
    assert len(hours) == 721
    quarantined = quarantined_hours(hours)
    assert [q["pickup_hour_utc"] for q in quarantined] == ["2025-11-02T05:00:00Z", "2025-11-02T06:00:00Z"]
    assert [q["utc_offset_minutes"] for q in quarantined] == [-240, -300]
    assert len({h[0] for h in hours}) == 721
    with pytest.raises(ValueError, match="ambiguous repeated"):
        month_hours("2025-11", "America/New_York")


def test_quarantine_flows_through_preprocessing_splits_and_history_eligibility(tmp_path):
    config = autumn_project(tmp_path)
    source = tmp_path / 'data/raw/yellow_tripdata_2025-11.parquet'
    digest = sha256(source)
    assert assess_coverage(config)["complete"]
    month = preprocess(config)["months"][0]
    assert month["raw_rows"] == 723  # 721 fixture city rows + 2 target-zone events.
    assert month["retained_pickups"] == 1
    assert month["reason_counts_overlapping"]["pickup_ambiguous_local_time"] == 3
    assert month["reason_counts_overlapping"]["pickup_nonexistent_local_time"] == 0
    assert month["coverage"]["expected_real_hours"] == 721
    assert month["coverage"]["observed_raw_hours"] == 719
    assert month["hourly"]["unavailable_count_rows"] == 4
    assert all(month["checks"].values())
    split = prepare_splits(config)
    assert [s["hours"] for s in split["splits"]] == [217, 240, 264]
    features = generate_features(config)
    assert features["splits"][0]["unavailable_target_rows"] == 4
    with duckdb.connect() as con:
        con.read_parquet(str(tmp_path/'data/processed/features-all.parquet')).create_view('f')
        assert con.sql("SELECT COUNT(*) FROM f WHERE coverage_status='ambiguous_local_time' AND pickup_count IS NULL AND NOT feature_ready").fetchall()[0][0] == 4
        assert con.sql("SELECT COUNT(*) FROM f WHERE coverage_status='covered' AND pickup_count IS NULL").fetchall()[0][0] == 0
        # Both folds remain unknown, including their entire longest-lookback influence.
        assert con.sql("SELECT COUNT(*) FROM f WHERE pickup_hour_utc BETWEEN TIMESTAMP '2025-11-02 05:00:00' AND TIMESTAMP '2025-11-09 06:00:00' AND feature_ready").fetchall()[0][0] == 0
        assert con.sql("SELECT COUNT(*) FROM f WHERE pickup_hour_utc=TIMESTAMP '2025-11-09 07:00:00' AND feature_ready").fetchall()[0][0] == 2
        assert con.sql("SELECT SUM(pickup_count) FROM f").fetchall()[0][0] == 1
    assert sha256(source) == digest


def test_quarantine_does_not_excuse_a_missing_ordinary_source_hour(tmp_path):
    config = autumn_project(tmp_path, skip_hour=datetime(2025,11,15,12))
    with pytest.raises(ValueError, match="source coverage: 1 real hours"):
        preprocess(config)
    assert not list((tmp_path/'data/processed').glob('*.parquet'))
    assert not (tmp_path/'docs/reports/preprocessing-report.json').exists()


@pytest.mark.parametrize('key,value', [
    ('train_start_utc', '2025-11-01T05:00:00Z'),
    ('test_end_utc', '2025-12-01T04:00:00Z'),
    ('validation_start_utc', '2025-11-10T00:00:00'),
    ('validation_start_utc', '2025-11-10T00:00:00-05:00'),
    ('validation_start_utc', '2025-11-10T05:30:00Z'),
    ('test_start_utc', '2025-11-09T05:00:00Z'),
])
def test_fixed_split_rejects_shifted_incomplete_or_ambiguous_boundaries(key, value):
    hours = [h[0] for h in month_hours('2025-11','America/New_York','quarantine_hours')[2]]
    with pytest.raises(ValueError):
        split_intervals(hours, {**FIXED, key:value}, 'America/New_York')


def test_saved_quarantine_manifest_cannot_be_silently_changed(tmp_path):
    config = autumn_project(tmp_path)
    preprocess(config)
    path = tmp_path/'docs/reports/preprocessing-report.json'
    report = json.loads(path.read_text())
    report['months'][0]['coverage']['quarantined_hours'] = []
    path.write_text(json.dumps(report))
    with pytest.raises(ValueError, match='Unconfirmed source-hour coverage'):
        prepare_splits(config)


def test_unknown_count_cannot_be_relabelled_as_observed_zero(tmp_path):
    config = autumn_project(tmp_path)
    preprocess(config)
    path = tmp_path/'data/processed/hourly-demand-2025-11.parquet'
    replacement = path.with_suffix('.tmp.parquet')
    with duckdb.connect() as con:
        con.read_parquet(str(path)).create_view('source')
        con.sql("SELECT * REPLACE(COALESCE(pickup_count,0) AS pickup_count, 'covered' AS coverage_status) FROM source").write_parquet(str(replacement))
    replacement.replace(path)
    report_path = tmp_path/'docs/reports/preprocessing-report.json'
    report = json.loads(report_path.read_text())
    item = next(i for i in report['outputs'] if i['file']==path.name)
    item.update(sha256=sha256(path), size_bytes=path.stat().st_size)
    report_path.write_text(json.dumps(report))
    with pytest.raises(ValueError, match='coverage flags'):
        prepare_splits(config)

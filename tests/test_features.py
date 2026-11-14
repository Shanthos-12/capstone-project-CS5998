"""Synthetic feature alignment, zone isolation and H-or-later leakage checks."""

from datetime import datetime, timedelta, timezone
import json
from zoneinfo import ZoneInfo

import duckdb
import pytest

from streamcast.features import add_feature_view, feature_settings, generate_features
from streamcast.ingestion import sha256
from streamcast.splitting import prepare_splits
from test_splitting import make_hourly_project


LAGS, WINDOWS = [1, 2, 24, 168], [3, 6, 24]


def observations(con, start=datetime(2025, 1, 1, 5), hours=200):
    con.execute("CREATE TABLE observations(zone_id INTEGER,pickup_hour_utc TIMESTAMP,pickup_hour_local TIMESTAMP,pickup_count BIGINT)")
    zone = ZoneInfo("America/New_York")
    rows = []
    for index in range(hours):
        utc = start + timedelta(hours=index)
        local = utc.replace(tzinfo=timezone.utc).astimezone(zone).replace(tzinfo=None)
        rows += [(1, utc, local, index), (2, utc, local, 1000+index)]
    con.executemany("INSERT INTO observations VALUES (?,?,?,?)", rows)


def test_exact_lags_shifted_rolling_and_zone_isolation():
    with duckdb.connect() as con:
        observations(con)
        add_feature_view(con, LAGS, WINDOWS)
        result = con.sql("""SELECT zone_id,lag_1h,lag_2h,lag_24h,lag_168h,rolling_mean_3h,rolling_mean_6h,rolling_mean_24h
            FROM forecast_features WHERE pickup_hour_utc=TIMESTAMP '2025-01-08 07:00:00' ORDER BY zone_id""").fetchall()
        assert result == [(1,169,168,146,2,168.0,166.5,157.5), (2,1169,1168,1146,1002,1168.0,1166.5,1157.5)]


def test_changing_H_and_all_future_demand_cannot_change_features_at_H():
    with duckdb.connect() as con:
        observations(con)
        names = add_feature_view(con, LAGS, WINDOWS)
        query = f"SELECT {','.join(names)},feature_ready FROM forecast_features WHERE pickup_hour_utc=TIMESTAMP '2025-01-08 07:00:00' ORDER BY zone_id"
        before = con.sql(query).fetchall()
        con.execute("UPDATE observations SET pickup_count=pickup_count+50000 WHERE pickup_hour_utc>=TIMESTAMP '2025-01-08 07:00:00'").fetchall()
        add_feature_view(con, LAGS, WINDOWS)
        assert con.sql(query).fetchall() == before


def test_gap_is_missing_history_not_previous_row_or_zero():
    with duckdb.connect() as con:
        observations(con)
        con.execute("DELETE FROM observations WHERE zone_id=1 AND pickup_hour_utc=TIMESTAMP '2025-01-08 06:00:00'").fetchall()
        add_feature_view(con, LAGS, WINDOWS)
        assert con.sql("SELECT zone_id,lag_1h,lag_2h,rolling_mean_3h,feature_ready FROM forecast_features WHERE pickup_hour_utc=TIMESTAMP '2025-01-08 07:00:00' ORDER BY zone_id").fetchall() == [
            (1,None,168,None,False), (2,1169,1168,1168.0,True),
        ]


def test_warmup_nulls_remain_and_observed_zero_history_is_valid():
    with duckdb.connect() as con:
        observations(con)
        add_feature_view(con, LAGS, WINDOWS)
        assert con.sql("SELECT COUNT(*) FROM forecast_features WHERE NOT feature_ready").fetchall()[0][0] == 336
        assert con.sql("SELECT lag_1h FROM forecast_features WHERE zone_id=1 ORDER BY pickup_hour_utc LIMIT 1").fetchall()[0][0] is None
        assert con.sql("SELECT lag_168h,feature_ready FROM forecast_features WHERE zone_id=1 AND pickup_hour_utc=TIMESTAMP '2025-01-08 05:00:00'").fetchall() == [(0,True)]


def test_spring_forward_features_use_elapsed_utc_not_wall_clock_rows():
    with duckdb.connect() as con:
        observations(con, start=datetime(2025,3,8), hours=80)
        add_feature_view(con, [1,24], [3])
        result = con.sql("SELECT hour_of_day,day_of_week,is_weekend,lag_1h,lag_24h,rolling_mean_3h FROM forecast_features WHERE zone_id=1 AND pickup_hour_utc=TIMESTAMP '2025-03-09 07:00:00'").fetchall()
        assert result == [(3,6,True,30,7,29.0)]
        assert con.sql("SELECT pickup_hour_local FROM observations WHERE zone_id=1 AND pickup_hour_utc=TIMESTAMP '2025-03-08 07:00:00'").fetchall()[0][0] == datetime(2025,3,8,2)


@pytest.mark.parametrize("change", ["duplicate", "fractional_hour"])
def test_bad_hour_keys_fail(change):
    with duckdb.connect() as con:
        observations(con)
        if change == "duplicate":
            con.execute("INSERT INTO observations SELECT * FROM observations LIMIT 1").fetchall()
        else:
            con.execute("UPDATE observations SET pickup_hour_utc=pickup_hour_utc+INTERVAL '30 minutes' WHERE zone_id=1").fetchall()
        with pytest.raises(ValueError, match="whole-hour"):
            add_feature_view(con,LAGS,WINDOWS)


def feature_project(tmp_path):
    config = make_hourly_project(tmp_path)
    prepare_splits(config)
    with config.open('a') as handle:
        handle.write('''\n[features]\nlags_hours=[1,2,24,168]\nrolling_windows_hours=[3,6,24]\nrolling_shift_hours=1\n''')
    return config


def test_feature_split_counts_boundaries_prior_validation_history_and_repeatability(tmp_path):
    config = feature_project(tmp_path)
    report = generate_features(config)
    assert [(r["all_rows"],r["eligible_rows"],r["missing_history_rows"]) for r in report["splits"]] == [(1040,704,336),(224,224,0),(224,224,0)]
    with duckdb.connect() as con:
        con.read_parquet(str(tmp_path/'data/processed/features-all.parquet')).create_view('f')
        assert con.sql('SELECT COUNT(*) FROM f').fetchall()[0][0] == 1488
        assert con.sql("SELECT lag_1h,lag_168h FROM f WHERE zone_id=1 AND split='validation' ORDER BY hour_start LIMIT 1").fetchall() == [(2,2)]
        assert con.sql("SELECT MIN(hour_start) FROM f WHERE split='validation'").fetchall()[0][0] == datetime(2025,1,22,21)
    again = generate_features(config)
    assert report['outputs'] == again['outputs']
    assert report['categorical_features'] == ['zone_id']


def test_corrupt_feature_input_does_not_replace_existing_outputs(tmp_path):
    config = feature_project(tmp_path)
    report = generate_features(config)
    source = tmp_path/'data/processed/modeling-hourly.parquet'
    data = bytearray(source.read_bytes()); data[20] ^= 1; source.write_bytes(data)
    with pytest.raises(ValueError,match='integrity check failed'):
        generate_features(config)
    assert all(sha256(tmp_path/'data/processed'/item['file']) == item['sha256'] for item in report['outputs'])


@pytest.mark.parametrize('settings', [
    {'lags_hours':[0], 'rolling_windows_hours':[3], 'rolling_shift_hours':1},
    {'lags_hours':[1,1], 'rolling_windows_hours':[3], 'rolling_shift_hours':1},
    {'lags_hours':[1], 'rolling_windows_hours':[3], 'rolling_shift_hours':0},
])
def test_invalid_feature_definitions_are_rejected(settings):
    with pytest.raises(ValueError):
        feature_settings({'features':settings})

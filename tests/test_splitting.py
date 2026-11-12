"""Synthetic hourly fixtures prove chronological isolation and selection leakage prevention."""

from datetime import datetime, timedelta
import json

import duckdb
import pytest

from streamcast.ingestion import sha256, write_json
from streamcast.preprocessing import month_hours
from streamcast.splitting import prepare_splits, split_intervals


SETTINGS = {
    "method": "chronological_whole_hours", "rounding": "cumulative_floor",
    "train_fraction": 0.70, "validation_fraction": 0.15, "test_fraction": 0.15,
}


def make_hourly_project(tmp_path, months=("2025-01",), zone_count=2):
    """Zone 3 has enormous held-out demand but less training demand."""
    processed = tmp_path / "data/processed"
    processed.mkdir(parents=True)
    reports = tmp_path / "docs/reports"
    reports.mkdir(parents=True)
    config = tmp_path / "configs/pilot.toml"
    config.parent.mkdir()
    config.write_text(f"""
[data]
months = {json.dumps(list(months))}
timezone = "America/New_York"
[storage]
processed = "../data/processed"
reports = "../docs/reports"
[zones]
borough = "Manhattan"
count = {zone_count}
selection = "training_pickup_volume"
selection_tie_break = "location_id_ascending"
[splits]
method = "chronological_whole_hours"
rounding = "cumulative_floor"
train_fraction = 0.70
validation_fraction = 0.15
test_fraction = 0.15
""")
    source_report = {"scope_borough": "Manhattan", "timezone": "America/New_York", "months": [], "outputs": []}
    for month in months:
        _, _, hours = month_hours(month, "America/New_York")
        path = processed / f"hourly-demand-{month}.parquet"
        with duckdb.connect() as con:
            con.execute("""CREATE TABLE synthetic (
                zone_id INTEGER, borough VARCHAR, zone VARCHAR,
                pickup_hour_utc TIMESTAMP, pickup_hour_local TIMESTAMP,
                utc_offset_minutes SMALLINT, pickup_count BIGINT
            )""")
            rows = []
            for index, (utc, local, offset) in enumerate(hours):
                for zone_id in [3, 2, 1]:
                    count = (2 if zone_id in [1, 2] else 1) if index < 520 else (100_000 if zone_id == 3 else 2)
                    if zone_id == 2 and index == 600:
                        count = 0
                    rows.append((zone_id, "Manhattan", f"Synthetic zone {zone_id}", utc, local, offset, count))
            con.executemany("INSERT INTO synthetic VALUES (?, ?, ?, ?, ?, ?, ?)", rows)
            con.sql("SELECT * FROM synthetic").write_parquet(str(path))
        source_report["months"].append({
            "month": month, "checks": {"synthetic_fixture_complete": True},
            "coverage": {"manifest_verified": True, "source_rows_reconciled": True,
                         "expected_real_hours": len(hours), "observed_raw_hours": len(hours)},
            "hourly": {"zone_ids": [1, 2, 3], "zones": 3},
        })
        source_report["outputs"].append({"file": path.name, "size_bytes": path.stat().st_size, "sha256": sha256(path)})
    write_json(reports / "preprocessing-report.json", source_report)
    return config


def rewrite_hourly(tmp_path, expression):
    """A separately verified synthetic preprocessing run, not real-file edits."""
    path = tmp_path / "data/processed/hourly-demand-2025-01.parquet"
    staged = path.with_suffix(".tmp.parquet")
    with duckdb.connect() as con:
        con.read_parquet(str(path)).create_view("source")
        con.sql(expression).write_parquet(str(staged))
    staged.replace(path)
    report_path = tmp_path / "docs/reports/preprocessing-report.json"
    report = json.loads(report_path.read_text())
    report["outputs"][0].update(size_bytes=path.stat().st_size, sha256=sha256(path))
    write_json(report_path, report)


def test_rounding_and_local_utc_boundaries_are_exact():
    hours = [row[0] for row in month_hours("2025-01", "America/New_York")[2]]
    result = split_intervals(hours, SETTINGS, "America/New_York")
    assert [item["hours"] for item in result] == [520, 112, 112]
    assert result[0]["end_utc_exclusive"] == "2025-01-22T21:00:00+00:00"
    assert result[0]["end_local_exclusive"] == "2025-01-22T16:00:00-05:00"
    assert result[1]["start_utc_inclusive"] == result[0]["end_utc_exclusive"]
    assert result[1]["end_local_exclusive"] == "2025-01-27T08:00:00-05:00"
    assert result[2]["start_local_inclusive"] == result[1]["end_local_exclusive"]
    assert result[2]["end_local_exclusive"] == "2025-02-01T00:00:00-05:00"


def test_selected_zone_grid_partition_ties_and_reproducibility(tmp_path):
    config = make_hourly_project(tmp_path)
    report = prepare_splits(config)
    assert report["selected_zone_ids_in_training_rank_order"] == [1, 2]
    assert report["total_selected_rows"] == 1488
    assert [split["rows"] for split in report["splits"]] == [1040, 224, 224]
    assert all(report["checks"].values())
    zones = json.loads((tmp_path / "docs/reports/selected-zones.json").read_text())
    assert [item["training_pickups"] for item in zones["zones"]] == [1040, 1040]
    with duckdb.connect() as con:
        con.read_parquet(str(tmp_path / "data/processed/modeling-hourly.parquet")).create_view("selected")
        assert con.sql("SELECT COUNT(*) FROM (SELECT pickup_hour_utc FROM selected GROUP BY 1 HAVING COUNT(*) <> 2 OR COUNT(DISTINCT split) <> 1)").fetchall()[0][0] == 0
        assert con.sql("SELECT COUNT(*) FROM selected WHERE pickup_count=0").fetchall()[0][0] == 1
        assert con.sql("SELECT split, MIN(pickup_hour_utc), MAX(pickup_hour_utc) FROM selected GROUP BY 1 ORDER BY MIN(pickup_hour_utc)").fetchall() == [
            ("train", datetime(2025, 1, 1, 5), datetime(2025, 1, 22, 20)),
            ("validation", datetime(2025, 1, 22, 21), datetime(2025, 1, 27, 12)),
            ("test", datetime(2025, 1, 27, 13), datetime(2025, 2, 1, 4)),
        ]
    again = prepare_splits(config)
    assert report["outputs"] == again["outputs"]
    assert report["zone_selection_file"] == again["zone_selection_file"]


def test_arbitrarily_changed_validation_and_test_cannot_change_selection(tmp_path):
    config = make_hourly_project(tmp_path)
    before = prepare_splits(config)
    training_hash = sha256(tmp_path / "data/processed/train.parquet")
    zones_before = json.loads((tmp_path / "docs/reports/selected-zones.json").read_text())["zones"]
    rewrite_hourly(tmp_path, """
        SELECT * REPLACE (
            CASE WHEN pickup_hour_utc >= TIMESTAMP '2025-01-22 21:00:00'
                 THEN CASE WHEN zone_id=3 THEN 999999999 ELSE 0 END
                 ELSE pickup_count END AS pickup_count) FROM source
    """)
    after = prepare_splits(config)
    assert before["splits"] == after["splits"]
    assert after["selected_zone_ids_in_training_rank_order"] == [1, 2]
    assert json.loads((tmp_path / "docs/reports/selected-zones.json").read_text())["zones"] == zones_before
    assert sha256(tmp_path / "data/processed/train.parquet") == training_hash


def test_training_changes_do_change_selection(tmp_path):
    config = make_hourly_project(tmp_path)
    rewrite_hourly(tmp_path, """
        SELECT * REPLACE (
            CASE WHEN pickup_hour_utc < TIMESTAMP '2025-01-22 21:00:00' AND zone_id=3
                 THEN 100 ELSE pickup_count END AS pickup_count) FROM source
    """)
    assert prepare_splits(config)["selected_zone_ids_in_training_rank_order"] == [3, 1]


@pytest.mark.parametrize("settings", [
    {**SETTINGS, "train_fraction": .8},
    {**SETTINGS, "validation_fraction": -.1},
    {**SETTINGS, "train_fraction": float("nan")},
    {**SETTINGS, "train_fraction": "invalid"},
    {**SETTINGS, "method": "random_rows"},
    {**SETTINGS, "rounding": "unknown"},
])
def test_invalid_split_settings_fail(settings):
    with pytest.raises(ValueError):
        split_intervals([datetime(2025, 1, 1) + timedelta(hours=i) for i in range(20)], settings, "America/New_York")


def test_too_short_period_or_too_many_requested_zones_fail(tmp_path):
    with pytest.raises(ValueError, match="at least one whole hour"):
        split_intervals([datetime(2025, 1, 1) + timedelta(hours=i) for i in range(3)], SETTINGS, "America/New_York")
    config = make_hourly_project(tmp_path, zone_count=4)
    with pytest.raises(ValueError, match="only 3 training candidates"):
        prepare_splits(config)
    assert not (tmp_path / "data/processed/train.parquet").exists()
    assert not (tmp_path / "docs/reports/selected-zones.json").exists()


def test_source_corruption_fails_and_preserves_previous_split_outputs(tmp_path):
    config = make_hourly_project(tmp_path)
    report = prepare_splits(config)
    path = tmp_path / "data/processed/hourly-demand-2025-01.parquet"
    data = bytearray(path.read_bytes())
    data[20] ^= 1
    path.write_bytes(data)
    with pytest.raises(ValueError, match="integrity check failed"):
        prepare_splits(config)
    assert all(sha256(tmp_path / "data/processed" / item["file"]) == item["sha256"] for item in report["outputs"])


@pytest.mark.parametrize("expression", [
    "SELECT * FROM source WHERE NOT(zone_id=2 AND pickup_hour_utc=TIMESTAMP '2025-01-10 10:00:00')",
    "SELECT * REPLACE (pickup_hour_local + INTERVAL '1 hour' AS pickup_hour_local) FROM source",
    "SELECT * REPLACE (-1::BIGINT AS pickup_count) FROM source",
])
def test_invalid_grids_fail_even_with_a_matching_hash(tmp_path, expression):
    config = make_hourly_project(tmp_path)
    rewrite_hourly(tmp_path, expression)
    with pytest.raises(ValueError, match="Hourly grid"):
        prepare_splits(config)
    assert not (tmp_path / "data/processed/modeling-hourly.parquet").exists()


def test_missing_source_month_is_not_compressed_into_adjacent_rows(tmp_path):
    config = make_hourly_project(tmp_path, months=("2025-01", "2025-03"))
    with pytest.raises(ValueError, match="continuous, ordered UTC timeline"):
        prepare_splits(config)
    assert not (tmp_path / "data/processed/train.parquet").exists()

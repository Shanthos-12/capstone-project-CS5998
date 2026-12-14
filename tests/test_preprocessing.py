"""Synthetic monthly source files only. No external downloads are performed."""

from datetime import datetime, timedelta
import json
from pathlib import Path

import duckdb
import pytest

from streamcast.ingestion import sha256, validate_file, write_json
from streamcast.preprocessing import month_hours, preprocess


LOOKUP = (
    "LocationID,Borough,Zone,service_zone\n"
    "1,Manhattan,Synthetic A,Yellow Zone\n"
    "2,Manhattan,Synthetic B,Yellow Zone\n"
    "4,Queens,Synthetic other borough,Boro Zone\n"
    "264,Unknown,N/A,N/A\n"
    "265,N/A,Outside of NYC,N/A\n"
)


def stamp_manifest(path: Path, url: str, kind: str) -> None:
    write_json(path.with_name(path.name + ".manifest.json"), {
        "source_url": url, "size_bytes": path.stat().st_size, "sha256": sha256(path),
        "http_status": 200, "validation": validate_file(path, kind),
        "fixture": "Synthetic test file; never downloaded from the example URL",
    })


def make_project(tmp_path, months=("2025-01",), events=None, skip_hour=None, ambiguous_policy="fail_month"):
    root = tmp_path
    raw = root / "data/raw"
    raw.mkdir(parents=True)
    lookup = raw / "taxi_zone_lookup.csv"
    lookup.write_text(LOOKUP)
    stamp_manifest(lookup, "https://example.invalid/lookup.csv", "lookup")
    config_path = root / "configs/pilot.toml"
    config_path.parent.mkdir()
    config_path.write_text(f"""
[data]
months = {json.dumps(list(months))}
timezone = "America/New_York"
timestamp_policy = "naive_local_new_york"
nonexistent_time_policy = "reject"
ambiguous_time_policy = "{ambiguous_policy}"
[sources]
zone_lookup_url = "https://example.invalid/lookup.csv"
trip_url_template = "https://example.invalid/yellow_tripdata_{{month}}.parquet"
[storage]
raw = "../data/raw"
processed = "../data/processed"
reports = "../docs/reports"
[zones]
borough = "Manhattan"
count = 20
selection = "training_pickup_volume"
""")
    for month in months:
        _, _, hours = month_hours(month, "America/New_York", ambiguous_policy)
        path = raw / f"yellow_tripdata_{month}.parquet"
        with duckdb.connect() as con:
            con.execute("""CREATE TABLE synthetic (
                tpep_pickup_datetime TIMESTAMP, tpep_dropoff_datetime TIMESTAMP,
                PULocationID INTEGER, DOLocationID INTEGER,
                passenger_count INTEGER, fare_amount DOUBLE
            )""")
            # One pickup across the full city for each real hour confirms source-hour
            # presence. All are outside Manhattan, so zero filling is not inferred
            # from whether the target zones themselves had observations.
            rows = [(local, local + timedelta(minutes=5), 4, 4, 1, 5.0)
                    for _, local, _ in hours if local != skip_hour]
            rows.extend((events or {}).get(month, []))
            con.executemany("INSERT INTO synthetic VALUES (?, ?, ?, ?, ?, ?)", rows)
            con.sql("SELECT * FROM synthetic").write_parquet(str(path))
        stamp_manifest(path, f"https://example.invalid/yellow_tripdata_{month}.parquet", "trips")
    return config_path


def test_month_grid_counts_duplicate_preservation_and_rejection_accounting(tmp_path):
    events = {"2025-01": [
        # Five retained pickups: duplicates, nullable ancillary data, negative fare,
        # invalid/equal/missing dropoffs, and a pickup at the last microsecond.
        ("2025-01-01 00:00:00", "2024-12-31 23:59:00", 1, 999, None, -10),
        ("2025-01-01 00:00:00", "2024-12-31 23:59:00", 1, 999, None, -10),
        ("2025-01-01 01:30:00", "2025-01-01 01:30:00", 2, None, None, None),
        ("2025-01-01 02:15:00", None, 2, 265, None, None),
        ("2025-01-31 23:59:59.999999", "2025-02-01 00:10:00", 1, 1, 1, 10),
        # Ten rejected rows, including overlapping reasons.
        ("2024-12-31 23:59:59", None, 1, 1, 1, 10),
        ("2025-02-01 00:00:00", None, 1, 1, 1, 10),
        (None, None, None, 1, None, None),
        ("infinity", None, 999, 1, 1, 10),
        ("2025-01-01 03:00:00", None, 264, 1, 1, 10),
        ("2025-01-01 03:00:00", None, 265, 1, 1, 10),
        ("2025-01-01 04:00:00", None, 999, 1, 1, 10),
        ("2025-01-01 05:00:00", None, None, 1, 1, 10),
        ("2024-12-31 22:00:00", None, 999, 1, 1, 10),
        ("2025-01-01 06:00:00", None, 4, 1, 1, 10),
    ]}
    config_path = make_project(tmp_path, events=events)
    raw = tmp_path / "data/raw/yellow_tripdata_2025-01.parquet"
    original = sha256(raw)
    report = preprocess(config_path)
    month = report["months"][0]
    assert month["raw_rows"] == 759
    assert month["retained_pickups"] == 5
    assert month["excluded_rows"] == 754
    assert month["invalid_rows_unique"] == 7
    assert month["scope_only_exclusions_unique"] == 747
    assert month["reason_counts_overlapping"] == {
        "pickup_timestamp_missing": 1, "pickup_timestamp_nonfinite": 1,
        "pickup_outside_month": 3, "pickup_nonexistent_local_time": 0,
        "pickup_zone_missing": 2, "pickup_zone_not_in_lookup": 3,
        "pickup_zone_nongeographic": 2, "pickup_outside_target_borough": 745,
        "pickup_ambiguous_local_time": 0,
    }
    assert sum(month["reason_counts_overlapping"].values()) > month["excluded_rows"]
    assert all(month["checks"].values())
    assert month["diagnostics_not_used_for_rejection"]["retained_rows"] == {
        "dropoff_before_pickup": 2, "dropoff_equals_pickup": 1, "dropoff_missing_or_nonfinite": 1,
        "dropoff_zone_unusable": 4,
    }
    assert month["coverage"]["expected_real_hours"] == 744
    assert month["hourly"]["rows"] == 1488
    assert month["hourly"]["zero_count_rows"] == 1484
    hourly = tmp_path / "data/processed/hourly-demand-2025-01.parquet"
    with duckdb.connect() as con:
        con.read_parquet(str(hourly)).create_view("hourly")
        assert con.sql("SELECT pickup_hour_utc, pickup_hour_local, utc_offset_minutes, pickup_count FROM hourly WHERE zone_id=1 ORDER BY pickup_hour_utc LIMIT 1").fetchall() == [
            (datetime(2025, 1, 1, 5), datetime(2025, 1, 1), -300, 2),
        ]
        assert con.sql("SELECT MAX(pickup_hour_local) FROM hourly").fetchall()[0][0] == datetime(2025, 1, 31, 23)
        con.read_parquet(str(tmp_path / "data/processed/validated-pickups-2025-01.parquet")).create_view("accepted")
        assert con.sql("SELECT COUNT(DISTINCT source_row_number) FROM accepted").fetchall()[0][0] == 5
    assert sha256(raw) == original
    again = preprocess(config_path)
    assert report["outputs"] == again["outputs"]  # Deterministic Parquet bytes.


def test_missing_configured_month_cannot_become_zero_demand(tmp_path):
    config = make_project(tmp_path)
    config.write_text(config.read_text().replace('months = ["2025-01"]', 'months = ["2025-01", "2025-02"]'))
    with pytest.raises(ValueError, match="Missing local source or manifest"):
        preprocess(config)
    assert not (tmp_path / "data/processed").exists()
    assert not (tmp_path / "docs/reports/preprocessing-report.json").exists()


@pytest.mark.parametrize("change", ["missing_manifest", "same_size_corruption"])
def test_unverified_source_preserves_existing_outputs(tmp_path, change):
    config = make_project(tmp_path)
    report = preprocess(config)
    raw = tmp_path / "data/raw/yellow_tripdata_2025-01.parquet"
    if change == "missing_manifest":
        raw.with_name(raw.name + ".manifest.json").unlink()
    else:
        data = bytearray(raw.read_bytes())
        data[20] ^= 1
        raw.write_bytes(data)
    with pytest.raises(ValueError, match="Missing local source|integrity/provenance"):
        preprocess(config)
    assert all(sha256(tmp_path / "data/processed" / item["file"]) == item["sha256"] for item in report["outputs"])


def test_gap_in_global_source_hours_stops_zero_filling(tmp_path):
    config = make_project(tmp_path, skip_hour=datetime(2025, 1, 15, 12))
    with pytest.raises(ValueError, match="source coverage: 1 real hours"):
        preprocess(config)
    assert not list((tmp_path / "data/processed").glob("*.parquet"))
    assert not (tmp_path / "docs/reports/preprocessing-report.json").exists()


def test_spring_forward_uses_real_hours_and_rejects_nonexistent_pickups(tmp_path):
    config = make_project(tmp_path, months=("2025-03",), events={"2025-03": [
        ("2025-03-09 02:15:00", None, 1, 1, 1, 10),
        ("2025-03-09 03:15:00", None, 1, 1, 1, 10),
    ]})
    month = preprocess(config)["months"][0]
    assert month["retained_pickups"] == 1
    assert month["reason_counts_overlapping"]["pickup_nonexistent_local_time"] == 1
    assert month["coverage"]["expected_real_hours"] == 743
    assert month["hourly"]["rows"] == 1486
    with duckdb.connect() as con:
        con.read_parquet(str(tmp_path / "data/processed/hourly-demand-2025-03.parquet")).create_view("hourly")
        assert con.sql("SELECT COUNT(*) FROM hourly WHERE pickup_hour_local = TIMESTAMP '2025-03-09 02:00:00'").fetchall()[0][0] == 0
        assert con.sql("SELECT pickup_hour_utc, utc_offset_minutes FROM hourly WHERE zone_id=1 AND pickup_hour_local=TIMESTAMP '2025-03-09 03:00:00'").fetchall() == [(datetime(2025, 3, 9, 7), -240)]


def test_ambiguous_fall_month_stops_before_any_output(tmp_path):
    config = make_project(tmp_path)
    config.write_text(config.read_text().replace('months = ["2025-01"]', 'months = ["2025-11"]'))
    with pytest.raises(ValueError, match="ambiguous repeated local hour"):
        preprocess(config)
    assert not (tmp_path / "data/processed").exists()


def test_unrequested_month_is_not_synthesized_between_sources(tmp_path):
    config = make_project(tmp_path, months=("2025-01", "2025-03"))
    report = preprocess(config)
    assert [month["month"] for month in report["months"]] == ["2025-01", "2025-03"]
    assert not (tmp_path / "data/processed/hourly-demand-2025-02.parquet").exists()
    assert all(month["hourly"]["pickup_count_sum"] == 0 for month in report["months"])

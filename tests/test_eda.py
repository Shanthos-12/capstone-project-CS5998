"""Synthetic training-only EDA checks, including denied access to held-out data."""

import json
from pathlib import Path

import duckdb
import pytest

from streamcast.eda import analyze_training, run_eda
from streamcast.eda_plots import render_charts, write_report
from streamcast.ingestion import sha256, write_json
from streamcast.splitting import prepare_splits
from test_splitting import make_hourly_project, rewrite_hourly


def eda_project(tmp_path, months=("2025-01",), unusual=False):
    config = make_hourly_project(tmp_path, months=months)
    config.write_text(config.read_text().replace('reports = "../docs/reports"', 'reports = "../docs/reports"\nartifacts = "../artifacts"'))
    if unusual:
        rewrite_hourly(tmp_path, """SELECT * REPLACE(
            CASE WHEN zone_id=2 AND pickup_hour_utc=TIMESTAMP '2025-01-01 05:00:00' THEN 0
                 WHEN zone_id=1 AND pickup_hour_utc=TIMESTAMP '2025-01-01 06:00:00' THEN 1000
                 ELSE pickup_count END AS pickup_count) FROM source""")
    prepare_splits(config)
    return config


def resign_training(tmp_path, expression):
    path = tmp_path / "data/processed/train.parquet"
    stage = path.with_suffix(".tmp.parquet")
    with duckdb.connect() as con:
        con.read_parquet(str(path)).create_view("source")
        con.sql(expression).write_parquet(str(stage))
    stage.replace(path)
    report_path = tmp_path / "docs/reports/split-report.json"
    report = json.loads(report_path.read_text())
    next(item for item in report["outputs"] if item["file"] == "train.parquet").update(size_bytes=path.stat().st_size, sha256=sha256(path))
    write_json(report_path, report)


def test_eda_does_not_open_or_hash_any_nontraining_dataset(tmp_path, monkeypatch):
    config = eda_project(tmp_path)
    before = analyze_training(config)
    denied = set()
    for path in (tmp_path / "data/processed").glob("*.parquet"):
        if path.name != "train.parquet":
            denied.add(path.name)
            path.write_bytes(b"not readable as parquet; EDA must never open this")
    real_open = Path.open

    def guarded(path, *args, **kwargs):
        if path.name in denied:
            raise AssertionError(f"EDA opened a non-training source: {path}")
        return real_open(path, *args, **kwargs)

    monkeypatch.setattr(Path, "open", guarded)
    assert analyze_training(config) == before


def test_means_account_for_unequal_exposure_and_partial_days(tmp_path):
    analysis = analyze_training(eda_project(tmp_path))
    summary, tables = analysis["summary"], analysis["tables"]
    assert summary["overall"]["rows"] == 1040
    assert summary["overall"]["pickups"] == 2080
    assert {row["mean_total_pickups"] for row in tables["hour_of_day"]} == {4}
    assert {row["mean_total_pickups"] for row in tables["weekday"]} == {4}
    assert {row["observed_hours"] for row in tables["weekday"]} == {72, 88}
    assert {row["mean_total_pickups"] for row in tables["weekend"]} == {4}
    assert sum(row["observed_hours"] for row in tables["weekend"]) == 520
    assert len(tables["zone_hour"]) == 48
    assert {row["mean_pickups"] for row in tables["zone_hour"]} == {2}
    partial = summary["partial_local_days"]
    assert len(partial) == 1 and partial[0]["observed_hours"] == 16
    assert partial[0]["expected_calendar_hours"] == 24
    assert partial[0]["total_pickups"] == 64
    assert partial[0]["mean_pickups_per_observed_hour"] == 4


def test_zero_counts_and_upper_tail_peaks_are_not_removed(tmp_path):
    analysis = analyze_training(eda_project(tmp_path, unusual=True))
    overall = analysis["summary"]["overall"]
    assert overall["rows"] == 1040
    assert overall["pickups"] == 3076
    assert overall["zero_rows"] == 1
    assert overall["maximum"] == 1000
    assert analysis["summary"]["unusual_zone_hours"]["count"] == 1
    assert analysis["tables"]["unusual_zone_hours"][0]["pickup_count"] == 1000
    assert analysis["tables"]["unusual_zone_hours"][0]["upper_fence"] == 2
    assert sum(row["zone_hours"] for row in analysis["tables"]["count_frequencies"]) == 1040


def test_complete_spring_forward_day_is_not_marked_partial(tmp_path):
    analysis = analyze_training(eda_project(tmp_path, months=("2025-03",)))
    day = next(row for row in analysis["tables"]["daily"] if str(row["date"]) == "2025-03-09")
    assert day["observed_hours"] == day["expected_calendar_hours"] == 23
    assert not day["partial_day"]


@pytest.mark.parametrize("expression", [
    "SELECT * REPLACE('validation' AS split) FROM source",
    "SELECT * REPLACE(pickup_hour_utc+INTERVAL '1 hour' AS pickup_hour_utc) FROM source",
    "SELECT * FROM source WHERE NOT(zone_id=2 AND pickup_hour_utc=TIMESTAMP '2025-01-10 10:00:00')",
    "SELECT * REPLACE(-1::BIGINT AS pickup_count) FROM source",
])
def test_invalid_training_snapshot_rejected_even_with_matching_hash(tmp_path, expression):
    config = eda_project(tmp_path)
    resign_training(tmp_path, expression)
    with pytest.raises(ValueError, match="Training data violates"):
        analyze_training(config)


def test_corrupt_training_preserves_prior_eda_artifacts(tmp_path):
    config = eda_project(tmp_path)
    output = tmp_path / "artifacts/eda"
    output.mkdir(parents=True)
    (output / "preserved.txt").write_text("old verified results")
    path = tmp_path / "data/processed/train.parquet"
    data = bytearray(path.read_bytes())
    data[20] ^= 1
    path.write_bytes(data)
    with pytest.raises(ValueError, match="size/checksum"):
        run_eda(config)
    assert (output / "preserved.txt").read_text() == "old verified results"


def test_changed_scope_cannot_silently_reselect_zones(tmp_path):
    config = eda_project(tmp_path)
    config.write_text(config.read_text().replace("count = 2", "count = 3"))
    with pytest.raises(ValueError, match="configuration differs"):
        analyze_training(config)


def test_report_escapes_zone_text_and_all_charts_render(tmp_path):
    pytest.importorskip("matplotlib")
    config = eda_project(tmp_path)
    report = run_eda(config)
    output = Path(report["output_directory"])
    manifest = json.loads((output / "manifest.json").read_text())
    charts = sorted((output / "charts").glob("*.png"))
    assert len(charts) == 7
    assert all(path.read_bytes().startswith(b"\x89PNG\r\n\x1a\n") and path.stat().st_size > 5000 for path in charts)
    assert all(sha256(output / item["file"]) == item["sha256"] for item in manifest["files"])
    assert (output / "tables/unusual_zone_hours.csv").read_text().startswith("zone_id,")
    analysis = analyze_training(config)
    analysis["tables"]["zones"][0]["zone"] = "<script>untrusted</script>"
    escaped = tmp_path / "escaped-report"
    escaped.mkdir()
    write_report(escaped, analysis, [])
    html = (escaped / "report.html").read_text()
    assert "<script>" not in html and "&lt;script&gt;" in html

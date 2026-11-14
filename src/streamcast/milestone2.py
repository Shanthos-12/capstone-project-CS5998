"""Rebuild preparation, features and training-only EDA using local source files."""

from pathlib import Path

import duckdb

from streamcast.config import storage_path, load_config
from streamcast.coverage import assess_coverage
from streamcast.eda import run_eda
from streamcast.features import generate_features
from streamcast.ingestion import sha256, utc_now, write_json
from streamcast.preprocessing import preprocess
from streamcast.splitting import prepare_splits


def rebuild_milestone2(config_path: Path) -> dict:
    config = load_config(config_path)
    print("1/5 Verify local inputs and inspect actual schemas", flush=True)
    coverage = assess_coverage(config_path, strict=True)
    print("2/5 Validate pickups and prepare hourly counts", flush=True)
    quality = preprocess(config_path)
    print("3/5 Establish chronological splits and training-only zones", flush=True)
    split = prepare_splits(config_path)
    processed = storage_path(config_path, config, "processed")
    accepted = [item for item in quality["outputs"] if item["file"].startswith("validated-pickups-")]
    if any(sha256(processed / item["file"]) != item["sha256"] for item in accepted):
        raise ValueError("Accepted pickup projections changed before selected-zone reconciliation")
    with duckdb.connect() as con:
        con.execute("SET threads=2")
        con.execute("SET memory_limit='1GB'")
        con.read_parquet([str(processed / item["file"]) for item in accepted]).create_view("accepted")
        con.execute("CREATE TABLE selected(zone_id INTEGER)")
        con.executemany("INSERT INTO selected VALUES (?)", [(i,) for i in split["selected_zone_ids_in_training_rank_order"]])
        selected_count = con.sql("SELECT COUNT(*) FROM accepted JOIN selected USING(zone_id)").fetchall()[0][0]
        hourly_count = con.read_parquet(str(processed / "modeling-hourly.parquet")).aggregate("SUM(pickup_count)").fetchall()[0][0]
    if selected_count != hourly_count:
        raise ValueError("Accepted pickup rows in selected zones do not reconcile with hourly counts")
    print("4/5 Generate elapsed-hour features and complete-history subsets", flush=True)
    features = generate_features(config_path)
    print("5/5 Run training-only EDA", flush=True)
    eda = run_eda(config_path)
    reports = storage_path(config_path, config, "reports")
    result = {
        "completed_at_utc": utc_now(), "milestone": "data-preparation-eda-features",
        "configuration": config, "months": config["data"]["months"],
        "raw_rows": sum(month["raw_rows"] for month in quality["months"]),
        "retained_pickups": sum(month["retained_pickups"] for month in quality["months"]),
        "excluded_rows": sum(month["excluded_rows"] for month in quality["months"]),
        "source_schema_differences": {month["month"]: month["schema_differences"] for month in coverage["months"]},
        "selected_zone_ids": split["selected_zone_ids_in_training_rank_order"],
        "selected_accepted_pickups": selected_count,
        "checks": {"selected_accepted_equals_hourly_sum": selected_count == hourly_count},
        "hourly_rows": split["total_selected_rows"], "hours": split["total_hours"],
        "split_boundaries": split["splits"], "feature_rows": features["splits"],
        "eda_summary": eda["summary"], "eda_directory": eda["output_directory"],
        "report_fingerprints": {name: sha256(reports / name) for name in ["coverage-report.json", "preprocessing-report.json", "split-report.json", "selected-zones.json", "feature-report.json"]},
        "notes": ["No downloads, new dependencies, model training, spatial modelling or evaluation scores were performed.",
                  "Equivalent rebuilds preserve data/charts; acquisition/check timestamps and provenance metadata may differ.",
                  "Each stage publishes validated outputs; a later stage failure does not imply the whole milestone completed."],
    }
    write_json(reports / "milestone2-report.json", result)
    return result

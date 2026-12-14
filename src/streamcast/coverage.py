"""Audit local monthly inputs and actual schemas without fetching missing files."""

from pathlib import Path

import duckdb

from streamcast.config import load_config, storage_path
from streamcast.ingestion import utc_now, write_json
from streamcast.inspection import inspect_month
from streamcast.preprocessing import month_hours, verify_local_source
from streamcast.time_contract import quarantined_hours, validate_timestamp_policy


def assess_coverage(config_path: Path, strict: bool = False) -> dict:
    config = load_config(config_path)
    validate_timestamp_policy(config["data"])
    raw = storage_path(config_path, config, "raw")
    reports = storage_path(config_path, config, "reports")
    lookup = raw / "taxi_zone_lookup.csv"
    result = {"checked_at_utc": utc_now(), "months": [], "lookup": {}, "complete": True,
              "notes": ["No downloads performed. File availability does not prove perfect vendor observation coverage.",
                        "Preprocessing separately validates every real source hour before zero filling."]}
    try:
        result["lookup"] = {"status": "verified", "manifest": verify_local_source(lookup, config["sources"]["zone_lookup_url"], "lookup")}
    except (OSError, ValueError, KeyError, duckdb.Error) as exc:
        result["lookup"] = {"status": "unavailable_or_invalid", "error": str(exc)}
        result["complete"] = False
    reference = None
    for month in sorted(config["data"]["months"]):
        path = raw / f"yellow_tripdata_{month}.parquet"
        row = {"month": month, "file": path.name, "status": "missing"}
        try:
            url = config["sources"]["trip_url_template"].format(month=month)
            manifest = verify_local_source(path, url, "trips")
            schema = manifest["validation"]["schema"]
            # Derive current schema from the verified file rather than trusting stale types.
            with duckdb.connect() as con:
                relation = con.read_parquet(str(path))
                schema = dict(zip(relation.columns, map(str, relation.types)))
            if reference is None:
                reference = schema
            hours = month_hours(month, config["data"]["timezone"], config["data"]["ambiguous_time_policy"])[2]
            quarantine = quarantined_hours(hours)
            row.update(status="verified", size_bytes=path.stat().st_size, manifest=manifest,
                       schema=schema, expected_real_hours=len(hours), quarantined_hours=quarantine,
                       expected_covered_hours=len(hours)-len(quarantine),
                       schema_differences={"added": sorted(schema.keys()-reference.keys()),
                                           "removed": sorted(reference.keys()-schema.keys()),
                                           "type_changes": {key: {"reference": reference[key], "actual": schema[key]} for key in schema.keys() & reference.keys() if schema[key] != reference[key]}})
            # A foundation audit for a new experiment checks files/schema only;
            # target distributions and held-out outcomes are not explored here.
            if "experiment" in config:
                row["inspection_status"] = "deferred; source integrity/schema only, no target analysis"
            elif result["lookup"]["status"] == "verified":
                inspection = inspect_month(path, lookup, month)
                write_json(reports / f"inspection-{month}.json", inspection)
                row["raw_rows"] = inspection["row_count"]
                row["timestamp_checks"] = inspection["timestamp_checks"]
        except (OSError, ValueError, KeyError, duckdb.Error) as exc:
            row.update(status="unavailable_or_invalid", error=str(exc))
            result["complete"] = False
        result["months"].append(row)
    result["total_verified_bytes"] = sum(row.get("size_bytes", 0) for row in result["months"])
    write_json(reports / "coverage-report.json", result)
    if strict and not result["complete"]:
        raise ValueError(f"Required local sources are missing/invalid; see {reports / 'coverage-report.json'}. No data was downloaded.")
    return result

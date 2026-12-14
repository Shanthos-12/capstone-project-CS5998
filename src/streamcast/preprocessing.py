"""Local-only pickup validation and coverage-aware hourly aggregation."""

from datetime import datetime, timedelta, timezone
import fcntl
from importlib.metadata import version
import json
from pathlib import Path
import platform
import tempfile
from zoneinfo import TZPATH, ZoneInfo

import duckdb

from streamcast.config import load_config, storage_path
from streamcast.ingestion import read_lookup, sha256, utc_now, validate_file, write_json
from streamcast.time_contract import quarantined_hours, validate_timestamp_policy


GEOGRAPHIC_BOROUGHS = {"Bronx", "Brooklyn", "Manhattan", "Queens", "Staten Island", "EWR"}
SPECIAL_IDS = {264, 265}
RULES = [
    ("pickup_timestamp_missing", "pickup_datetime_local IS NULL", "invalid"),
    ("pickup_timestamp_nonfinite", "pickup_datetime_local IS NOT NULL AND NOT isfinite(pickup_datetime_local)", "invalid"),
    ("pickup_outside_month", "pickup_finite AND NOT pickup_in_month", "scope"),
    ("pickup_nonexistent_local_time", "pickup_finite AND pickup_in_month AND pickup_hour_utc IS NULL AND NOT pickup_ambiguous_local_time", "invalid"),
    ("pickup_zone_missing", "zone_id IS NULL", "invalid"),
    ("pickup_zone_not_in_lookup", "zone_id IS NOT NULL AND lookup_zone_id IS NULL", "invalid"),
    ("pickup_zone_nongeographic", "lookup_zone_id IS NOT NULL AND NOT geographic_zone", "invalid"),
    ("pickup_outside_target_borough", "geographic_zone AND borough <> target_borough", "scope"),
    ("pickup_ambiguous_local_time", "pickup_ambiguous_local_time", "invalid"),
]


def month_hours(month: str, timezone_name: str, ambiguous_policy: str = "fail_month") -> tuple[datetime, datetime, list[tuple]]:
    """Build real elapsed hours with system zoneinfo, without DuckDB extensions."""
    if ambiguous_policy not in {"fail_month", "quarantine_hours"}:
        raise ValueError("Unsupported ambiguous-time policy")
    zone = ZoneInfo(timezone_name)
    start = datetime.strptime(month, "%Y-%m")
    end = start.replace(year=start.year + 1, month=1) if start.month == 12 else start.replace(month=start.month + 1)
    current = start.replace(tzinfo=zone).astimezone(timezone.utc)
    stop = end.replace(tzinfo=zone).astimezone(timezone.utc)
    hours = []
    local_labels = set()
    while current < stop:
        local = current.astimezone(zone)
        label = local.replace(tzinfo=None)
        if label in local_labels and ambiguous_policy == "fail_month":
            raise ValueError(
                f"{month} has an ambiguous repeated local hour ({label}); "
                "naive source timestamps cannot identify its fold. No monthly dataset will be written."
            )
        local_labels.add(label)
        hours.append((current.replace(tzinfo=None), label, int(local.utcoffset().total_seconds() // 60)))
        current += timedelta(hours=1)
    return start, end, hours


def verify_local_source(path: Path, url: str, kind: str) -> dict:
    """Require a manifested complete download; never contact a remote source."""
    manifest_path = path.with_name(path.name + ".manifest.json")
    if not path.is_file() or not manifest_path.is_file():
        raise ValueError(f"Missing local source or manifest: {path}; no zero-filled data will be created")
    manifest = json.loads(manifest_path.read_text())
    if (
        manifest.get("source_url") != url
        or manifest.get("http_status") != 200
        or manifest.get("size_bytes") != path.stat().st_size
        or manifest.get("sha256") != sha256(path)
        or manifest.get("validation", {}).get("kind") != kind
    ):
        raise ValueError(f"Source integrity/provenance check failed: {path}")
    actual = validate_file(path, kind)
    if manifest["validation"].get("rows") != actual["rows"]:
        raise ValueError(f"Source row count differs from its manifest: {path}")
    return manifest


def _count(con, expression: str, where: str = "TRUE") -> int:
    return con.sql(f"SELECT COUNT(*) FROM classified WHERE ({where}) AND ({expression})").fetchall()[0][0]


def _process_month(con, path: Path, month: str, calendar: tuple, lookup: list[dict], borough: str, manifest: dict, stage: Path) -> dict:
    start, end, hours = calendar
    con.read_parquet(str(path), file_row_number=True).create_view("raw_trips", replace=True)
    types = dict(zip(con.table("raw_trips").columns, map(str, con.table("raw_trips").types)))
    if types["tpep_pickup_datetime"] not in {"TIMESTAMP", "TIMESTAMP_MS", "TIMESTAMP_NS", "TIMESTAMP_S"}:
        raise ValueError("The configured naive-local policy requires a timezone-naive pickup timestamp")
    con.execute("CREATE OR REPLACE TABLE zones (id INTEGER, borough VARCHAR, zone VARCHAR, geographic BOOLEAN)")
    con.executemany("INSERT INTO zones VALUES (?, ?, ?, ?)", [
        (int(row["LocationID"]), row["Borough"], row["Zone"],
         row["Borough"] in GEOGRAPHIC_BOROUGHS and int(row["LocationID"]) not in SPECIAL_IDS)
        for row in lookup
    ])
    con.execute("CREATE OR REPLACE TABLE hours (pickup_hour_utc TIMESTAMP, pickup_hour_local TIMESTAMP, utc_offset_minutes SMALLINT)")
    con.executemany("INSERT INTO hours VALUES (?, ?, ?)", hours)
    quarantine = quarantined_hours(hours)
    # Never join one naive timestamp to both folds (which would duplicate trips).
    con.sql("SELECT * FROM hours QUALIFY COUNT(*) OVER (PARTITION BY pickup_hour_local)=1").create_view("unambiguous_hours", replace=True)
    con.sql("SELECT pickup_hour_local FROM hours GROUP BY 1 HAVING COUNT(*)>1").create_view("ambiguous_hours", replace=True)
    flags = ",\n".join(f"COALESCE(({condition}), FALSE) AS {name}" for name, condition, _ in RULES if name != "pickup_ambiguous_local_time")
    mask = " + ".join(f"CAST({name} AS INTEGER) * {1 << index}" for index, (name, _, _) in enumerate(RULES))
    con.execute(f"""
        CREATE OR REPLACE TABLE classified AS
        WITH joined AS (
            SELECT r.file_row_number AS source_row_number,
                   r.tpep_pickup_datetime AS pickup_datetime_local,
                   r.PULocationID AS zone_id, z.id AS lookup_zone_id, z.borough,
                   COALESCE(z.geographic, FALSE) AS geographic_zone,
                   ? AS target_borough,
                   COALESCE(isfinite(r.tpep_pickup_datetime), FALSE) AS pickup_finite,
                   COALESCE(r.tpep_pickup_datetime >= ? AND r.tpep_pickup_datetime < ?, FALSE) AS pickup_in_month,
                   h.pickup_hour_utc, h.pickup_hour_local, h.utc_offset_minutes,
                   a.pickup_hour_local IS NOT NULL AS pickup_ambiguous_local_time,
                   COALESCE(r.tpep_dropoff_datetime < r.tpep_pickup_datetime, FALSE) AS dropoff_before_pickup,
                   COALESCE(r.tpep_dropoff_datetime = r.tpep_pickup_datetime, FALSE) AS dropoff_equals_pickup,
                   NOT COALESCE(isfinite(r.tpep_dropoff_datetime), FALSE) AS dropoff_missing_or_nonfinite,
                   NOT COALESCE(dz.geographic, FALSE) AS dropoff_zone_unusable
            FROM raw_trips r
            LEFT JOIN zones z ON r.PULocationID = z.id
            LEFT JOIN zones dz ON r.DOLocationID = dz.id
            LEFT JOIN unambiguous_hours h ON date_trunc('hour', r.tpep_pickup_datetime) = h.pickup_hour_local
            LEFT JOIN ambiguous_hours a ON date_trunc('hour', r.tpep_pickup_datetime) = a.pickup_hour_local
        ), reasons AS (SELECT *, {flags} FROM joined)
        SELECT *, ({mask}) AS rejection_mask FROM reasons
    """, [borough, start, end]).fetchall()
    total = _count(con, "TRUE")
    if total != manifest["validation"]["rows"]:
        raise ValueError(f"Incomplete ingestion of {month}: expected {manifest['validation']['rows']}, read {total}")
    observed_hours = con.sql("SELECT COUNT(DISTINCT pickup_hour_utc) FROM classified").fetchall()[0][0]
    expected_covered = len(hours) - len(quarantine)
    if observed_hours != expected_covered:
        raise ValueError(
            f"Cannot confirm {month} source coverage: {expected_covered - observed_hours} real hours "
            "have no raw pickups across the entire file. No zero-filled dataset will be published."
        )

    reason_counts = {name: _count(con, name) for name, _, _ in RULES}
    combinations = con.sql("SELECT rejection_mask, COUNT(*) FROM classified WHERE rejection_mask <> 0 GROUP BY 1 ORDER BY 1").fetchall()
    invalid_expression = " OR ".join(name for name, _, kind in RULES if kind == "invalid")
    invalid = _count(con, invalid_expression)
    excluded = _count(con, "rejection_mask <> 0")
    accepted = total - excluded
    selected_zones = con.execute("SELECT id FROM zones WHERE geographic AND borough = ? ORDER BY id", [borough]).fetchall()
    zone_ids = [row[0] for row in selected_zones]
    if not zone_ids:
        raise ValueError(f"No geographic lookup zones in configured borough: {borough}")

    accepted_path = stage / f"validated-pickups-{month}.parquet"
    rejected_path = stage / f"rejected-pickups-{month}.parquet"
    hourly_path = stage / f"hourly-demand-{month}.parquet"
    con.sql("""
        SELECT source_row_number, zone_id, pickup_datetime_local,
               pickup_hour_utc, pickup_hour_local, utc_offset_minutes,
               dropoff_before_pickup, dropoff_equals_pickup, dropoff_missing_or_nonfinite, dropoff_zone_unusable
        FROM classified WHERE rejection_mask = 0 ORDER BY source_row_number
    """).write_parquet(str(accepted_path), compression="zstd")
    reason_columns = ", ".join(name for name, _, _ in RULES)
    con.sql(f"""
        SELECT source_row_number, zone_id, pickup_datetime_local, rejection_mask, {reason_columns}
        FROM classified WHERE rejection_mask <> 0 ORDER BY source_row_number
    """).write_parquet(str(rejected_path), compression="zstd")
    con.execute("""
        CREATE OR REPLACE TABLE hourly AS
        WITH counts AS (
            SELECT zone_id, pickup_hour_utc, COUNT(*)::BIGINT AS pickup_count
            FROM classified WHERE rejection_mask = 0 GROUP BY 1, 2
        )
        SELECT z.id AS zone_id, z.borough, z.zone,
               h.pickup_hour_utc, h.pickup_hour_utc AS hour_start, h.pickup_hour_local, h.utc_offset_minutes,
               CASE WHEN a.pickup_hour_local IS NULL THEN COALESCE(c.pickup_count, 0) END::BIGINT AS pickup_count,
               CASE WHEN a.pickup_hour_local IS NULL THEN 'covered' ELSE 'ambiguous_local_time' END AS coverage_status
        FROM zones z CROSS JOIN hours h
        LEFT JOIN counts c ON c.zone_id = z.id AND c.pickup_hour_utc = h.pickup_hour_utc
        LEFT JOIN ambiguous_hours a ON h.pickup_hour_local = a.pickup_hour_local
        WHERE z.geographic AND z.borough = ?
    """, [borough]).fetchall()
    count_rows, pickup_sum, zero_rows, minimum = con.sql("""
        SELECT COUNT(*), COALESCE(SUM(pickup_count), 0),
               COUNT(*) FILTER (WHERE pickup_count = 0), MIN(pickup_count) FROM hourly
    """).fetchall()[0]
    duplicates = con.sql("SELECT COUNT(*) FROM (SELECT zone_id, pickup_hour_utc FROM hourly GROUP BY 1, 2 HAVING COUNT(*) <> 1)").fetchall()[0][0]
    if count_rows != len(zone_ids) * len(hours) or pickup_sum != accepted or minimum < 0 or duplicates:
        raise ValueError(f"Hourly count reconciliation or unique-key check failed for {month}")
    con.sql("SELECT * FROM hourly ORDER BY pickup_hour_utc, zone_id").write_parquet(str(hourly_path), compression="zstd")
    diagnostics = {
        scope: {name: _count(con, name, where) for name in ["dropoff_before_pickup", "dropoff_equals_pickup", "dropoff_missing_or_nonfinite", "dropoff_zone_unusable"]}
        for scope, where in [("all_raw_rows", "TRUE"), ("retained_rows", "rejection_mask = 0")]
    }
    return {
        "month": month, "raw_rows": total, "retained_pickups": accepted,
        "excluded_rows": excluded, "invalid_rows_unique": invalid,
        "scope_only_exclusions_unique": excluded - invalid,
        "reason_counts_overlapping": reason_counts,
        "reason_definitions": [{"name": name, "mask_bit": 1 << index, "category": kind} for index, (name, _, kind) in enumerate(RULES)],
        "rejection_combinations": [
            {"mask": mask_value, "rows": count, "reasons": [name for index, (name, _, _) in enumerate(RULES) if mask_value & (1 << index)]}
            for mask_value, count in combinations
        ],
        "diagnostics_not_used_for_rejection": diagnostics,
        "coverage": {
            "local_start_inclusive": str(start), "local_end_exclusive": str(end),
            "utc_start_inclusive": str(hours[0][0]),
            "utc_end_exclusive": str(hours[-1][0] + timedelta(hours=1)),
            "expected_real_hours": len(hours), "observed_raw_hours": observed_hours,
            "expected_covered_hours": expected_covered,
            "quarantined_hours": quarantine,
            "manifest_verified": True, "source_rows_reconciled": True,
            "limitation": "Verified monthly file ingestion and observed hours do not prove complete real-world vendor reporting.",
        },
        "hourly": {"rows": count_rows, "zones": len(zone_ids), "zone_ids": zone_ids,
                   "unavailable_count_rows": len(zone_ids) * len(quarantine),
                   "pickup_count_sum": int(pickup_sum), "zero_count_rows": zero_rows,
                   "zone_selection": "All geographic lookup zones in the configured borough; no demand-based ranking."},
        "checks": {"raw_equals_retained_plus_excluded": total == accepted + excluded,
                   "rejection_combinations_sum_to_excluded": sum(count for _, count in combinations) == excluded,
                   "grid_size_matches_zones_times_hours": count_rows == len(zone_ids) * len(hours),
                   "hourly_sum_equals_retained_pickups": pickup_sum == accepted,
                   "unique_zone_utc_hour": duplicates == 0},
    }


def preprocess(config_path: Path) -> dict:
    """Preflight every month before staging any outputs; publish reports last."""
    config = load_config(config_path)
    data = config["data"]
    validate_timestamp_policy(data)
    borough = config["zones"]["borough"]
    if borough not in GEOGRAPHIC_BOROUGHS:
        raise ValueError("zones.borough must identify a geographic taxi-zone borough")
    raw = storage_path(config_path, config, "raw")
    lookup_path = raw / "taxi_zone_lookup.csv"
    lookup_manifest = verify_local_source(lookup_path, config["sources"]["zone_lookup_url"], "lookup")
    lookup = read_lookup(lookup_path)
    inputs = []
    for month in sorted(data["months"]):
        calendar = month_hours(month, data["timezone"], data["ambiguous_time_policy"])
        source = raw / f"yellow_tripdata_{month}.parquet"
        manifest = verify_local_source(source, config["sources"]["trip_url_template"].format(month=month), "trips")
        inputs.append((month, source, calendar, manifest))

    processed = storage_path(config_path, config, "processed")
    processed.mkdir(parents=True, exist_ok=True)
    with (processed / ".preprocess.lock").open("a") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            raise ValueError("Another preprocessing run holds the output lock") from exc
        with tempfile.TemporaryDirectory(prefix=".preprocess-", dir=processed) as temporary:
            stage = Path(temporary)
            months = []
            with duckdb.connect() as con:
                con.execute("SET threads = 2")
                con.execute("SET memory_limit = '1GB'")
                for month, source, calendar, manifest in inputs:
                    months.append(_process_month(con, source, month, calendar, lookup, borough, manifest, stage))
            # Detect source changes during processing before publishing any outputs.
            for source, expected in [(lookup_path, lookup_manifest), *[(item[1], item[3]) for item in inputs]]:
                if sha256(source) != expected["sha256"]:
                    raise ValueError(f"Source changed during preprocessing: {source}")
            outputs = []
            for path in sorted(stage.glob("*.parquet")):
                outputs.append({"file": path.name, "size_bytes": path.stat().st_size, "sha256": sha256(path)})
            zone_file = next((Path(base) / data["timezone"] for base in TZPATH if (Path(base) / data["timezone"]).is_file()), None)
            report = {
                "generated_at_utc": utc_now(), "pipeline_version": "pickup-validation-v3",
                "environment": {"python": platform.python_version(), "duckdb": duckdb.__version__, "streamcast": version("streamcast-capstone")},
                "timezone_rules_sha256": sha256(zone_file) if zone_file else None,
                "configuration": config, "timezone": data["timezone"],
                "timestamp_interpretation": "Documented modelling assumption: naive source timestamps are NYC local wall time. UTC columns contain naive UTC values; names explicitly identify their time basis.",
                "dst_policy": {"nonexistent": "Reject pickup; do not invent a spring-forward grid hour", "ambiguous": data["ambiguous_time_policy"]},
                "zero_fill_policy": "Only manifested, fully read months with every unambiguous real hour observed across the file. Quarantined folds retain NULL counts, never zero. Never bridge unrequested months.",
                "scope_borough": borough, "source_manifests": {lookup_path.name: lookup_manifest, **{source.name: manifest for _, source, _, manifest in inputs}},
                "months": months, "outputs": outputs,
                "notes": ["Rejection reasons overlap; use excluded_rows for unique exclusions.",
                          "Outside-month and outside-borough rows are scope exclusions, not necessarily corrupt trips.",
                          "Dropoff problems and nonessential nulls do not reject a pickup. No deduplication is performed.",
                          "source_row_number is a zero-based physical row offset within the immutable source file, not a unique trip ID.",
                          "Top-20 zone selection and chronological modelling splits remain deferred."],
            }
            for path in sorted(stage.glob("*.parquet")):
                path.replace(processed / path.name)
            write_json(storage_path(config_path, config, "reports") / "preprocessing-report.json", report)
    return report

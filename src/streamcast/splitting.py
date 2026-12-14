"""Chronological whole-hour splits and strictly training-only zone selection."""

from datetime import datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation, ROUND_FLOOR
import fcntl
from importlib.metadata import version
import json
from pathlib import Path
import tempfile
from zoneinfo import ZoneInfo

import duckdb

from streamcast.config import load_config, storage_path
from streamcast.ingestion import sha256, utc_now, write_json
from streamcast.preprocessing import month_hours
from streamcast.time_contract import quarantined_hours


def split_intervals(hours: list[datetime], settings: dict, timezone_name: str) -> list[dict]:
    """Calculate boundaries before any pickup volumes are considered."""
    if settings.get("method") == "chronological_boundaries":
        return _fixed_intervals(hours, settings, timezone_name)
    if settings.get("method") != "chronological_whole_hours" or settings.get("rounding") != "cumulative_floor":
        raise ValueError("Splits require chronological_whole_hours and cumulative_floor rounding")
    try:
        fractions = [Decimal(str(settings[f"{name}_fraction"])) for name in ["train", "validation", "test"]]
    except InvalidOperation as exc:
        raise ValueError("Split fractions must be numeric") from exc
    if any(not f.is_finite() or not 0 < f < 1 for f in fractions) or abs(sum(fractions) - 1) > Decimal("1e-12"):
        raise ValueError("Train/validation/test fractions must be finite, positive and sum to 1")
    if not hours or any(b - a != timedelta(hours=1) for a, b in zip(hours, hours[1:])):
        raise ValueError("Split coverage must be a continuous, ordered UTC timeline; gaps cannot be compressed or filled")
    count = len(hours)
    train_end = int((count * fractions[0]).to_integral_value(rounding=ROUND_FLOOR))
    validation_end = int((count * (fractions[0] + fractions[1])).to_integral_value(rounding=ROUND_FLOOR))
    cuts = [0, train_end, validation_end, count]
    if any(end <= start for start, end in zip(cuts, cuts[1:])):
        raise ValueError("Each split must contain at least one whole hour; use a longer period or different fractions")
    zone = ZoneInfo(timezone_name)
    result = []
    for index, name in enumerate(["train", "validation", "test"]):
        start = hours[cuts[index]]
        end = hours[cuts[index + 1] - 1] + timedelta(hours=1)
        start_utc, end_utc = start.replace(tzinfo=timezone.utc), end.replace(tzinfo=timezone.utc)
        result.append({
            "name": name, "start_index_inclusive": cuts[index], "end_index_exclusive": cuts[index + 1],
            "hours": cuts[index + 1] - cuts[index],
            "requested_fraction": float(fractions[index]), "actual_fraction": (cuts[index + 1] - cuts[index]) / count,
            "start_utc_inclusive": start_utc.isoformat(), "end_utc_exclusive": end_utc.isoformat(),
            "start_local_inclusive": start_utc.astimezone(zone).isoformat(),
            "end_local_exclusive": end_utc.astimezone(zone).isoformat(),
        })
    return result


def _fixed_intervals(hours: list[datetime], settings: dict, timezone_name: str) -> list[dict]:
    """Explicit UTC boundaries remain fixed across data and coverage changes."""
    if not hours or any(b-a != timedelta(hours=1) for a, b in zip(hours, hours[1:])):
        raise ValueError("Split coverage must be a continuous, ordered UTC timeline; gaps cannot be compressed or filled")
    boundaries = []
    for key in ["train_start_utc", "validation_start_utc", "test_start_utc", "test_end_utc"]:
        value = datetime.fromisoformat(settings[key].replace("Z", "+00:00"))
        if value.tzinfo is None or value.utcoffset() != timedelta(0) or value.minute or value.second or value.microsecond:
            raise ValueError("Explicit split boundaries must be whole UTC hours with a zero offset")
        boundaries.append(value.replace(tzinfo=None))
    if any(b <= a for a, b in zip(boundaries, boundaries[1:])):
        raise ValueError("Explicit split boundaries must be strictly increasing")
    if boundaries[0] != hours[0] or boundaries[-1] != hours[-1]+timedelta(hours=1):
        raise ValueError("Explicit split boundaries must cover the exact configured source timeline")
    cuts = [int((b-hours[0]).total_seconds() // 3600) for b in boundaries]
    zone = ZoneInfo(timezone_name)
    result = []
    for i, name in enumerate(["train", "validation", "test"]):
        start, end = [b.replace(tzinfo=timezone.utc) for b in boundaries[i:i+2]]
        result.append({"name": name, "start_index_inclusive": cuts[i], "end_index_exclusive": cuts[i+1],
                       "hours": cuts[i+1]-cuts[i], "actual_fraction": (cuts[i+1]-cuts[i])/len(hours),
                       "start_utc_inclusive": start.isoformat(), "end_utc_exclusive": end.isoformat(),
                       "start_local_inclusive": start.astimezone(zone).isoformat(),
                       "end_local_exclusive": end.astimezone(zone).isoformat()})
    return result


def select_training_zones(con, count: int) -> list[dict]:
    """Only training rows are eligible for ranking, including tie breaking."""
    if type(count) is not int or count <= 0:
        raise ValueError("zones.count must be a positive integer")
    rows = con.sql("""
        SELECT zone_id, MIN(borough), MIN(zone), SUM(pickup_count)::BIGINT AS training_pickups
        FROM labeled WHERE split = 'train'
        GROUP BY zone_id ORDER BY training_pickups DESC, zone_id ASC
    """).fetchall()
    if len(rows) < count:
        raise ValueError(f"Requested {count} zones but only {len(rows)} training candidates are available")
    return [
        {"rank": index + 1, "zone_id": row[0], "borough": row[1], "zone": row[2], "training_pickups": row[3]}
        for index, row in enumerate(rows[:count])
    ]


def _verified_inputs(config_path: Path, config: dict) -> tuple[dict, dict, list, list]:
    """Verify the preprocessing provenance and hourly files without reading raw trips."""
    report_path = storage_path(config_path, config, "reports") / "preprocessing-report.json"
    preprocessing = json.loads(report_path.read_text())
    months = sorted(config["data"]["months"])
    if (preprocessing["scope_borough"] != config["zones"]["borough"]
        or preprocessing["timezone"] != config["data"]["timezone"]
        or sorted(m["month"] for m in preprocessing["months"]) != months):
        raise ValueError("Configured months/borough/timezone differ from preprocessing; regenerate the intended source dataset")
    by_month = {m["month"]: m for m in preprocessing["months"]}
    ambiguity = config["data"].get("ambiguous_time_policy", "fail_month")
    if preprocessing.get("configuration", {}).get("data", {}).get("ambiguous_time_policy", "fail_month") != ambiguity:
        raise ValueError("Ambiguous-time policy differs from preprocessing")
    output_manifests = {item["file"]: item for item in preprocessing["outputs"]}
    processed = storage_path(config_path, config, "processed")
    inputs, calendar = [], []
    candidate_ids = None
    for month in months:
        entry = by_month[month]
        if not all(entry["checks"].values()) or not entry["coverage"]["manifest_verified"] or not entry["coverage"]["source_rows_reconciled"]:
            raise ValueError(f"Preprocessing reconciliation/coverage failed for {month}")
        _, _, expected_hours = month_hours(month, config["data"]["timezone"], ambiguity)
        quarantine = quarantined_hours(expected_hours)
        if (entry["coverage"]["expected_real_hours"] != len(expected_hours)
            or entry["coverage"]["observed_raw_hours"] != len(expected_hours)-len(quarantine)
            or entry["coverage"].get("quarantined_hours", []) != quarantine
            or entry["coverage"].get("expected_covered_hours", len(expected_hours)) != len(expected_hours)-len(quarantine)):
            raise ValueError(f"Unconfirmed source-hour coverage for {month}")
        ids = sorted(entry["hourly"]["zone_ids"])
        if (not ids or len(set(ids)) != len(ids) or any(type(i) is not int or i <= 0 or i in {264, 265} for i in ids)
            or entry["hourly"]["zones"] != len(ids)):
            raise ValueError(f"Invalid geographic candidate zone list for {month}")
        if candidate_ids is not None and candidate_ids != ids:
            raise ValueError("Candidate zone IDs must remain identical across source months")
        candidate_ids = ids
        path = processed / f"hourly-demand-{month}.parquet"
        manifest = output_manifests[path.name]
        if not path.is_file() or path.stat().st_size != manifest["size_bytes"] or sha256(path) != manifest["sha256"]:
            raise ValueError(f"Hourly source integrity check failed: {path}")
        inputs.append({"file": path.name, "size_bytes": path.stat().st_size, "sha256": manifest["sha256"]})
        calendar.extend(expected_hours)
    source = {"file": report_path.name, "sha256": sha256(report_path), "hourly_inputs": inputs}
    return preprocessing, source, calendar, candidate_ids


def _validate_grid(con, expected_rows: int, expected_candidates: int, borough: str) -> None:
    types = dict(zip(con.table("hourly").columns, map(str, con.table("hourly").types)))
    required = {"zone_id", "borough", "zone", "pickup_hour_utc", "pickup_hour_local", "utc_offset_minutes", "pickup_count"}
    if not required.issubset(types):
        raise ValueError("Hourly input is missing required columns")
    if types["pickup_count"] not in {"BIGINT", "INTEGER", "SMALLINT", "TINYINT", "UBIGINT", "UINTEGER"}:
        raise ValueError("Pickup counts must have an integer type")
    if types["zone_id"] not in {"BIGINT", "INTEGER", "SMALLINT", "TINYINT", "UINTEGER"}:
        raise ValueError("Zone IDs must have an integer type")
    if types["pickup_hour_utc"] != "TIMESTAMP" or types["pickup_hour_local"] != "TIMESTAMP":
        raise ValueError("Hourly timestamps must match the documented naive UTC/local schema")
    count_check = "pickup_count IS NULL OR pickup_count < 0"
    ambiguous_calendar = con.sql("SELECT COUNT(*) FROM (SELECT pickup_hour_local FROM calendar GROUP BY 1 HAVING COUNT(*)>1)").fetchall()[0][0]
    if ambiguous_calendar and "coverage_status" not in types:
        raise ValueError("Hourly grid requires coverage flags for ambiguous calendar hours")
    if "coverage_status" in types:
        count_check = """coverage_status IS NULL OR coverage_status NOT IN ('covered','ambiguous_local_time')
            OR (coverage_status='covered' AND (pickup_count IS NULL OR pickup_count<0))
            OR (coverage_status='ambiguous_local_time' AND pickup_count IS NOT NULL)"""
        # A NULL is permitted only for the two known folds, not an arbitrary gap.
        bad_coverage = con.sql("""SELECT COUNT(*) FROM hourly h WHERE
            (h.coverage_status='ambiguous_local_time') <> EXISTS (
                SELECT 1 FROM calendar c WHERE c.pickup_hour_local=h.pickup_hour_local
                GROUP BY c.pickup_hour_local HAVING COUNT(*)>1)""").fetchall()[0][0]
        if bad_coverage:
            raise ValueError("Hourly grid coverage flags do not match ambiguous calendar hours")
    invalid = con.execute(f"""
        SELECT COUNT(*) FROM hourly WHERE zone_id IS NULL OR zone IS NULL OR borough IS NULL
           OR borough <> ? OR pickup_hour_utc IS NULL OR pickup_hour_local IS NULL
           OR ({count_check}) OR utc_offset_minutes IS NULL
    """, [borough]).fetchall()[0][0]
    actual_rows = con.sql("SELECT COUNT(*) FROM hourly").fetchall()[0][0]
    duplicates = con.sql("SELECT COUNT(*) FROM (SELECT zone_id, pickup_hour_utc FROM hourly GROUP BY 1,2 HAVING COUNT(*) <> 1)").fetchall()[0][0]
    inconsistent = con.sql("SELECT COUNT(*) FROM (SELECT zone_id FROM hourly GROUP BY 1 HAVING COUNT(DISTINCT zone) <> 1 OR COUNT(DISTINCT borough) <> 1)").fetchall()[0][0]
    mismatch = con.sql("""
        SELECT COUNT(*) FROM hourly h
        LEFT JOIN calendar c ON h.pickup_hour_utc = c.pickup_hour_utc
        LEFT JOIN candidates z ON h.zone_id = z.zone_id
        WHERE c.pickup_hour_utc IS NULL OR z.zone_id IS NULL
           OR h.pickup_hour_local <> c.pickup_hour_local OR h.utc_offset_minutes <> c.utc_offset_minutes
    """).fetchall()[0][0]
    candidates = con.sql("SELECT COUNT(DISTINCT zone_id) FROM hourly").fetchall()[0][0]
    if invalid or duplicates or inconsistent or mismatch or actual_rows != expected_rows or candidates != expected_candidates:
        raise ValueError("Hourly grid has missing/duplicate keys, invalid counts/metadata, or inconsistent coverage")


def prepare_splits(config_path: Path) -> dict:
    config = load_config(config_path)
    zones = config["zones"]
    if zones.get("selection") != "training_pickup_volume" or zones.get("selection_tie_break") != "location_id_ascending":
        raise ValueError("Zone selection must use training_pickup_volume with location_id_ascending ties")
    _, provenance, calendar, candidates = _verified_inputs(config_path, config)
    hours = [hour[0] for hour in calendar]
    intervals = split_intervals(hours, config["splits"], config["data"]["timezone"])
    processed = storage_path(config_path, config, "processed")
    reports = storage_path(config_path, config, "reports")
    with (processed / ".preprocess.lock").open("a") as source_lock, (processed / ".split.lock").open("a") as lock:
        try:
            # Coordinate with the preprocessor, which holds the exclusive source lock.
            fcntl.flock(source_lock, fcntl.LOCK_SH | fcntl.LOCK_NB)
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            raise ValueError("A source-preprocessing or split-writing run is already active") from exc
        with tempfile.TemporaryDirectory(prefix=".split-", dir=processed) as temporary:
            stage = Path(temporary)
            with duckdb.connect() as con:
                con.execute("SET threads = 2")
                con.execute("SET memory_limit = '1GB'")
                con.read_parquet([str(processed / item["file"]) for item in provenance["hourly_inputs"]]).create_view("hourly")
                con.execute("CREATE TABLE calendar (pickup_hour_utc TIMESTAMP, pickup_hour_local TIMESTAMP, utc_offset_minutes SMALLINT, split VARCHAR)")
                assignments = [(*hour, interval["name"]) for interval in intervals for hour in calendar[interval["start_index_inclusive"]:interval["end_index_exclusive"]]]
                con.executemany("INSERT INTO calendar VALUES (?, ?, ?, ?)", assignments)
                con.execute("CREATE TABLE candidates (zone_id INTEGER)")
                con.executemany("INSERT INTO candidates VALUES (?)", [(candidate,) for candidate in candidates])
                _validate_grid(con, len(hours) * len(candidates), len(candidates), zones["borough"])
                con.sql("SELECT h.*, c.split FROM hourly h JOIN calendar c USING (pickup_hour_utc)").create_view("labeled")
                selected = select_training_zones(con, zones["count"])
                con.execute("CREATE TABLE selected (zone_id INTEGER)")
                con.executemany("INSERT INTO selected VALUES (?)", [(item["zone_id"],) for item in selected])
                con.sql("SELECT l.* FROM labeled l JOIN selected s USING (zone_id)").create_view("modeling")
                for interval in intervals:
                    count = con.execute("SELECT COUNT(*) FROM modeling WHERE split = ?", [interval["name"]]).fetchall()[0][0]
                    if count != interval["hours"] * len(selected):
                        raise ValueError("Selected zones are not present for every split hour")
                    interval["rows"] = count
                    con.sql(f"SELECT * FROM modeling WHERE split = '{interval['name']}' ORDER BY pickup_hour_utc, zone_id").write_parquet(str(stage / f"{interval['name']}.parquet"), compression="zstd")
                con.sql("SELECT * FROM modeling ORDER BY pickup_hour_utc, zone_id").write_parquet(str(stage / "modeling-hourly.parquet"), compression="zstd")
                con.sql("SELECT * FROM calendar ORDER BY pickup_hour_utc").write_parquet(str(stage / "split-hours.parquet"), compression="zstd")
                shared_hours = con.sql("SELECT COUNT(*) FROM (SELECT pickup_hour_utc FROM modeling GROUP BY 1 HAVING COUNT(DISTINCT split) <> 1)").fetchall()[0][0]
                if shared_hours:
                    raise ValueError("A forecast hour was assigned to multiple splits")
            # Detect any inputs/report changing after preflight and before publication.
            if sha256(reports / provenance["file"]) != provenance["sha256"] or any(sha256(processed / item["file"]) != item["sha256"] for item in provenance["hourly_inputs"]):
                raise ValueError("Preprocessing inputs changed during split preparation")
            outputs = [{"file": path.name, "size_bytes": path.stat().st_size, "sha256": sha256(path)} for path in sorted(stage.glob("*.parquet"))]
            zone_report = {
                "selection": "training_pickup_volume", "tie_break": "location_id_ascending",
                "training_interval": intervals[0], "source": provenance,
                "candidate_count": len(candidates), "selected_count": len(selected), "zones": selected,
            }
            write_json(stage / "selected-zones.json", zone_report)
            report = {
                "generated_at_utc": utc_now(), "pipeline_version": "chronological-splits-v1",
                "package_version": version("streamcast-capstone"), "duckdb_version": duckdb.__version__,
                "configuration": config, "source": provenance,
                "timezone": config["data"]["timezone"], "total_hours": len(hours),
                "candidate_zones": len(candidates), "selected_zone_ids_in_training_rank_order": [item["zone_id"] for item in selected],
                "total_selected_rows": len(hours) * len(selected), "splits": intervals,
                "rounding": ("Explicit configured UTC boundaries; no fraction rounding" if config["splits"]["method"] == "chronological_boundaries"
                             else "train_end=floor(N*train); validation_end=floor(N*(train+validation)); test gets the remainder"),
                "checks": {"hours_partitioned_exactly_once": sum(i["hours"] for i in intervals) == len(hours),
                           "all_zones_for_an_hour_share_split": shared_hours == 0,
                           "all_selected_zones_in_all_splits": all(i["rows"] == i["hours"] * len(selected) for i in intervals),
                           "selection_uses_training_only": True, "source_hashes_verified": True},
                "zone_selection_file": {"file": "selected-zones.json", "sha256": sha256(stage / "selected-zones.json")},
                "outputs": outputs,
                "notes": ["Boundaries are calculated from covered UTC hours before inspecting pickup volumes.",
                          "Only training demand ranks zones; validation/test totals are not used or reported for model decisions.",
                          "Zero-count rows are preserved. No new zero filling or random row split is performed.",
                          "All boundaries are half-open and apply before lag/rolling warm-up; later features must not move them.",
                          "Calendar labels use New York time; stored UTC timestamp columns remain timezone-naive UTC.",
                          "When expanding to Q1, define and version a new experiment; pilot boundaries and zone selection are developmental."],
            }
            for path in sorted(stage.glob("*.parquet")):
                path.replace(processed / path.name)
            (stage / "selected-zones.json").replace(reports / "selected-zones.json")
            write_json(reports / "split-report.json", report)
    return report

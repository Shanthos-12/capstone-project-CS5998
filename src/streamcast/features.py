"""Leakage-safe features aligned on elapsed UTC hours, never row position."""

import fcntl
from importlib.metadata import version
import json
from pathlib import Path
import tempfile

import duckdb

from streamcast.config import load_config, storage_path
from streamcast.ingestion import sha256, utc_now, write_json
from streamcast.splitting import _validate_grid


def feature_settings(config: dict) -> tuple[list[int], list[int]]:
    settings = config["features"]
    lags, windows = settings["lags_hours"], settings["rolling_windows_hours"]
    for name, values in [("lags_hours", lags), ("rolling_windows_hours", windows)]:
        if not values or len(values) != len(set(values)) or any(type(value) is not int or value <= 0 for value in values):
            raise ValueError(f"{name} must contain distinct positive integer hours")
    if settings.get("rolling_shift_hours") != 1:
        raise ValueError("Rolling windows must end at H-1 (rolling_shift_hours=1)")
    if settings.get("missing_history_policy", "retain_nulls_then_require_complete_history") != "retain_nulls_then_require_complete_history":
        raise ValueError("Unsupported missing-history policy; unavailable demand cannot be imputed as zero")
    if settings.get("coverage_history_policy", "required_features") not in {"required_features", "require_contiguous_lookback"}:
        raise ValueError("Unsupported coverage-history policy")
    return sorted(lags), sorted(windows)


def add_temporal_values(con, lags: list[int], windows: list[int], targets="observations", history="observations") -> list[str]:
    """Shared offline/serving kernel: targets need keys/calendar, never target counts."""
    if any(type(n) is not int or n <= 0 for n in lags + windows):
        raise ValueError("Feature periods must be positive integer hours")
    if not targets.isidentifier() or not history.isidentifier():
        raise ValueError("Internal feature view names must be identifiers")
    joins, expressions = [], []
    names = ["zone_id", "hour_of_day", "day_of_week", "is_weekend"]
    for lag in lags:
        joins.append(f"LEFT JOIN {history} h{lag} ON h{lag}.zone_id=t.zone_id AND h{lag}.pickup_hour_utc=t.pickup_hour_utc-INTERVAL '{lag} hours'")
        expressions.append(f"h{lag}.pickup_count AS lag_{lag}h")
        names.append(f"lag_{lag}h")
    for window in windows:
        joins.append(f"""LEFT JOIN LATERAL (
            SELECT COUNT(h.pickup_count) AS observed,AVG(h.pickup_count) AS mean_count
            FROM {history} h WHERE h.zone_id=t.zone_id
            AND h.pickup_hour_utc>=t.pickup_hour_utc-INTERVAL '{window} hours'
            AND h.pickup_hour_utc<t.pickup_hour_utc
        ) w{window} ON TRUE""")
        expressions.append(f"CASE WHEN w{window}.observed={window} THEN w{window}.mean_count ELSE NULL END AS rolling_mean_{window}h")
        names.append(f"rolling_mean_{window}h")
    has_hour_start = "hour_start" in con.table(targets).columns
    hour_alias = "" if has_hour_start else "t.pickup_hour_utc AS hour_start,"
    con.sql(f"""SELECT t.*,{hour_alias}
        EXTRACT(hour FROM t.pickup_hour_local)::SMALLINT AS hour_of_day,
        (EXTRACT(isodow FROM t.pickup_hour_local)-1)::SMALLINT AS day_of_week,
        (EXTRACT(isodow FROM t.pickup_hour_local)>=6) AS is_weekend,
        {', '.join(expressions)} FROM {targets} t {' '.join(joins)}""").create_view("feature_values", replace=True)
    return names


def add_feature_view(con, lags: list[int], windows: list[int], require_contiguous_history: bool = False) -> list[str]:
    """Input view: observations. Output view: forecast_features, with nulls retained."""
    has_hour_start = "hour_start" in con.table("observations").columns
    alias_check = " OR hour_start IS NULL OR hour_start<>pickup_hour_utc" if has_hour_start else ""
    count_check = "pickup_count IS NULL OR pickup_count < 0"
    if "coverage_status" in con.table("observations").columns:
        count_check = """coverage_status IS NULL OR coverage_status NOT IN ('covered','ambiguous_local_time')
            OR (coverage_status='covered' AND (pickup_count IS NULL OR pickup_count<0))
            OR (coverage_status='ambiguous_local_time' AND pickup_count IS NOT NULL)"""
    invalid = con.sql(f"""SELECT COUNT(*) FROM observations WHERE zone_id IS NULL
        OR pickup_hour_utc IS NULL OR ({count_check})
        OR pickup_hour_utc <> date_trunc('hour',pickup_hour_utc){alias_check}""").fetchall()[0][0]
    duplicates = con.sql("SELECT COUNT(*) FROM (SELECT zone_id,pickup_hour_utc FROM observations GROUP BY 1,2 HAVING COUNT(*)<>1)").fetchall()[0][0]
    if invalid or duplicates:
        raise ValueError("Feature input requires unique, whole-hour zone/time keys and observed nonnegative counts")
    names = add_temporal_values(con, lags, windows)
    ready = " AND ".join(f"{name} IS NOT NULL" for name in names) + " AND pickup_count IS NOT NULL"
    if require_contiguous_history:
        lookback = max(lags + windows)
        ready += f""" AND (SELECT COUNT(h.pickup_count) FROM observations h
            WHERE h.zone_id=feature_values.zone_id
              AND h.pickup_hour_utc>=feature_values.pickup_hour_utc-INTERVAL '{lookback} hours'
              AND h.pickup_hour_utc<feature_values.pickup_hour_utc)={lookback}"""
    con.sql(f"SELECT *,({ready}) AS feature_ready FROM feature_values").create_view("forecast_features", replace=True)
    return names


def generate_features(config_path: Path) -> dict:
    config = load_config(config_path)
    lags, windows = feature_settings(config)
    processed, reports = storage_path(config_path, config, "processed"), storage_path(config_path, config, "reports")
    split_path, zone_path = reports / "split-report.json", reports / "selected-zones.json"
    split = json.loads(split_path.read_text())
    selected = json.loads(zone_path.read_text())
    if (sorted(config["data"]["months"]) != sorted(split["configuration"]["data"]["months"])
        or config["zones"] != split["configuration"]["zones"] or config["splits"] != split["configuration"]["splits"]
        or config["data"]["timezone"] != split["timezone"]
        or config["data"].get("ambiguous_time_policy", "fail_month") != split["configuration"]["data"].get("ambiguous_time_policy", "fail_month")):
        raise ValueError("Feature configuration differs from saved split/zone definitions")
    if sha256(zone_path) != split["zone_selection_file"]["sha256"]:
        raise ValueError("Selected-zone fingerprint differs from split definitions")
    ids = [row["zone_id"] for row in selected["zones"]]
    if ids != split["selected_zone_ids_in_training_rank_order"] or len(ids) != len(set(ids)):
        raise ValueError("Selected-zone list is inconsistent")
    manifests = {item["file"]: item for item in split["outputs"]}
    inputs = [manifests[name] for name in ["modeling-hourly.parquet", "split-hours.parquet"]]
    for item in inputs:
        path = processed / item["file"]
        if not path.is_file() or path.stat().st_size != item["size_bytes"] or sha256(path) != item["sha256"]:
            raise ValueError(f"Feature input integrity check failed: {path}")
    source = {"split_report_sha256": sha256(split_path), "selected_zones_sha256": sha256(zone_path), "inputs": inputs}
    with (processed / ".split.lock").open("a") as source_lock, (processed / ".features.lock").open("a") as lock:
        try:
            fcntl.flock(source_lock, fcntl.LOCK_SH | fcntl.LOCK_NB)
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            raise ValueError("A split writer or feature writer is already active") from exc
        with tempfile.TemporaryDirectory(prefix=".features-", dir=processed) as temporary:
            stage = Path(temporary)
            with duckdb.connect() as con:
                con.execute("SET threads=2")
                con.execute("SET memory_limit='1GB'")
                con.read_parquet(str(processed / "modeling-hourly.parquet")).create_view("hourly")
                con.read_parquet(str(processed / "split-hours.parquet")).create_view("calendar")
                con.execute("CREATE TABLE candidates(zone_id INTEGER)")
                con.executemany("INSERT INTO candidates VALUES (?)", [(i,) for i in ids])
                _validate_grid(con, split["total_hours"]*len(ids), len(ids), config["zones"]["borough"])
                bad_labels = con.sql("SELECT COUNT(*) FROM hourly h JOIN calendar c USING(pickup_hour_utc) WHERE h.split IS NULL OR h.split<>c.split").fetchall()[0][0]
                if bad_labels:
                    raise ValueError("Feature inputs disagree on chronological split labels")
                con.sql("SELECT * FROM hourly").create_view("observations")
                names = add_feature_view(con, lags, windows, config["features"].get("coverage_history_policy") == "require_contiguous_lookback")
                con.sql("SELECT * FROM forecast_features ORDER BY pickup_hour_utc,zone_id").write_parquet(str(stage / "features-all.parquet"), compression="zstd")
                rows_by_split = []
                for interval in split["splits"]:
                    name = interval["name"]
                    if name not in {"train", "validation", "test"}:
                        raise ValueError("Unexpected split name")
                    total, eligible, unavailable_targets = con.execute("SELECT COUNT(*),COUNT(*) FILTER(WHERE feature_ready),COUNT(*) FILTER(WHERE pickup_count IS NULL) FROM forecast_features WHERE split=?", [name]).fetchall()[0]
                    if total != interval["rows"]:
                        raise ValueError("Features changed the split row count")
                    con.sql(f"SELECT * FROM forecast_features WHERE split='{name}' AND feature_ready ORDER BY pickup_hour_utc,zone_id").write_parquet(str(stage / f"features-{name}.parquet"), compression="zstd")
                    rows_by_split.append({"split": name, "all_rows": total, "eligible_rows": eligible,
                                          "unavailable_target_rows": unavailable_targets, "missing_history_rows": total-eligible-unavailable_targets,
                                          "start_utc_inclusive": interval["start_utc_inclusive"], "end_utc_exclusive": interval["end_utc_exclusive"]})
                nulls = {name: con.sql(f"SELECT COUNT(*) FROM forecast_features WHERE {name} IS NULL").fetchall()[0][0] for name in names}
            if (sha256(split_path) != source["split_report_sha256"] or sha256(zone_path) != source["selected_zones_sha256"]
                or any(sha256(processed / item["file"]) != item["sha256"] for item in inputs)):
                raise ValueError("Feature sources changed during generation")
            outputs = [{"file": path.name, "size_bytes": path.stat().st_size, "sha256": sha256(path)} for path in sorted(stage.glob("*.parquet"))]
            report = {"generated_at_utc": utc_now(), "pipeline_version": "elapsed-hour-features-v1", "package_version": version("streamcast-capstone"),
                      "duckdb_version": duckdb.__version__, "configuration": config, "source": source,
                      "selected_zone_ids": ids, "split_boundaries": split["splits"], "feature_columns": names,
                      "categorical_features": ["zone_id"], "target": "pickup_count", "forecast_time": "hour_start (UTC, naive storage)",
                      "lags_elapsed_hours": lags, "rolling_windows_previous_hours": windows, "rolling_shift_hours": 1,
                      "splits": rows_by_split, "null_counts_retained_in_full_dataset": nulls, "outputs": outputs,
                      "notes": ["No model training, encoders, scalers or imputers are fitted.",
                                "Zone ID remains an integer with categorical intent declared for Milestone 3.",
                                "Features use only same-zone observations strictly before H. Current/future counts are targets only.",
                                "Rolling means require every previous clock hour in their window; unavailable history remains null.",
                                "Unavailable targets are never eligible. require_contiguous_lookback additionally requires every prior hour through the longest lag/window; required_features preserves the legacy feature-specific policy.",
                                "All rows and nulls remain in features-all; feature split files require complete history without moving split boundaries.",
                                "Daily/weekly lags mean 24/168 elapsed UTC hours, not necessarily the same local clock hour across DST.",
                                "Rolling one-hour-ahead evaluation assumes completed earlier pickup counts are available before forecasting; later rows may use earlier observed validation/test counts.",
                                "Public monthly files support offline replay, not a live production data feed."]}
            for path in stage.glob("*.parquet"):
                path.replace(processed / path.name)
            write_json(reports / "feature-report.json", report)
    return report

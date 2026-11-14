"""Training-only EDA. No shared, validation or test Parquet is opened."""

import csv
from datetime import datetime, timedelta, timezone
import fcntl
from importlib.metadata import version
import json
from pathlib import Path
import platform
import shutil
import tempfile
from zoneinfo import ZoneInfo

import duckdb

from streamcast.config import load_config, storage_path
from streamcast.ingestion import sha256, utc_now, write_json

WEEKDAYS = ["Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday", "Sunday"]


def records(con, query: str) -> list[dict]:
    result = con.sql(query)
    columns = result.columns
    return [dict(zip(columns, row)) for row in result.fetchall()]


def training_input(config_path: Path, config: dict, con) -> dict:
    reports = storage_path(config_path, config, "reports")
    split_path, selected_path = reports / "split-report.json", reports / "selected-zones.json"
    report = json.loads(split_path.read_text())
    selected = json.loads(selected_path.read_text())
    if sha256(selected_path) != report["zone_selection_file"]["sha256"]:
        raise ValueError("Selected-zone definition differs from the saved split report")
    original = report["configuration"]
    if (sorted(config["data"]["months"]) != sorted(original["data"]["months"])
        or config["data"]["timezone"] != report["timezone"]
        or config["zones"] != original["zones"] or config["splits"] != original["splits"]):
        raise ValueError("EDA configuration differs from the saved split/zone definitions")
    interval = next(item for item in report["splits"] if item["name"] == "train")
    ids = [item["zone_id"] for item in selected["zones"]]
    if (selected["training_interval"] != interval or ids != report["selected_zone_ids_in_training_rank_order"]
        or len(ids) != len(set(ids)) or len(ids) != config["zones"]["count"]):
        raise ValueError("Selected zones or training boundaries are inconsistent")
    path = storage_path(config_path, config, "processed") / "train.parquet"
    expected = next(item for item in report["outputs"] if item["file"] == "train.parquet")
    if not path.is_file() or path.stat().st_size != expected["size_bytes"] or sha256(path) != expected["sha256"]:
        raise ValueError("Training Parquet differs from its saved size/checksum")
    # The only dataset EDA opens. Held-out datasets are not even hashed.
    con.read_parquet(str(path)).create_view("training")
    types = dict(zip(con.table("training").columns, map(str, con.table("training").types)))
    required = {"zone_id", "zone", "borough", "split", "pickup_hour_utc", "pickup_hour_local", "utc_offset_minutes", "pickup_count"}
    if (not required.issubset(types) or types["pickup_count"] not in {"BIGINT", "INTEGER"}
        or types["pickup_hour_utc"] != "TIMESTAMP" or types["pickup_hour_local"] != "TIMESTAMP"):
        raise ValueError("Training schema violates the integer-count and naive UTC/local contract")
    start = datetime.fromisoformat(interval["start_utc_inclusive"])
    end = datetime.fromisoformat(interval["end_utc_exclusive"])
    if start.utcoffset() != timedelta(0) or end.utcoffset() != timedelta(0) or end - start != timedelta(hours=interval["hours"]):
        raise ValueError("Training boundaries must be explicit UTC and match the saved hour count")
    zone = ZoneInfo(report["timezone"])
    calendar = []
    for index in range(interval["hours"]):
        utc = start + timedelta(hours=index)
        local = utc.astimezone(zone)
        calendar.append((utc.replace(tzinfo=None), local.replace(tzinfo=None), int(local.utcoffset().total_seconds() // 60)))
    con.execute("CREATE TABLE expected_hours (utc TIMESTAMP, local TIMESTAMP, offset_minutes SMALLINT)")
    con.executemany("INSERT INTO expected_hours VALUES (?, ?, ?)", calendar)
    con.execute("CREATE TABLE expected_zones (id INTEGER, zone VARCHAR, borough VARCHAR, training_pickups BIGINT)")
    con.executemany("INSERT INTO expected_zones VALUES (?, ?, ?, ?)", [(z["zone_id"], z["zone"], z["borough"], z["training_pickups"]) for z in selected["zones"]])
    bad = con.sql("""
        SELECT COUNT(*) FROM training t
        LEFT JOIN expected_hours h ON t.pickup_hour_utc=h.utc
        LEFT JOIN expected_zones z ON t.zone_id=z.id
        WHERE t.split IS NULL OR t.split <> 'train' OR h.utc IS NULL OR z.id IS NULL
           OR t.pickup_count IS NULL OR t.pickup_count < 0
           OR t.pickup_hour_local IS NULL OR t.pickup_hour_local <> h.local
           OR t.utc_offset_minutes IS NULL OR t.utc_offset_minutes <> h.offset_minutes
           OR t.zone IS NULL OR t.zone <> z.zone OR t.borough IS NULL OR t.borough <> z.borough
    """).fetchall()[0][0]
    rows = con.sql("SELECT COUNT(*) FROM training").fetchall()[0][0]
    duplicates = con.sql("SELECT COUNT(*) FROM (SELECT zone_id,pickup_hour_utc FROM training GROUP BY 1,2 HAVING COUNT(*) <> 1)").fetchall()[0][0]
    mismatch = con.sql("""
        SELECT COUNT(*) FROM expected_zones z LEFT JOIN (
            SELECT zone_id,SUM(pickup_count) AS total FROM training GROUP BY 1
        ) t ON z.id=t.zone_id WHERE t.total IS NULL OR z.training_pickups <> t.total
    """).fetchall()[0][0]
    if bad or duplicates or mismatch or rows != interval["hours"] * len(ids) or rows != interval["rows"]:
        raise ValueError("Training data violates saved boundaries, zone totals, grid or train-only labels")
    return {"training_interval": interval, "selected_zone_ids": ids, "timezone": report["timezone"],
            "sources": {"train": expected, "split_report_sha256": sha256(split_path), "selected_zones_sha256": sha256(selected_path)}}


def analyze_training(config_path: Path) -> dict:
    """Exposure-aware training statistics; plotting libraries are not required here."""
    config = load_config(config_path)
    with duckdb.connect() as con:
        con.execute("SET threads=2")
        con.execute("SET memory_limit='1GB'")
        provenance = training_input(config_path, config, con)
        con.sql("""SELECT pickup_hour_utc,pickup_hour_local,utc_offset_minutes,
                   SUM(pickup_count)::BIGINT AS total_pickups,COUNT(*) AS zone_count
                   FROM training GROUP BY 1,2,3""").create_view("hourly_totals")
        overall = records(con, """SELECT COUNT(*) AS rows,COUNT(DISTINCT zone_id) AS zones,
            COUNT(DISTINCT pickup_hour_utc) AS hours,SUM(pickup_count)::BIGINT AS pickups,
            MIN(pickup_count) AS minimum,MAX(pickup_count) AS maximum,AVG(pickup_count) AS mean,
            MEDIAN(pickup_count) AS median,QUANTILE_CONT(pickup_count,.95) AS p95,
            COUNT(*) FILTER(WHERE pickup_count=0) AS zero_rows,
            COUNT(*) FILTER(WHERE pickup_count=0)::DOUBLE/COUNT(*) AS zero_fraction FROM training""")[0]
        queries = {
            "hourly_totals": "SELECT * FROM hourly_totals ORDER BY pickup_hour_utc",
            "hour_of_day": "SELECT EXTRACT(hour FROM pickup_hour_local)::INTEGER AS hour,COUNT(*) AS observed_hours,AVG(total_pickups) AS mean_total_pickups FROM hourly_totals GROUP BY 1 ORDER BY 1",
            "weekday": "SELECT EXTRACT(isodow FROM pickup_hour_local)::INTEGER AS weekday,COUNT(*) AS observed_hours,AVG(total_pickups) AS mean_total_pickups FROM hourly_totals GROUP BY 1 ORDER BY 1",
            "weekend": "SELECT (EXTRACT(isodow FROM pickup_hour_local)>=6) AS is_weekend,COUNT(*) AS observed_hours,AVG(total_pickups) AS mean_total_pickups FROM hourly_totals GROUP BY 1 ORDER BY 1",
            "zone_hour": "SELECT zone_id,MIN(zone) AS zone,EXTRACT(hour FROM pickup_hour_local)::INTEGER AS hour,COUNT(*) AS observed_hours,AVG(pickup_count) AS mean_pickups FROM training GROUP BY 1,3 ORDER BY zone_id,hour",
            "weekday_hour": "SELECT EXTRACT(isodow FROM pickup_hour_local)::INTEGER AS weekday,EXTRACT(hour FROM pickup_hour_local)::INTEGER AS hour,COUNT(*) AS observed_hours,AVG(total_pickups) AS mean_total_pickups FROM hourly_totals GROUP BY 1,2 ORDER BY 1,2",
            "daily": "SELECT CAST(pickup_hour_local AS DATE) AS date,COUNT(*) AS observed_hours,SUM(total_pickups)::BIGINT AS total_pickups,AVG(total_pickups) AS mean_pickups_per_observed_hour FROM hourly_totals GROUP BY 1 ORDER BY 1",
            "zones": "SELECT zone_id,MIN(zone) AS zone,COUNT(*) AS observed_hours,SUM(pickup_count)::BIGINT AS total_pickups,AVG(pickup_count) AS mean,MEDIAN(pickup_count) AS median,QUANTILE_CONT(pickup_count,.25) AS q1,QUANTILE_CONT(pickup_count,.75) AS q3,QUANTILE_CONT(pickup_count,.95) AS p95,MIN(pickup_count) AS minimum,MAX(pickup_count) AS maximum,COUNT(*) FILTER(WHERE pickup_count=0) AS zero_hours FROM training GROUP BY 1 ORDER BY total_pickups DESC,zone_id",
            "count_frequencies": "SELECT pickup_count,COUNT(*) AS zone_hours FROM training GROUP BY 1 ORDER BY 1",
            "zone_count_frequencies": "SELECT zone_id,pickup_count,COUNT(*) AS zone_hours FROM training GROUP BY 1,2 ORDER BY 1,2",
            "unusual_zone_hours": """WITH bounds AS (
                SELECT zone_id,QUANTILE_CONT(pickup_count,.25) AS q1,QUANTILE_CONT(pickup_count,.75) AS q3 FROM training GROUP BY 1)
                SELECT t.zone_id,t.zone,t.pickup_hour_utc,t.pickup_hour_local,t.pickup_count,
                       b.q3+1.5*(b.q3-b.q1) AS upper_fence
                FROM training t JOIN bounds b USING(zone_id) WHERE t.pickup_count>b.q3+1.5*(b.q3-b.q1)
                ORDER BY t.pickup_count DESC,t.pickup_hour_utc,t.zone_id""",
        }
        tables = {name: records(con, query) for name, query in queries.items()}
    for row in tables["weekday"] + tables["weekday_hour"]:
        row["weekday_name"] = WEEKDAYS[row["weekday"] - 1]
    zone = ZoneInfo(provenance["timezone"])
    for row in tables["daily"]:
        midnight = datetime.combine(row["date"], datetime.min.time()).replace(tzinfo=zone)
        next_midnight = datetime.combine(row["date"] + timedelta(days=1), datetime.min.time()).replace(tzinfo=zone)
        row["expected_calendar_hours"] = int((next_midnight.astimezone(timezone.utc) - midnight.astimezone(timezone.utc)).total_seconds() // 3600)
        row["partial_day"] = row["observed_hours"] < row["expected_calendar_hours"]
    summary = {**provenance, "overall": overall,
        "scope": "Training split and frozen selected zones only; not all Manhattan/NYC demand",
        "peak_mean_local_hour": max(tables["hour_of_day"], key=lambda row: row["mean_total_pickups"]),
        "highest_mean_weekday": max(tables["weekday"], key=lambda row: row["mean_total_pickups"]),
        "partial_local_days": [row for row in tables["daily"] if row["partial_day"]],
        "unusual_zone_hours": {"count": len(tables["unusual_zone_hours"]), "rule": "Per-zone training Q3 + 1.5*IQR upper fence; flags are not errors or automatic exclusions"},
        "notes": ["Averages use observed hours; exposure and partial days are reported, not padded.",
                  "A partial day also changes its weekday's mix of hours; weekday means are descriptive and not adjusted for that composition.",
                  "No new zero filling, outlier removal or zone reselection occurs.",
                  "Validation/test/shared datasets are not opened or hashed.",
                  "January–March covers only one quarter; it cannot establish annual seasonality or behavior in other seasons.",
                  "Results describe training-selected busy zones and are not citywide estimates or causal claims."]}
    return {"summary": summary, "tables": tables}


def write_tables(directory: Path, tables: dict) -> None:
    directory.mkdir(parents=True, exist_ok=True)
    for name, rows in tables.items():
        with (directory / f"{name}.csv").open("w", newline="") as handle:
            fields = list(rows[0]) if rows else ["zone_id", "zone", "pickup_hour_utc", "pickup_hour_local", "pickup_count", "upper_fence"]
            writer = csv.DictWriter(handle, fieldnames=fields)
            writer.writeheader()
            writer.writerows(rows)


def run_eda(config_path: Path) -> dict:
    from streamcast.eda_plots import render_charts, write_report
    config = load_config(config_path)
    artifacts = storage_path(config_path, config, "artifacts")
    if not artifacts.is_relative_to(config_path.resolve().parent.parent / "artifacts"):
        raise ValueError("EDA must use the repository's Git-ignored artifacts directory")
    analysis = analyze_training(config_path)
    artifacts.mkdir(parents=True, exist_ok=True)
    processed = storage_path(config_path, config, "processed")
    with (processed / ".split.lock").open("a") as source_lock, (artifacts / ".eda.lock").open("a") as lock:
        try:
            fcntl.flock(source_lock, fcntl.LOCK_SH | fcntl.LOCK_NB)
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            raise ValueError("Another split-writing or EDA run is active") from exc
        with tempfile.TemporaryDirectory(prefix=".eda-", dir=artifacts) as temporary:
            stage = Path(temporary)
            write_tables(stage / "tables", analysis["tables"])
            charts = render_charts(stage / "charts", analysis)
            write_report(stage, analysis, charts)
            manifest = {"generated_at_utc": utc_now(), "pipeline_version": "training-eda-v1",
                "python_version": platform.python_version(),
                "duckdb_version": duckdb.__version__, "matplotlib_version": version("matplotlib"),
                "plotting_dependencies": {name: version(name) for name in ["matplotlib", "numpy", "contourpy", "cycler", "fonttools", "kiwisolver", "pillow", "pyparsing", "python-dateutil"]},
                "summary": analysis["summary"],
                "files": [{"file": str(path.relative_to(stage)), "sha256": sha256(path), "size_bytes": path.stat().st_size}
                          for path in sorted(stage.rglob("*")) if path.is_file()]}
            sources = analysis["summary"]["sources"]
            reports = storage_path(config_path, config, "reports")
            if (sha256(processed / "train.parquet") != sources["train"]["sha256"]
                or sha256(reports / "split-report.json") != sources["split_report_sha256"]
                or sha256(reports / "selected-zones.json") != sources["selected_zones_sha256"]):
                raise ValueError("Training inputs or definitions changed during EDA")
            write_json(stage / "manifest.json", manifest)
            target, backup = artifacts / "eda", artifacts / ".eda-previous"
            if backup.exists():
                raise ValueError("A previous EDA backup exists; inspect it before replacing outputs")
            if target.exists():
                target.replace(backup)
            try:
                stage.replace(target)
            except OSError:
                if backup.exists():
                    backup.replace(target)
                raise
            if backup.exists():
                shutil.rmtree(backup)
    return {"output_directory": str(artifacts / "eda"), "summary": analysis["summary"]}

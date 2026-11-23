"""Historical replay without HTTP, target observations, retraining or feature caches."""

from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from importlib.metadata import version
import json
import logging
from pathlib import Path
from threading import Lock
from zoneinfo import ZoneInfo

import duckdb
import numpy as np

from streamcast.config import load_config, storage_path
from streamcast.features import add_temporal_values, feature_settings
from streamcast.ingestion import sha256
from streamcast.modelling import TEMPORAL, SPATIAL, matrix
from streamcast.spatial import add_spatial_view


class PredictionError(Exception):
    def __init__(self, code, message, status=503, details=None):
        super().__init__(message)
        self.code, self.message, self.status = code, message, status
        self.details = details or {}


def signature(path):
    stat = path.stat()
    return stat.st_dev, stat.st_ino, stat.st_size, stat.st_mtime_ns


def utc(value):
    parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if parsed.tzinfo is None or parsed.utcoffset() != timedelta(0):
        raise ValueError("Artifact timestamps must be explicit UTC")
    return parsed.astimezone(timezone.utc)


def validate_hour(hour):
    if (not isinstance(hour, datetime) or hour.tzinfo is None or hour.utcoffset() != timedelta(0)
        or hour.minute or hour.second or hour.microsecond):
        raise PredictionError("invalid_forecast_hour", "Use an hour-aligned ISO-8601 UTC timestamp.", 422)
    return hour.astimezone(timezone.utc)


@dataclass
class ModelBundle:
    model: object
    model_id: str
    names: list[str]
    mapping: dict
    adjacency: dict | None
    lags: list[int]
    windows: list[int]
    schema_version: str
    training_start: datetime
    training_end: datetime
    files: dict
    threads: int = 2

    def check_files(self):
        try:
            if any(signature(Path(path)) != saved for path, saved in self.files.items()):
                raise OSError("Artifact replaced")
        except OSError as exc:
            raise PredictionError("artifacts_changed", "Required model or data files changed or disappeared; restart after restoring them.") from exc


class ParquetHistory:
    """Immutable processed source; a fresh bounded DuckDB context per request."""
    def __init__(self, path, start, end, zone_names, timezone_name="America/New_York"):
        self.path = Path(path)
        self.start, self.end = start, end
        self.zone_names = dict(zone_names)
        self.timezone = ZoneInfo(timezone_name)
        self.identity = signature(self.path)

    def check_file(self):
        try:
            if signature(self.path) != self.identity:
                raise OSError("History replaced")
        except OSError as exc:
            raise PredictionError("history_unavailable", "The verified history source changed or disappeared; restore it and restart.") from exc

    def features_at(self, hour, zones, lags, windows, adjacency=None):
        hour = validate_hour(hour)
        if not self.start <= hour < self.end:
            raise PredictionError("outside_coverage", "Forecast hour is outside the historical source coverage.", 422)
        lookback = max([*lags, *windows, 1])
        if hour-timedelta(hours=lookback) < self.start:
            raise PredictionError("insufficient_history", "This covered hour lacks the required feature warm-up history.", 409)
        required = set(zones)
        if adjacency is not None:
            required.update(n for z in zones for n in adjacency["neighbours"][str(z)])
        start, stop = (hour-timedelta(hours=lookback)).replace(tzinfo=None), hour.replace(tzinfo=None)
        self.check_file()
        try:
            with duckdb.connect() as con:
                con.execute("SET threads=2")
                con.execute("SET memory_limit='256MB'")
                con.read_parquet(str(self.path)).filter(
                    f"pickup_hour_utc>=TIMESTAMP '{start.isoformat()}' AND pickup_hour_utc<TIMESTAMP '{stop.isoformat()}' "
                    f"AND zone_id IN ({','.join(str(z) for z in sorted(required))})"
                ).project("zone_id,pickup_hour_utc,pickup_count").create_view("observations")
                con.execute("CREATE TABLE targets(zone_id INTEGER,pickup_hour_utc TIMESTAMP,pickup_hour_local TIMESTAMP)")
                local = hour.astimezone(self.timezone).replace(tzinfo=None)
                con.executemany("INSERT INTO targets VALUES (?,?,?)", [(z,stop,local) for z in zones])
                add_temporal_values(con, lags, windows, targets="targets")
                view = "feature_values"
                if adjacency is not None:
                    con.sql("SELECT * FROM feature_values").create_view("temporal")
                    add_spatial_view(con, adjacency)
                    view = "spatial_features"
                relation = con.sql(f"SELECT * FROM {view} ORDER BY zone_id")
                result = [dict(zip(relation.columns, row)) for row in relation.fetchall()]
        except (duckdb.Error, OSError) as exc:
            raise PredictionError("history_unavailable", "The verified history source cannot be queried.") from exc
        self.check_file()
        by_id = {r["zone_id"]: r for r in result}
        if set(by_id) != set(zones):
            raise PredictionError("insufficient_history", "History does not cover all requested zones.", 409)
        return [by_id[z] for z in zones]


class Predictor:
    def __init__(self, bundle, history):
        self.bundle, self.history = bundle, history
        self.zones = sorted(history.zone_names)
        self.lock = Lock()

    def ready(self):
        self.bundle.check_files()
        self.history.check_file()

    def features(self, hour, zone_ids=None):
        self.ready()
        zones = self.zones if zone_ids is None else zone_ids
        if (not zones or len(zones) != len(set(zones))
            or any(type(z) is not int or z not in self.zones for z in zones)):
            raise PredictionError("invalid_zones", "Select distinct supported zone IDs; the selection cannot be empty.", 422)
        rows = self.history.features_at(hour, zones, self.bundle.lags, self.bundle.windows, self.bundle.adjacency)
        if any(r.get(name) is None for r in rows for name in self.bundle.names):
            raise PredictionError("insufficient_history", "Required lag, rolling or neighbouring-zone history is missing.", 409)
        return rows

    def predict(self, hour, zone_ids=None):
        hour = validate_hour(hour)
        rows = self.features(hour, zone_ids)
        try:
            values = matrix(rows, self.bundle.names, self.bundle.mapping)
            with self.lock:
                predicted = np.asarray(self.bundle.model.predict(values, num_threads=self.bundle.threads), dtype=float)
        except Exception as exc:
            logging.getLogger(__name__).exception("Selected model prediction failed")
            raise PredictionError("prediction_failed", "The selected model could not generate a forecast.") from exc
        if predicted.shape != (len(rows),) or not np.isfinite(predicted).all() or (predicted<0).any():
            raise PredictionError("invalid_model_output", "The selected model did not produce valid nonnegative forecasts.")
        self.ready()
        return {"forecast_start":hour, "forecast_end":hour+timedelta(hours=1), "timezone":"UTC",
                "model_id":self.bundle.model_id, "mode":"historical_replay",
                "latest_observation_hour_used":hour-timedelta(hours=1),
                "predictions":[{"zone_id":r["zone_id"],"zone_name":self.history.zone_names[r["zone_id"]],
                                "predicted_pickups":float(p)} for r,p in zip(rows,predicted)]}

    def hotspots(self, hour, k=5):
        if type(k) is not int or not 1 <= k <= len(self.zones):
            raise PredictionError("invalid_k", f"K must be between 1 and {len(self.zones)}.", 422)
        forecast = self.predict(hour)
        ranked = sorted(forecast.pop("predictions"), key=lambda r:(-r["predicted_pickups"],r["zone_id"]))[:k]
        return {**forecast,"k":k,"zone_universe_size":len(self.zones),
                "hotspots":[dict(row,rank=i+1) for i,row in enumerate(ranked)]}

    def metadata(self):
        self.ready()
        return {"model_id":self.bundle.model_id,"feature_schema_version":self.bundle.schema_version,
                "features":self.bundle.names,"training_start":self.bundle.training_start,"training_end":self.bundle.training_end,
                "forecast_horizon_hours":1,"mode":"historical_replay","timezone":"UTC","calendar_timezone":"America/New_York",
                "source_start":self.history.start,"available_forecast_start":self.history.start+timedelta(hours=max([*self.bundle.lags,*self.bundle.windows,1])),
                "available_forecast_end_exclusive":self.history.end,"supported_zone_count":len(self.zones),
                "prediction_policy":"nonnegative_fractional_poisson_no_clipping"}


def _verified(path, expected):
    if path.stat().st_size != expected["size_bytes"] or sha256(path) != expected["sha256"]:
        raise ValueError("Artifact integrity mismatch")


def load_predictor(config_path):
    """Validate the minimal serving bundle; never load target/features/prediction files."""
    try:
        return _load_predictor(Path(config_path))
    except (OSError, ValueError, KeyError, TypeError, StopIteration, ImportError, duckdb.Error) as exc:
        logging.getLogger(__name__).exception("Prediction initialization failed")
        raise PredictionError("artifacts_unavailable", "Required model, metadata or historical data are missing or incompatible.") from exc


def _load_predictor(config_path):
    import lightgbm as lgb
    config = load_config(config_path)
    name = config["modelling"]["run_name"]
    if not name or Path(name).name != name:
        raise ValueError("Invalid experiment name")
    directory = storage_path(config_path,config,"artifacts")/"experiments"/name
    freeze_path = directory/"freeze.json"
    freeze = json.loads(freeze_path.read_text())
    if config != freeze["configuration"]:
        raise ValueError("Configuration differs from selected experiment")
    for package in ["duckdb","lightgbm","numpy","scipy"]:
        if version(package) != freeze["versions"][package]:
            raise ValueError("Model runtime version differs from frozen experiment")
    report = freeze["feature_report"]
    if report["pipeline_version"] != "elapsed-hour-features-v1" or report["target"] != "pickup_count":
        raise ValueError("Unsupported preprocessing schema")
    model_id = freeze["selected_model"]
    if model_id not in {"lightgbm_temporal","lightgbm_spatial"}:
        raise ValueError("Unsupported selected model")
    chosen = min(freeze["models"],key=lambda n:(freeze["validation_metrics"][n]["overall"]["mae"],n!="lightgbm_temporal"))
    if chosen != model_id:
        raise ValueError("Selection does not match frozen validation rule")
    model_meta = freeze["models"][model_id]
    if (model_meta["parameters"]["objective"] != "poisson"
        or model_meta["prediction_policy"] != "Poisson nonnegative fractional forecasts; no clipping"):
        raise ValueError("Unsupported prediction policy")
    model_name = model_meta["model_file"]
    if Path(model_name).name != model_name:
        raise ValueError("Invalid model file identity")
    required = [freeze_path,directory/"feature-schema.json",directory/model_name]
    for path in required[1:]:
        _verified(path,freeze["artifacts"][path.name])
    if sha256(directory/model_name) != model_meta["model_sha256"]:
        raise ValueError("Model fingerprint differs from metadata")
    schema = json.loads((directory/"feature-schema.json").read_text())
    names = TEMPORAL+(SPATIAL if model_id=="lightgbm_spatial" else [])
    if schema != freeze["schema"] or schema["temporal_features"] != TEMPORAL or model_meta["features"] != names:
        raise ValueError("Feature schema/order mismatch")
    zones = sorted(report["selected_zone_ids"])
    expected_mapping = {str(z):i for i,z in enumerate(zones)}
    if (len(zones) != len(set(zones)) or schema["zone_mapping"] != expected_mapping
        or schema["categorical_features"] != ["zone_id"] or schema["unknown_category_policy"] != "refuse_unknown_zone"
        or schema["matrix_dtype"] != "float64; zone_id contains contiguous integer categorical codes"
        or schema["missing_policy"] != "fixed M2 complete-history eligibility; no imputation; no extra spatial row dropping"):
        raise ValueError("Unsupported categorical preprocessing")
    lags, windows = feature_settings(config)
    if [f"lag_{n}h" for n in lags]+[f"rolling_mean_{n}h" for n in windows] != TEMPORAL[4:]:
        raise ValueError("Unsupported historical features")
    adjacency = None
    if model_id=="lightgbm_spatial":
        path = directory/"adjacency.json"
        _verified(path,freeze["artifacts"][path.name]);required.append(path)
        adjacency = json.loads(path.read_text())
        graph = adjacency["neighbours"]
        if (schema["spatial_features"] != SPATIAL or set(graph)!=set(expected_mapping)
            or adjacency["scope"]!="selected_modelled_zones_only"):
            raise ValueError("Spatial schema/cohort differs")
        for zone, ns in graph.items():
            if (int(zone) in ns or len(ns)!=len(set(ns)) or not set(ns).issubset(zones)
                or any(int(zone) not in graph[str(n)] for n in ns)):
                raise ValueError("Invalid spatial graph")
    source = storage_path(config_path,config,"processed")/"modeling-hourly.parquet"
    expected_source = next(v for p,v in freeze["inputs"].items() if Path(p).name==source.name)
    _verified(source,expected_source);required.append(source)
    first, last = report["split_boundaries"][0],report["split_boundaries"][-1]
    start,end = utc(first["start_utc_inclusive"]),utc(last["end_utc_exclusive"])
    expected_hours = int((end-start).total_seconds()/3600)
    with duckdb.connect() as con:
        con.read_parquet(str(source)).create_view("history")
        types = dict(zip(con.table("history").columns,map(str,con.table("history").types)))
        if types.get("zone_id") not in {"INTEGER","BIGINT"} or types.get("pickup_count") not in {"INTEGER","BIGINT"} or types.get("pickup_hour_utc")!="TIMESTAMP":
            raise ValueError("Historical source schema is incompatible")
        n,h,lo,hi,bad = con.sql("""SELECT COUNT(*),COUNT(DISTINCT pickup_hour_utc),MIN(pickup_hour_utc),MAX(pickup_hour_utc),
            COUNT(*) FILTER(WHERE zone_id IS NULL OR pickup_count IS NULL OR pickup_count<0 OR pickup_hour_utc IS NULL OR pickup_hour_utc<>date_trunc('hour',pickup_hour_utc)) FROM history""").fetchall()[0]
        duplicate = con.sql("SELECT COUNT(*) FROM (SELECT zone_id,pickup_hour_utc FROM history GROUP BY 1,2 HAVING COUNT(*)<>1)").fetchall()[0][0]
        labels = con.sql("SELECT zone_id,MIN(zone),COUNT(DISTINCT zone),COUNT(*) FROM history GROUP BY 1").fetchall()
    if (bad or duplicate or n!=expected_hours*len(zones) or h!=expected_hours
        or lo!=start.replace(tzinfo=None) or hi!=(end-timedelta(hours=1)).replace(tzinfo=None)
        or sorted(r[0] for r in labels)!=zones or any(not r[1] or r[2]!=1 or r[3]!=expected_hours for r in labels)):
        raise ValueError("Historical source coverage/cohort is incomplete")
    model = lgb.Booster(model_file=str(directory/model_name))
    if model.feature_name()!=names or model.num_trees()!=model_meta["selected_iteration"]:
        raise ValueError("Booster is incompatible with selected feature/iteration metadata")
    files = {str(p):signature(p) for p in required}
    bundle = ModelBundle(model,f"{name}/{model_id}",names,schema["zone_mapping"],adjacency,lags,windows,
                         report["pipeline_version"],utc(first["start_utc_inclusive"]),utc(first["end_utc_exclusive"]),files)
    history = ParquetHistory(source,start,end,{r[0]:r[1] for r in labels},config["data"]["timezone"])
    predictor = Predictor(bundle,history)
    predictor.ready()
    return predictor

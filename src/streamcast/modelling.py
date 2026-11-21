"""Train/validation selection, an immutable freeze, then held-out evaluation."""

from contextlib import contextmanager
from datetime import datetime
import fcntl
from importlib.metadata import PackageNotFoundError, version
import json
import math
from pathlib import Path
import re
import subprocess
import sys
import tempfile
import time

import duckdb

from streamcast.config import load_config, storage_path
from streamcast.evaluation import baseline_predictions, evaluate
from streamcast.ingestion import sha256, utc_now, write_json
from streamcast.spatial import add_spatial_view, build_adjacency


TEMPORAL = ["zone_id", "hour_of_day", "day_of_week", "is_weekend", "lag_1h", "lag_2h",
            "lag_24h", "lag_168h", "rolling_mean_3h", "rolling_mean_6h", "rolling_mean_24h"]
SPATIAL = ["neighbour_count", "neighbour_sum_1h", "neighbour_mean_1h"]


def code_identity():
    root = Path(__file__).parent
    return {p.name: sha256(p) for p in sorted(root.glob("*.py"))}


def git_identity():
    def git(*args):
        result = subprocess.run(["git", *args], capture_output=True, text=True, check=False)
        return result.stdout.strip() if result.returncode == 0 else None
    status = git("status", "--porcelain")
    return {"revision": git("rev-parse", "HEAD"), "working_tree_modified": bool(status) if status is not None else None,
            "status_at_training": status}


def settings(config):
    s = config["modelling"]
    if not re.fullmatch(r"[A-Za-z0-9_-]+", s["run_name"]):
        raise ValueError("run_name must be a simple directory name")
    for key in ("num_boost_round", "early_stopping_rounds", "num_leaves", "min_data_in_leaf", "num_threads"):
        if type(s[key]) is not int or s[key] < 1:
            raise ValueError(f"{key} must be a positive integer")
    if not 0 < s["learning_rate"] <= 1:
        raise ValueError("learning_rate must be in (0,1]")
    if s["num_leaves"] < 2:
        raise ValueError("num_leaves must be at least 2")
    if not s["peak_hours"] or len(set(s["peak_hours"])) != len(s["peak_hours"]) or any(type(h) is not int or not 0 <= h <= 23 for h in s["peak_hours"]):
        raise ValueError("peak_hours must be distinct local hours")
    if config["evaluation"]["ranking_tie_break"] != "location_id_ascending" or config["evaluation"]["wape_zero_denominator"] != "undefined":
        raise ValueError("Unsupported ranking/WAPE policy")
    return s


def matrix(rows, names, mapping):
    import numpy as np
    values = []
    for row in rows:
        if str(row["zone_id"]) not in mapping:
            raise ValueError("Unknown zone category; predictions outside frozen cohort are refused")
        if any(row.get(n) is None for n in names):
            raise ValueError("Unavailable model history; no silent row dropping")
        value = [mapping[str(row[n])] if n == "zone_id" else float(row[n]) for n in names]
        if not all(math.isfinite(v) for v in value):
            raise ValueError("Unavailable/nonfinite model history; no silent row dropping")
        values.append(value)
    return np.array(values, dtype=np.float64)


def _fingerprints(paths):
    return {str(p.resolve()): {"size_bytes": p.stat().st_size, "sha256": sha256(p)} for p in paths}


def _check_fingerprints(fingerprints):
    for name, saved in fingerprints.items():
        path = Path(name)
        if not path.is_file() or path.stat().st_size != saved["size_bytes"] or sha256(path) != saved["sha256"]:
            raise ValueError(f"Frozen input/artifact changed: {name}")


def verify_preparation(config_path, config):
    processed = storage_path(config_path, config, "processed")
    reports = storage_path(config_path, config, "reports")
    feature = json.loads((reports / "feature-report.json").read_text())
    split = json.loads((reports / "split-report.json").read_text())
    for part in ("data", "zones", "splits", "features"):
        if config[part] != feature["configuration"][part]:
            raise ValueError(f"Modelling configuration changes saved {part}")
    if (sha256(reports/"split-report.json") != feature["source"]["split_report_sha256"]
        or sha256(reports/"selected-zones.json") != feature["source"]["selected_zones_sha256"]
        or feature["split_boundaries"] != split["splits"]
        or feature["feature_columns"] != TEMPORAL):
        raise ValueError("Saved feature/split/schema definitions disagree")
    files = [reports/"feature-report.json", reports/"split-report.json", reports/"selected-zones.json",
             reports/"preprocessing-report.json", reports/"coverage-report.json"]
    if not json.loads((reports/"coverage-report.json").read_text())["complete"]:
        raise ValueError("Source coverage is incomplete")
    for item in feature["outputs"] + feature["source"]["inputs"]:
        path = processed/item["file"]
        if path.stat().st_size != item["size_bytes"] or sha256(path) != item["sha256"]:
            raise ValueError(f"Milestone 2 input integrity failed: {path}")
        files.append(path)
    return feature, _fingerprints(files)


def validation_baselines(config_path):
    """Useful local-only development checkpoint without model dependencies."""
    config = load_config(config_path)
    feature, inputs = verify_preparation(config_path, config)
    rows = load_rows(storage_path(config_path, config, "processed"), "validation", feature)
    methods = baseline_predictions(rows)
    expected = next(r["hours"] for r in feature["split_boundaries"] if r["name"] == "validation")
    results = evaluate(rows, methods, feature["selected_zone_ids"], settings(config)["peak_hours"], config["evaluation"]["top_k"], expected)
    destination = storage_path(config_path, config, "artifacts")/"baseline-development"/"validation"
    save_predictions(destination, rows, methods)
    save_metrics(destination, results)
    write_json(destination/"provenance.json", {"generated_at_utc": utc_now(), "inputs": inputs, "split": "validation",
               "configuration": config, "coverage": feature["splits"], "code_sha256": code_identity(),
               "versions": {name: version(name) for name in ["streamcast-capstone", "duckdb"]},
               "note": "Development baselines only; test targets were not opened."})
    return {"directory": str(destination), "metrics": results}


def load_rows(processed, split, feature_report, adjacency=None):
    if split not in {"train", "validation", "test"}:
        raise ValueError("Unexpected modelling split")
    interval = next(r for r in feature_report["split_boundaries"] if r["name"] == split)
    end = datetime.fromisoformat(interval["end_utc_exclusive"]).replace(tzinfo=None)
    start = datetime.fromisoformat(interval["start_utc_inclusive"]).replace(tzinfo=None)
    with duckdb.connect() as con:
        con.execute("SET threads=2")
        con.read_parquet(str(processed/f"features-{split}.parquet")).create_view("temporal")
        view = "temporal"
        if adjacency is not None:
            # Explicit clock cutoff: development never materialises held-out observations.
            con.read_parquet(str(processed/"modeling-hourly.parquet")).filter(f"pickup_hour_utc < TIMESTAMP '{end.isoformat()}'").create_view("observations")
            add_spatial_view(con, adjacency)
            view = "spatial_features"
        relation = con.sql(f"SELECT * FROM {view} ORDER BY hour_start,zone_id")
        rows = [dict(zip(relation.columns, r)) for r in relation.fetchall()]
    expected = next(r for r in feature_report["splits"] if r["split"] == split)["eligible_rows"]
    if not rows or len(rows) != expected:
        raise ValueError("Prepared feature eligibility differs from manifest")
    keys = [(r["hour_start"], r["zone_id"]) for r in rows]
    if len(keys) != len(set(keys)):
        raise ValueError("Duplicate forecast target keys")
    zones = set(feature_report["selected_zone_ids"])
    for row in rows:
        if (row["split"] != split or not start <= row["hour_start"] < end or row["zone_id"] not in zones
            or row["hour_start"] != row["pickup_hour_utc"] or not row["feature_ready"]
            or row["pickup_count"] < 0 or int(row["pickup_count"]) != row["pickup_count"]):
            raise ValueError("Invalid target, zone, timestamp or split")
    return rows


def fit_model(train, validation, names, mapping, config):
    import lightgbm as lgb
    s = settings(config)
    params = {"objective": "poisson", "metric": "l1", "learning_rate": s["learning_rate"],
              "num_leaves": s["num_leaves"], "min_data_in_leaf": s["min_data_in_leaf"],
              "num_threads": s["num_threads"], "seed": config["project"]["random_seed"],
              "deterministic": True, "force_col_wise": True, "verbosity": -1}
    xtrain, xvalid = matrix(train, names, mapping), matrix(validation, names, mapping)
    dataset = lgb.Dataset(xtrain, label=[r["pickup_count"] for r in train], feature_name=names, categorical_feature=["zone_id"])
    valid = lgb.Dataset(xvalid, label=[r["pickup_count"] for r in validation], reference=dataset)
    started = time.perf_counter()
    model = lgb.train(params, dataset, num_boost_round=s["num_boost_round"], valid_sets=[valid], valid_names=["validation"],
                      callbacks=[lgb.early_stopping(s["early_stopping_rounds"], first_metric_only=True, verbose=False)])
    elapsed = time.perf_counter()-started
    prediction = model.predict(xvalid, num_iteration=model.best_iteration, num_threads=s["num_threads"]).tolist()
    metrics = {"parameters": params, "selected_iteration": model.best_iteration, "training_seconds": elapsed,
               "num_boost_round": s["num_boost_round"], "early_stopping_rounds": s["early_stopping_rounds"],
               "early_stopping_metric": "validation MAE", "prediction_policy": "Poisson nonnegative fractional forecasts; no clipping"}
    return model, prediction, metrics


def save_predictions(directory, rows, methods):
    directory.mkdir(parents=True, exist_ok=True)
    with duckdb.connect() as con:
        con.execute("CREATE TABLE predictions(hour_start TIMESTAMP,zone_id INTEGER,actual_count BIGINT,forecast DOUBLE,model_id VARCHAR)")
        for name, predictions in methods.items():
            con.executemany("INSERT INTO predictions VALUES (?,?,?,?,?)", [
                (r["hour_start"], r["zone_id"], r["pickup_count"], float(p), name) for r, p in zip(rows, predictions)])
        ordered = con.sql("SELECT * FROM predictions ORDER BY model_id,hour_start,zone_id")
        ordered.write_parquet(str(directory/"predictions.parquet"), compression="zstd")
        ordered.write_csv(str(directory/"predictions.csv"), header=True)


def save_metrics(directory, results):
    import csv
    write_json(directory/"metrics.json", results)
    with (directory/"comparison.csv").open("w", newline="") as handle:
        writer = csv.writer(handle)
        rank_keys = [k for k in next(iter(results.values()))["ranking"] if k.startswith(("precision_at_", "recall_at_"))]
        writer.writerow(["model", "rows", "mae", "rmse", "wape_fraction", "equal_zone_mae", *rank_keys])
        for name, result in results.items():
            m, rank = result["overall"], result["ranking"]
            writer.writerow([name, m["rows"], m["mae"], m["rmse"], m["wape"], result["equal_weight_zone"]["mae"],
                             next(v for k,v in rank.items() if k.startswith("precision_at_")), next(v for k,v in rank.items() if k.startswith("recall_at_"))])


@contextmanager
def experiment_lock(config_path, config):
    parent = storage_path(config_path, config, "artifacts")/"experiments"
    parent.mkdir(parents=True, exist_ok=True)
    with (parent/".experiment.lock").open("a") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            raise ValueError("Another experiment is active") from exc
        yield parent/settings(config)["run_name"]


def train_experiment(config_path):
    config = load_config(config_path)
    s = settings(config)
    try:
        import lightgbm  # noqa: F401
    except ImportError as exc:
        raise ValueError("LightGBM is missing; follow the documented user installation commands") from exc
    with experiment_lock(config_path, config) as destination:
        if destination.exists():
            raise ValueError("Experiment already frozen; preserve its history. Use evaluate or explicitly identify a new experiment in run_name")
        # Changing the name is not a way to hide earlier test exposure.
        history = sorted(str(p) for p in destination.parent.glob("*/test-access.json"))
        feature, inputs = verify_preparation(config_path, config)
        zones = feature["selected_zone_ids"]
        if not 0 < config["evaluation"]["top_k"] <= len(zones):
            raise ValueError("top_k exceeds frozen zone count")
        mapping = {str(z): i for i, z in enumerate(sorted(zones))}
        processed = storage_path(config_path, config, "processed")
        adjacency = None
        spatial_status = "disabled_in_configuration"
        if s["spatial"]:
            boundary = (config_path.resolve().parent/s["boundary_file"]).resolve()
            if boundary.is_file() and boundary.with_suffix(boundary.suffix+".acquired-at.txt").is_file():
                try:
                    adjacency = build_adjacency(boundary, zones, s["boundary_url"])
                except ImportError as exc:
                    raise ValueError("Shapely is missing; follow documented installation commands") from exc
                inputs.update(_fingerprints([boundary, boundary.with_suffix(boundary.suffix+".acquired-at.txt")]))
                spatial_status = "completed"
            else:
                spatial_status = "unfinished_missing_boundary_or_acquisition_timestamp"
        train = load_rows(processed, "train", feature, adjacency)
        validation = load_rows(processed, "validation", feature, adjacency)
        methods = baseline_predictions(validation)
        schema = {"temporal_features": TEMPORAL, "spatial_features": SPATIAL, "zone_mapping": mapping,
                  "categorical_features": ["zone_id"], "unknown_category_policy": "refuse_unknown_zone",
                  "matrix_dtype": "float64; zone_id contains contiguous integer categorical codes",
                  "missing_policy": "fixed M2 complete-history eligibility; no imputation; no extra spatial row dropping"}
        with tempfile.TemporaryDirectory(prefix=".training-", dir=destination.parent) as temp:
            stage = Path(temp)/"run"
            stage.mkdir()
            model_metadata = {}
            for name, names in [("lightgbm_temporal", TEMPORAL)] + ([("lightgbm_spatial", TEMPORAL+SPATIAL)] if adjacency is not None else []):
                model, prediction, metadata = fit_model(train, validation, names, mapping, config)
                path = stage/f"{name}.txt"
                model.save_model(str(path), num_iteration=model.best_iteration)
                import lightgbm as lgb
                import numpy as np
                loaded = lgb.Booster(model_file=str(path))
                np.testing.assert_allclose(loaded.predict(matrix(validation, names, mapping), num_threads=s["num_threads"]), prediction, rtol=0, atol=1e-12)
                methods[name] = prediction
                metadata.update({"features": names, "importance_gain": dict(zip(names, model.feature_importance(importance_type="gain").tolist())),
                                 "importance_split": dict(zip(names, model.feature_importance(importance_type="split").tolist())),
                                 "model_file": path.name, "model_sha256": sha256(path)})
                model_metadata[name] = metadata
            expected = next(r["hours"] for r in feature["split_boundaries"] if r["name"] == "validation")
            results = evaluate(validation, methods, zones, s["peak_hours"], config["evaluation"]["top_k"], expected)
            selected = min(model_metadata, key=lambda name: (results[name]["overall"]["mae"], name != "lightgbm_temporal"))
            save_predictions(stage/"validation", validation, methods)
            save_metrics(stage/"validation", results)
            from streamcast.model_plots import diagnostics
            diagnostics(stage/"validation", validation, methods, results, model_metadata, zones[:3])
            if adjacency is not None:
                write_json(stage/"adjacency.json", adjacency)
            write_json(stage/"feature-schema.json", schema)
            _check_fingerprints(inputs)
            freeze = {"frozen_at_utc": utc_now(), "configuration": config, "configuration_file_sha256": sha256(config_path),
                      "inputs": inputs, "code_sha256": code_identity(), "git": git_identity(),
                      "python_version": sys.version,
                      "versions": {name: version(name) for name in ["streamcast-capstone", "duckdb", "numpy", "lightgbm", "scipy", "matplotlib"] + (["shapely"] if adjacency is not None else [])},
                      "feature_report": feature, "schema": schema, "models": model_metadata,
                      "selected_model": selected, "selection_rule": "minimum validation MAE among LightGBM variants; temporal wins exact ties",
                      "spatial_status": spatial_status, "prior_test_reports": history,
                      "protocol": {"mode": "rolling_one_hour_ahead_fixed_training_only_parameters", "wape_unit": "fraction",
                                   "peak_local_hours": s["peak_hours"], "test_access": "not evaluated before this freeze",
                                   "refit": False, "same_rows_for_all_methods": True},
                      "coverage": {"splits": feature["splits"], "missing_predictions": 0},
                      "validation_metrics": results}
            freeze["source_data_identities"] = json.loads((storage_path(config_path, config, "reports")/"preprocessing-report.json").read_text()).get("source_manifests", {})
            write_report(stage/"report.md", freeze, results, "validation")
            freeze["artifacts"] = {str(p.relative_to(stage)): {"size_bytes": p.stat().st_size, "sha256": sha256(p)}
                                   for p in sorted(stage.rglob("*")) if p.is_file()}
            write_json(stage/"freeze.json", freeze)
            stage.rename(destination)
        return {"directory": str(destination), "selected_model": selected, "spatial_status": spatial_status, "metrics": results}


def evaluate_experiment(config_path):
    config = load_config(config_path)
    with experiment_lock(config_path, config) as directory:
        frozen_path = directory/"freeze.json"
        freeze = json.loads(frozen_path.read_text())
        if config != freeze["configuration"] or code_identity() != freeze["code_sha256"]:
            raise ValueError("Configuration or implementation differs from frozen experiment")
        for package, saved_version in freeze["versions"].items():
            try:
                current_version = version(package)
            except PackageNotFoundError as exc:
                raise ValueError(f"Frozen dependency is missing: {package}") from exc
            if current_version != saved_version:
                raise ValueError(f"Dependency differs from frozen experiment: {package}")
        _check_fingerprints(freeze["inputs"])
        _check_fingerprints({str(directory/p): v for p,v in freeze["artifacts"].items()})
        if (directory/"test/report.json").exists():
            previous = json.loads((directory/"test/report.json").read_text())
            if previous["freeze_sha256"] != sha256(frozen_path):
                raise ValueError("Final-test history disagrees with freeze")
            _check_fingerprints({str(directory/"test"/p): v for p,v in previous["artifacts"].items()})
            return previous
        # Mark access before opening targets: a failed evaluation remains in the history.
        access = directory/"test-access.json"
        if access.exists():
            raise ValueError("A prior final-test attempt did not finish. Preserve test-access.json and investigate before any explicit recovery")
        import lightgbm as lgb
        import matplotlib  # Check required diagnostics dependency before marking target access.
        write_json(access, {"access_started_at_utc": utc_now(), "freeze_sha256": sha256(frozen_path)})
        adjacency = json.loads((directory/"adjacency.json").read_text()) if (directory/"adjacency.json").exists() else None
        rows = load_rows(storage_path(config_path, config, "processed"), "test", freeze["feature_report"], adjacency)
        methods = baseline_predictions(rows)
        for name, metadata in freeze["models"].items():
            model = lgb.Booster(model_file=str(directory/metadata["model_file"]))
            methods[name] = model.predict(matrix(rows, metadata["features"], freeze["schema"]["zone_mapping"]), num_threads=settings(config)["num_threads"]).tolist()
        expected = next(r["hours"] for r in freeze["feature_report"]["split_boundaries"] if r["name"] == "test")
        results = evaluate(rows, methods, freeze["feature_report"]["selected_zone_ids"], settings(config)["peak_hours"], config["evaluation"]["top_k"], expected)
        with tempfile.TemporaryDirectory(prefix=".evaluation-", dir=directory) as temp:
            stage = Path(temp)/"test"
            save_predictions(stage, rows, methods)
            save_metrics(stage, results)
            from streamcast.model_plots import diagnostics
            diagnostics(stage, rows, methods, results, freeze["models"], freeze["feature_report"]["selected_zone_ids"][:3])
            write_report(stage/"report.md", freeze, results, "test")
            report = {"evaluated_at_utc": utc_now(), "freeze_sha256": sha256(frozen_path), "selected_model": freeze["selected_model"],
                      "metrics": results, "selection_changed_after_test": False,
                      "artifacts": {str(p.relative_to(stage)): {"size_bytes": p.stat().st_size, "sha256": sha256(p)} for p in sorted(stage.rglob("*")) if p.is_file()}}
            write_json(stage/"report.json", report)
            _check_fingerprints(freeze["inputs"])
            stage.rename(directory/"test")
        return report


def write_report(path, freeze, results, period):
    lines = [f"# StreamCast {period} experiment", "", f"Frozen selected model: **{freeze['selected_model']}** (validation MAE; no refit).",
             f"Spatial status: {freeze['spatial_status']}.", "", "| Method | MAE | RMSE | WAPE (fraction) | Precision@k / Recall@k |", "|---|---:|---:|---:|---:|"]
    for name, result in results.items():
        m = result["overall"]
        rank = next(v for k,v in result["ranking"].items() if k.startswith("precision_at_"))
        wape = f"{m['wape']:.6f}" if m['wape'] is not None else "undefined"
        lines.append(f"| {name} | {m['mae']:.4f} | {m['rmse']:.4f} | {wape} | {rank} |")
    if "lightgbm_spatial" in results:
        delta = results["lightgbm_spatial"]["overall"]["mae"]-results["lightgbm_temporal"]["overall"]["mae"]
        lines += ["", f"Spatial minus temporal MAE: {delta:+.6f} (negative means spatial helps)."]
    lines += ["", "All methods use identical complete-history targets; per-zone/hour/day-type/peak slices and equal-weight zone metrics are in metrics.json.",
              "Ranking uses complete frozen-zone hours, descending forecast/count then ascending zone ID. Precision and recall coincide because both sets have k zones.",
              "Peak hours were configured before test access. WAPE is undefined for zero actual totals; such zones are counted separately in equal-zone summaries.",
              "Daily/weekly baselines use 24/168 elapsed UTC hours, which may differ from local clock matching across DST.",
              "Prior observed counts may enter later forecasts; fitted parameters remain fixed. Public monthly files support retrospective replay, not a live feed.",
              "Three months, busy training-selected Manhattan zones and imperfect vendor reporting limit generalisation. Pickups proxy activity, not unmet demand, shortages or optimal repositioning.",
              "Feature importance describes model associations, not causation. Representative zones are the three largest training-volume zones; no test-based selection.",
              f"Prior completed test reports when freezing this run: {freeze['prior_test_reports']}", ""]
    path.write_text("\n".join(lines))

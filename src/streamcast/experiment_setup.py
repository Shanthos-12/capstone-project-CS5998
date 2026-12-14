"""Local-only experiment specification and checkpoint integrity verification."""

from importlib.metadata import distributions
import json
import os
from pathlib import Path
import platform
import tempfile

from streamcast.config import load_config, storage_path
from streamcast.features import feature_settings
from streamcast.ingestion import sha256, utc_now, write_json
from streamcast.preprocessing import month_hours, verify_local_source
from streamcast.splitting import split_intervals
from streamcast.time_contract import quarantined_hours, validate_timestamp_policy


def initialize_experiment(config_path: Path) -> dict:
    """Save a write-once definition without processing trips or inspecting targets."""
    config = load_config(config_path)
    if "experiment" not in config:
        raise ValueError("An explicit experiment definition is required")
    validate_timestamp_policy(config["data"])
    lags, windows = feature_settings(config)
    if config["data"]["ambiguous_time_policy"] == "quarantine_hours" and config["features"].get("coverage_history_policy") != "require_contiguous_lookback":
        raise ValueError("Quarantine experiment requires contiguous history eligibility")
    definition_path = storage_path(config_path, config, "artifacts") / "experiment-definition.json"
    digest = sha256(config_path)
    if definition_path.exists():
        saved = json.loads(definition_path.read_text())
        if saved["configuration_sha256"] != digest:
            raise ValueError("Experiment definition already exists with a different configuration; use a new experiment ID and isolated paths")
        return saved
    calendars, timeline = [], []
    for month in sorted(config["data"]["months"]):
        hours = month_hours(month, config["data"]["timezone"], config["data"]["ambiguous_time_policy"])[2]
        quarantine = quarantined_hours(hours)
        calendars.append({"month": month, "real_hours": len(hours), "quarantined_hours": quarantine,
                          "potentially_covered_hours": len(hours)-len(quarantine)})
        timeline.extend(row[0] for row in hours)
    intervals = split_intervals(timeline, config["splits"], config["data"]["timezone"])
    raw = storage_path(config_path, config, "raw")
    sources = [(raw / "taxi_zone_lookup.csv", config["sources"]["zone_lookup_url"], "lookup")]
    sources.extend((raw / f"yellow_tripdata_{month}.parquet", config["sources"]["trip_url_template"].format(month=month), "trips") for month in sorted(config["data"]["months"]))
    inventory = []
    for path, url, kind in sources:
        row = {"path": str(path), "source_url": url, "status": "missing"}
        if path.exists():
            # Full hash and schema/row-count validation, never a target distribution.
            row.update(status="verified", manifest=verify_local_source(path, url, kind))
        inventory.append(row)
    source_root = Path(__file__).parent
    result = {"created_at_utc": utc_now(), "experiment_id": config["experiment"]["id"],
              "status": "defined_not_run", "configuration": config, "configuration_sha256": digest,
              "source_code_sha256": {p.name: sha256(p) for p in sorted(source_root.glob("*.py"))},
              "environment": {"python": platform.python_version(), "platform": platform.platform(),
                              "packages": sorted([{"name": d.metadata["Name"], "version": d.version} for d in distributions()], key=lambda d: d["name"].lower())},
              "calendar": calendars, "split_boundaries": intervals, "maximum_lookback_hours": max(lags+windows),
              "source_inventory_at_definition": inventory,
              "missing_sources": [row["path"] for row in inventory if row["status"] == "missing"],
              "notes": ["Definition and source metadata only; no expanded preprocessing, training or final-test evaluation has run.",
                        "Calendar coverage is planned, not confirmed ingestion coverage. Missing sources cannot be zero-filled.",
                        "This is write-once; later availability is checked by coverage, without changing this record.",
                        "The existing Q1 test was exposed. New test outcomes are reserved for final assessment.",
                        "The candidate-fit budget is a planning limit; training automation does not enforce it yet."]}
    definition_path.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix=".definition-", dir=definition_path.parent) as temporary:
        staged = Path(temporary) / "definition.json"
        write_json(staged, result)
        # Atomic, exclusive publication: a concurrent setup cannot replace a definition.
        os.link(staged, definition_path)
    return result


def verify_checkpoint(snapshot: Path) -> dict:
    """Verify the preserved copies and original Q1/raw files without changing them."""
    manifest_path = snapshot / "manifest.json"
    if sha256(manifest_path) != (snapshot / "manifest.sha256").read_text().split()[0]:
        raise ValueError("Checkpoint manifest checksum mismatch")
    manifest = json.loads(manifest_path.read_text())
    original = Path(manifest["original_root"])
    checked = 0
    for item in manifest["files"]:
        relative = Path(item["path"])
        if relative.is_absolute() or ".." in relative.parts:
            raise ValueError("Invalid checkpoint relative path")
        paths = [snapshot / "files" / relative]
        if (relative == Path("configs/q1-2025.toml") or any(relative.is_relative_to(prefix) for prefix in
            [Path("artifacts/q1-2025"), Path("data/processed/q1-2025"), Path("docs/reports/q1-2025")])):
            paths.append(original / relative)
        for path in paths:
            if not path.is_file() or path.stat().st_size != item["size_bytes"] or sha256(path) != item["sha256"]:
                raise ValueError(f"Checkpoint file differs or is missing: {path}")
            checked += 1
    for item in manifest["raw_inputs_in_place"]:
        relative = Path(item["path"])
        if relative.is_absolute() or ".." in relative.parts:
            raise ValueError("Invalid raw-input relative path")
        path = original / relative
        if not path.is_file() or path.stat().st_size != item["size_bytes"] or sha256(path) != item["sha256"]:
            raise ValueError(f"Raw checkpoint input differs or is missing: {path}")
        checked += 1
    return {"verified": True, "files_checked": checked, "manifest_sha256": sha256(manifest_path)}

"""Shared configuration loading and paths relative to the TOML file."""

from datetime import datetime
from pathlib import Path
import hashlib
import json
import tomllib
import re


def load_config(path: Path) -> dict:
    with path.open("rb") as handle:
        config = tomllib.load(handle)
    months = config["data"]["months"]
    if not months or len(months) != len(set(months)):
        raise ValueError("data.months must contain distinct YYYY-MM values")
    for month in months:
        if datetime.strptime(month, "%Y-%m").strftime("%Y-%m") != month:
            raise ValueError(f"Invalid month: {month!r}; expected YYYY-MM")
    if "experiment" in config:
        validate_experiment_paths(path, config)
        definition = storage_path(path, config, "artifacts") / "experiment-definition.json"
        if definition.exists() and json.loads(definition.read_text())["configuration_sha256"] != hashlib.sha256(path.read_bytes()).hexdigest():
            raise ValueError("Experiment definition already exists with a different configuration; use a new experiment ID and isolated paths")
    return config


def storage_path(path: Path, config: dict, name: str) -> Path:
    return (path.resolve().parent / config["storage"][name]).resolve()


def validate_experiment_paths(path: Path, config: dict) -> None:
    """New experiment writers must not overlap protected checkpoint outputs/raw data."""
    experiment = config["experiment"]
    if not re.fullmatch(r"[A-Za-z0-9_-]+", experiment["id"]):
        raise ValueError("experiment.id must be a simple directory name")
    protected_configs = experiment.get("protected_configs", [])
    if not protected_configs:
        raise ValueError("A new experiment must declare protected checkpoint configurations")
    outputs = [storage_path(path, config, name) for name in ["processed", "reports", "artifacts"]]
    protected = [storage_path(path, config, "raw")]
    for name in protected_configs:
        source = (path.resolve().parent / name).resolve()
        with source.open("rb") as handle:
            old = tomllib.load(handle)
        protected.extend(storage_path(source, old, key) for key in ["raw", "processed", "reports", "artifacts"])
    for i, output in enumerate(outputs):
        for other in protected + outputs[:i]:
            if output == other or output in other.parents or other in output.parents:
                raise ValueError(f"Experiment output overlaps a protected or other output path: {output} / {other}")

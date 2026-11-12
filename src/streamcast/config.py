"""Shared configuration loading and paths relative to the TOML file."""

from datetime import datetime
from pathlib import Path
import tomllib


def load_config(path: Path) -> dict:
    with path.open("rb") as handle:
        config = tomllib.load(handle)
    months = config["data"]["months"]
    if not months or len(months) != len(set(months)):
        raise ValueError("data.months must contain distinct YYYY-MM values")
    for month in months:
        if datetime.strptime(month, "%Y-%m").strftime("%Y-%m") != month:
            raise ValueError(f"Invalid month: {month!r}; expected YYYY-MM")
    return config


def storage_path(path: Path, config: dict, name: str) -> Path:
    return (path.resolve().parent / config["storage"][name]).resolve()

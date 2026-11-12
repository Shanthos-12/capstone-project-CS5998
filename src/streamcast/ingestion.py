"""Repeatable, validated downloads. Raw files are never overwritten on reuse."""

import csv
from datetime import datetime, timezone
import fcntl
import hashlib
import json
from pathlib import Path
import shutil
import subprocess

import duckdb


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for block in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def write_json(path: Path, value: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(path.name + ".tmp")
    temporary.write_text(json.dumps(value, indent=2, default=str) + "\n")
    temporary.replace(path)


def read_lookup(path: Path) -> list[dict]:
    with path.open(newline="", encoding="utf-8-sig") as handle:
        reader = csv.DictReader(handle)
        required = {"LocationID", "Borough", "Zone", "service_zone"}
        if not required.issubset(reader.fieldnames or []):
            raise ValueError("Zone lookup is missing required CSV columns")
        records = list(reader)
    ids = [int(row["LocationID"]) for row in records]
    if not ids or len(ids) != len(set(ids)) or min(ids) <= 0:
        raise ValueError("Zone lookup must contain distinct positive LocationIDs")
    return records


def validate_file(path: Path, kind: str) -> dict:
    if kind == "lookup":
        records = read_lookup(path)
        return {"kind": "lookup", "rows": len(records), "columns": list(records[0])}
    if kind != "trips":
        raise ValueError(f"Unknown file kind: {kind}")
    with duckdb.connect() as connection:
        trips = connection.read_parquet(str(path))
        columns = dict(zip(trips.columns, map(str, trips.types)))
        required = {"tpep_pickup_datetime", "tpep_dropoff_datetime", "PULocationID", "DOLocationID"}
        if not required.issubset(columns):
            raise ValueError("Trip Parquet is missing pickup/dropoff timestamps or zone IDs")
        for column in ["tpep_pickup_datetime", "tpep_dropoff_datetime"]:
            if not columns[column].startswith("TIMESTAMP"):
                raise ValueError(f"Expected timestamp type for {column}, found {columns[column]}")
        rows = trips.count("*").fetchall()[0][0]
        if rows == 0:
            raise ValueError("Downloaded trip Parquet is empty")
        return {"kind": "trips", "rows": rows, "schema": columns}


def _curl(arguments: list[str]) -> subprocess.CompletedProcess:
    if not shutil.which("curl"):
        raise ValueError("curl is required for downloads; install it before running download")
    try:
        result = subprocess.run(
            ["curl", "--fail", "--silent", "--show-error", "--location",
             "--retry", "2", "--connect-timeout", "15", "--max-time", "300", *arguments],
            capture_output=True, text=True, timeout=960,
        )
    except subprocess.TimeoutExpired as exc:
        raise ValueError("Download exceeded the overall request timeout; retry safely") from exc
    if result.returncode:
        raise ValueError(f"Download request failed (curl {result.returncode}): {result.stderr.strip()}")
    return result


def _headers(text: str) -> dict:
    # Keep the final response, excluding redirect/proxy response headers.
    headers = {}
    for line in text.splitlines():
        if line.startswith("HTTP/"):
            headers = {}
        elif ":" in line:
            key, value = line.split(":", 1)
            headers[key.lower()] = value.strip()
    return headers


def download_file(url: str, target: Path, kind: str) -> tuple[dict, bool]:
    target.parent.mkdir(parents=True, exist_ok=True)
    with target.with_name(target.name + ".lock").open("a") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            raise ValueError(f"Another download is using {target}") from exc
        return _download_locked(url, target, kind)


def _download_locked(url: str, target: Path, kind: str) -> tuple[dict, bool]:
    manifest_path = target.with_name(target.name + ".manifest.json")
    if target.exists():
        if not manifest_path.exists():
            raise ValueError(f"Preserved file has no manifest: {target}; inspect it manually before retrying")
        manifest = json.loads(manifest_path.read_text())
        if manifest["source_url"] != url or manifest["size_bytes"] != target.stat().st_size or manifest["sha256"] != sha256(target):
            raise ValueError(f"Preserved file/source differs from its manifest: {target}; refusing to overwrite")
        validate_file(target, kind)
        return manifest, True

    started = utc_now()
    head = _headers(_curl(["--head", url]).stdout)
    expected = int(head["content-length"]) if "content-length" in head else None
    if expected is not None and shutil.disk_usage(target.parent).free < expected + 50 * 1024**2:
        raise ValueError(f"Insufficient free disk space for {target.name} ({expected} bytes)")
    print(f"Downloading {target.name}: {expected if expected is not None else 'unknown'} expected bytes", flush=True)
    partial = target.with_name(target.name + ".part")
    header_path = target.with_name(target.name + ".response-headers.txt")
    # A failed .part is safely restarted from byte zero; never append blindly.
    result = _curl(["--output", str(partial), "--dump-header", str(header_path), "--write-out", "%{json}", url])
    transfer = json.loads(result.stdout)
    headers = _headers(header_path.read_text())
    if transfer["http_code"] != 200:
        raise ValueError(f"Expected a complete HTTP 200 response for {url}")
    size = partial.stat().st_size
    response_size = int(headers["content-length"]) if "content-length" in headers else None
    if size == 0 or (expected is not None and size != expected) or (response_size is not None and size != response_size):
        raise ValueError(f"Downloaded size mismatch for {target.name}: received {size} bytes")
    if head.get("etag") and headers.get("etag") and head["etag"] != headers["etag"]:
        raise ValueError(f"Source changed during download of {target.name}; retry")
    validation = validate_file(partial, kind)
    manifest = {
        "source_url": url, "effective_url": transfer["url_effective"],
        "acquisition_started_utc": started, "acquisition_completed_utc": utc_now(),
        "size_bytes": size, "sha256": sha256(partial),
        "remote_content_length": expected, "remote_etag": headers.get("etag"),
        "remote_last_modified": headers.get("last-modified"),
        "content_type": headers.get("content-type"), "http_status": transfer["http_code"],
        "validation": validation,
    }
    partial.replace(target)
    write_json(manifest_path, manifest)
    return manifest, False

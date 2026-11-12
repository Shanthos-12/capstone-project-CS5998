"""Source preparation, chronological splits and training-only analysis."""

import argparse
import json
from pathlib import Path
import tomllib
from importlib.metadata import version

import duckdb

from streamcast.config import load_config, storage_path


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="StreamCast hourly taxi pickup forecasting project."
    )
    parser.add_argument("--version", action="version", version=version("streamcast-capstone"))
    commands = parser.add_subparsers(dest="command", required=True)
    show = commands.add_parser("show-config", help="Read and display a TOML configuration.")
    show.add_argument("--config", type=Path, default=Path("configs/pilot.toml"))
    for command, help_text in [
        ("download", "Download configured monthly trips and zone lookup safely."),
        ("inspect", "Inspect actual schema, timestamps, nulls and zone IDs."),
        ("preprocess", "Validate local pickups and build coverage-aware hourly Parquet datasets."),
        ("split", "Create chronological splits and select zones using training pickups only."),
        ("eda", "Generate training-only charts, tables and report under ignored artifacts/eda."),
    ]:
        subcommand = commands.add_parser(command, help=help_text)
        subcommand.add_argument("--config", type=Path, default=Path("configs/pilot.toml"))
    args = parser.parse_args(argv)

    try:
        if args.command == "show-config":
            with args.config.open("rb") as handle:
                config = tomllib.load(handle)
            print(json.dumps(config, indent=2))
            return 0
        config = load_config(args.config)
        if args.command == "eda":
            from streamcast.eda import run_eda
            report = run_eda(args.config)
            overall = report["summary"]["overall"]
            print(f"Training-only EDA: {overall['rows']:,} rows; {overall['zones']} zones; {overall['hours']} hours")
            print(f"Local artifacts: {report['output_directory']}")
            return 0
        if args.command == "split":
            from streamcast.splitting import prepare_splits
            report = prepare_splits(args.config)
            for interval in report["splits"]:
                print(f"{interval['name']}: {interval['hours']} hours; {interval['rows']:,} rows; "
                      f"[{interval['start_local_inclusive']}, {interval['end_local_exclusive']})")
            print(f"Selected zone IDs (training rank): {report['selected_zone_ids_in_training_rank_order']}")
            print(f"Report: {storage_path(args.config, config, 'reports') / 'split-report.json'}")
            return 0
        if args.command == "preprocess":
            from streamcast.preprocessing import preprocess
            report = preprocess(args.config)
            for month in report["months"]:
                print(f"{month['month']}: retained {month['retained_pickups']:,}; "
                      f"excluded {month['excluded_rows']:,}; hourly rows {month['hourly']['rows']:,}; "
                      f"zones {month['hourly']['zones']}")
            print(f"Report: {storage_path(args.config, config, 'reports') / 'preprocessing-report.json'}")
            return 0
        raw = storage_path(args.config, config, "raw")
        lookup = raw / "taxi_zone_lookup.csv"
        from streamcast.ingestion import download_file, write_json
        from streamcast.inspection import inspect_month

        manifests = {}
        if args.command == "download":
            manifest, reused = download_file(config["sources"]["zone_lookup_url"], lookup, "lookup")
            manifests[lookup.name] = manifest
            print(f"{'Verified existing' if reused else 'Saved'} {lookup.name}: {manifest['size_bytes']} bytes")
        for month in config["data"]["months"]:
            trips = raw / f"yellow_tripdata_{month}.parquet"
            if args.command == "download":
                url = config["sources"]["trip_url_template"].format(month=month)
                manifest, reused = download_file(url, trips, "trips")
                manifests[trips.name] = manifest
                print(f"{'Verified existing' if reused else 'Saved'} {trips.name}: {manifest['size_bytes']} bytes")
            else:
                report = inspect_month(trips, lookup, month)
                output = storage_path(args.config, config, "reports") / f"inspection-{month}.json"
                write_json(output, report)
                print(f"{month}: {report['row_count']:,} rows; report: {output}")
        if args.command == "download":
            output = storage_path(args.config, config, "reports") / "source-manifests.json"
            write_json(output, {"official_source_page": config["sources"]["official_page"], "files": manifests})
            print(f"Source manifest snapshot: {output}")
    except (OSError, ValueError, KeyError, duckdb.Error) as exc:
        parser.exit(2, f"StreamCast {args.command} failed: {exc}\n")
    return 0

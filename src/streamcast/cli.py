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
        ("validation-ablation", "Compare historical averages, holiday/trend and spatial candidates on validation only."),
        ("expanded-eda", "Write supplementary monthly and neighbouring-zone analysis from training data only."),
        ("features", "Generate leakage-safe elapsed-hour features and eligible split datasets."),
        ("coverage", "Audit local monthly sources, missing files and actual schema differences."),
        ("init-experiment", "Save a new isolated experiment definition and local source inventory; no downloads or model runs."),
    ]:
        subcommand = commands.add_parser(command, help=help_text)
        subcommand.add_argument("--config", type=Path, default=Path("configs/pilot.toml"))
    preservation = commands.add_parser("verify-checkpoint", help="Verify preserved checkpoint copies and original Q1/raw files.")
    preservation.add_argument("--snapshot", type=Path, required=True)
    assessment = commands.add_parser("evaluate-ablation", help="Assess the frozen validation-ablation run once on final test; reuse verified saved results.")
    assessment.add_argument("--config", type=Path, default=Path("configs/year2025-ablation-v1.toml"))
    assessment.add_argument("--verify-only", action="store_true", help="Verify frozen runtime and validation parity without opening test observations.")
    milestone = commands.add_parser("milestone2", help="Rebuild Q1 data preparation, features and training-only EDA without downloads.")
    milestone.add_argument("--config", type=Path, default=Path("configs/q1-2025.toml"))
    for command, help_text in [
        ("baselines", "Evaluate historical baselines on validation only, without LightGBM dependencies."),
        ("train", "Compare baselines and LightGBM on validation; freeze selected training-only model."),
        ("evaluate", "Evaluate a frozen experiment once on held-out test; reuse verified saved results thereafter."),
    ]:
        model_command = commands.add_parser(command, help=help_text)
        model_command.add_argument("--config", type=Path, default=Path("configs/q1-2025.toml"))
    serve = commands.add_parser("serve",help="Serve historical one-hour-ahead predictions with the frozen selected model.")
    serve.add_argument("--config",type=Path,default=Path("configs/year2025-ablation-v1.toml"))
    serve.add_argument("--host",default="127.0.0.1")
    serve.add_argument("--port",type=int,default=8000)
    serve.add_argument("--replay-run", help="Serve a prepared trip replay run using its committed simulation clock.")
    replay = commands.add_parser("replay-trips", help="Replay local raw trips in restartable batches and reconcile completed hours with offline data.")
    replay.add_argument("--config", type=Path, default=Path("configs/year2025-ablation-v1.toml"))
    replay.add_argument("--start", required=True, help="Inclusive hour-aligned UTC timestamp.")
    replay.add_argument("--end", required=True, help="Exclusive hour-aligned UTC timestamp; at most 744 elapsed hours.")
    replay.add_argument("--run-name", required=True, help="Isolated run name; reuse identical arguments to resume.")
    replay.add_argument("--batch-size", type=int, default=1000)
    replay.add_argument("--max-batches", type=int, help="Pause after this many newly committed batches, for restart demonstrations.")
    replay.add_argument("--prepare-only", action="store_true", help="Initialize the run and save its first forecast without consuming target-hour events.")
    args = parser.parse_args(argv)

    try:
        if args.command == "verify-checkpoint":
            from streamcast.experiment_setup import verify_checkpoint
            print(json.dumps(verify_checkpoint(args.snapshot), indent=2))
            return 0
        if args.command == "show-config":
            with args.config.open("rb") as handle:
                config = tomllib.load(handle)
            print(json.dumps(config, indent=2))
            return 0
        config = load_config(args.config)
        if args.command == "replay-trips":
            import sqlite3
            from streamcast.prediction import PredictionError
            from streamcast.trip_replay import TripReplay
            try:
                runner = TripReplay(args.config, args.start, args.end, args.run_name, args.batch_size)
                report = runner.run(args.max_batches,prepare_only=True) if args.prepare_only else runner.run(args.max_batches)
            except (PredictionError, sqlite3.Error) as exc:
                raise ValueError(f"Replay stopped; committed progress is retained: {exc}") from exc
            print(f"Replay {report['status']}: {report['events_committed']:,} events; {report['batches_committed']} batches; {report['hours_completed']} reconciled hours; {report['pending_events']} pending events.")
            print(f"Report and restart database: {report['run_directory']}")
            return 0
        if args.command == "evaluate-ablation":
            from streamcast.ablation_evaluation import evaluate_ablation
            report = evaluate_ablation(args.config, verify_only=args.verify_only)
            if "metrics" not in report:
                print(json.dumps(report, indent=2))
            else:
                name = report['selected_method']
                metrics = report['metrics'][name]['overall']
                print(f"Frozen selected method: {name}; test MAE={metrics['mae']:.4f}; RMSE={metrics['rmse']:.4f}; WAPE fraction={metrics['wape']}")
                print(f"Reused saved results: {report['reused_saved_results']}")
                print(f"Report: {storage_path(args.config, config, 'artifacts') / 'final-test' / 'report.md'}")
            return 0
        if args.command == "validation-ablation":
            from streamcast.validation_ablation import run_validation_ablation
            report = run_validation_ablation(args.config)
            print(f"Selected by validation MAE: {report['selected_method']}; artifacts: {report['directory']}")
            return 0
        if args.command == "expanded-eda":
            from streamcast.expanded_eda import run_expanded_eda
            report = run_expanded_eda(args.config)
            print(f"Expanded training EDA: {report['directory']}")
            return 0
        if args.command == "init-experiment":
            from streamcast.experiment_setup import initialize_experiment
            report = initialize_experiment(args.config)
            print(f"Experiment {report['experiment_id']}: {report['status']}; missing sources at definition: {len(report['missing_sources'])}")
            print(f"Definition: {storage_path(args.config, config, 'artifacts') / 'experiment-definition.json'}")
            return 0
        if args.command == "serve":
            if not 1 <= args.port <= 65535:
                raise ValueError("port must be between 1 and 65535")
            try:
                import uvicorn
                from streamcast.api import create_app
            except ImportError as exc:
                raise ValueError("API dependencies are missing; install requirements-api.txt explicitly into .venv") from exc
            uvicorn.run(create_app(args.config,replay_run=args.replay_run),host=args.host,port=args.port)
            return 0
        if args.command in {"baselines", "train", "evaluate"}:
            from streamcast.modelling import train_experiment, evaluate_experiment, validation_baselines
            report = {"baselines": validation_baselines, "train": train_experiment, "evaluate": evaluate_experiment}[args.command](args.config)
            if "selected_model" in report:
                print(f"Selected model (validation): {report['selected_model']}")
            for name, result in report["metrics"].items():
                m = result["overall"]
                print(f"{name}: MAE={m['mae']:.4f}; RMSE={m['rmse']:.4f}; WAPE fraction={m['wape']}")
            print(f"Artifacts: {report.get('directory', storage_path(args.config, config, 'artifacts') / 'experiments' / config['modelling']['run_name'])}")
            if args.command == "train":
                print(f"Spatial experiment: {report['spatial_status']}")
            return 0
        if args.command == "milestone2":
            from streamcast.milestone2 import rebuild_milestone2
            report = rebuild_milestone2(args.config)
            print(f"Milestone 2 complete: {report['hours']} hours; {report['hourly_rows']:,} selected-zone rows")
            print(f"Report: {storage_path(args.config, config, 'reports') / 'milestone2-report.json'}")
            return 0
        if args.command == "coverage":
            from streamcast.coverage import assess_coverage
            report = assess_coverage(args.config)
            print(f"Verified source coverage: {report['complete']}; report: {storage_path(args.config, config, 'reports') / 'coverage-report.json'}")
            return 0 if report["complete"] else 2
        if args.command == "features":
            from streamcast.features import generate_features
            report = generate_features(args.config)
            for split in report["splits"]:
                print(f"{split['split']}: {split['eligible_rows']:,} eligible / {split['all_rows']:,} total rows")
            print(f"Report: {storage_path(args.config, config, 'reports') / 'feature-report.json'}")
            return 0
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

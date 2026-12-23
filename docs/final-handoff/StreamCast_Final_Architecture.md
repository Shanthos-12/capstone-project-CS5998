# StreamCast final architecture

23 December 2026 · [Contents](README.md) · [Run guide](StreamCast_Final_Run_Guide.md)

## Contents

1. [Annual offline pipeline](#1-annual-offline-pipeline)
2. [Shared replay clock, API and dashboard](#2-shared-replay-clock-api-and-dashboard)
3. [Restartable workflow](#3-restartable-workflow)
4. [Reproduction and final handoff](#4-reproduction-and-final-handoff)
5. [Implementation boundaries](#5-implementation-boundaries)

## 1. Annual offline pipeline

![Annual offline pipeline](architecture/01_Annual_Offline_Pipeline.png)

[Vector SVG](architecture/01_Annual_Offline_Pipeline.svg) · [Mermaid source](architecture/01_Annual_Offline_Pipeline.mmd)

Twelve local monthly Yellow Taxi files pass source identity, schema, timestamp and zone checks before UTC hourly aggregation. Sources are preserved. Zero-count rows are created only within confirmed ingested coverage. Training data determines the 20-zone cohort, geographic/development EDA and learned preprocessing. All zones at a timestamp share its split.

The model predicts hour H using zone-specific lags and shifted rolling means, lagged neighbouring-zone counts, calendar, federal-holiday and trend features available before H. Four baselines and seven LightGBM variants share the same eligible validation keys. Minimum validation MAE selected `spatial_holiday_trend`; its fixed weights were then assessed on November–December. That assessment is saved and now exposed. The spatial-only model's slightly lower test MAE does not change the original validation-based selection.

Implementation: `ingestion.py`, `coverage.py`, `preprocessing.py`, `splitting.py`, `features.py`, `spatial.py`, `forecast_candidates.py`, `validation_ablation.py`, `ablation_evaluation.py` under `src/streamcast/`. The [evidence index](StreamCast_Evidence_Index.md) links the actual source paths and handoffs.

## 2. Shared replay clock, API and dashboard

![Replay, API and dashboard](architecture/02_Replay_API_Dashboard.png)

[Vector SVG](architecture/02_Replay_API_Dashboard.svg) · [Mermaid source](architecture/02_Replay_API_Dashboard.mmd)

This is a complete **local historical event pipeline**: verified raw trip events → bounded replay batches → committed zone/hour observations → frozen next-hour forecasting → FastAPI → dashboard. A verified Kafka path adds a deterministic producer → local broker → durable consumer inbox before the same replay authority. The direct replay path remains available. Monthly TLC releases provide retrospective records, not a live request feed.

`TripReplay` saves forecast H before consuming events from H. Initial observation history is strictly earlier than the replay start; later features use committed observations. The SQLite transaction owns progress, pending counts, saved forecasts and simulation clock. Delivery identity is a verified source file plus physical row offset, not a claim of a reliable unique trip ID. Identical-valued raw rows remain separate events.

An exhausted hour must reconcile against offline selected-zone counts. Only then does one transaction publish observed H, the next forecast and the advanced clock. Unfinished target counts remain hidden. A single-writer lock/revision check prevents conflicting publication. The API and dashboard attach to that same run; the browser cannot independently advance or choose its hour. Restart restores committed state and forecasts.

The combined dashboard also reads annual history through `/annual/history` and serves saved evaluation while replay remains attached. Annual browsing does not advance the replay clock. The separate exploration mode reads verified prepared history before a user-selected H. It is useful for context and model assessment, but is distinct from the attached raw-event replay demonstration. The [Step 6 acceptance record](../technical-checkpoint/Step_6_Replay_API_Dashboard.md) verifies the shared path, map/rankings and actual server restart.

Kafka recovery evidence: 5,409 trips, 14 logical envelopes and 17 delivered records after three resends; all 40 zone-hour counts and forecasts matched. Consumer interruption and API restart were checked. See [Kafka results](../technical-checkpoint/Kafka_Experiment_Results.md) and [Kafka UI](../technical-checkpoint/Kafka_UI_Demo.md). A separate combined-dashboard run also matched 40 counts and forecasts; it is not the recovery experiment.

## 3. Restartable workflow

![Restartable workflow](architecture/03_Restartable_Workflow.png)

[Vector SVG](architecture/03_Restartable_Workflow.svg) · [Mermaid source](architecture/03_Restartable_Workflow.mmd)

The Step 7C driver orchestrates five stages: source verification, preprocessing, splitting, temporal features and frozen sample forecasts. Each attempt uses private paths. Checked payloads and a manifest are published through SQLite after durability checks; the existence of a directory or summary report does not imply completion. Completed stages are reused only when their input/configuration/code/dependency contracts and output hashes still match. Unfinished attempts remain available and retry in another attempt directory. Corrupt published artifacts fail closed.

The acceptance runner interrupted an owned process group during annual feature generation, then compared resumed and uninterrupted runs. All 45 generated Parquet outputs were byte-identical and all 40 sample forecasts matched. Repeating the completed command reused all five stages. These are local workflow recovery results; training, EDA, assessment and deployment recovery are outside this orchestration scope.

## 4. Reproduction and final handoff

![Reproduction and handoff](architecture/04_Reproduction_and_Handoff.png)

[Vector SVG](architecture/04_Reproduction_and_Handoff.svg) · [Mermaid source](architecture/04_Reproduction_and_Handoff.mmd)

Step 7D checks dependencies, frozen inputs/model context, the reference workflow and resources before making a separate local Git checkout and venv. Existing installed packages are copied as regular files with identities recorded; no dependency resolver/install runs. Frozen metadata's absolute input paths are explicitly relocated in a separate checked copy. The original freeze, weights and metric files are retained.

The fresh workflow reproduced all 45 Parquet files and 40 forecasts, and twelve owned loopback HTTP checks passed. The original 1,844 protected files were unchanged. These checks share the host, OS and base interpreter; another machine and independent package installation remain unverified.

Step 7E adds the run guide, current diagrams, numbered evidence, a separately checksummed input/model/results archive, safe restoration and a dated access audit. The archive stays outside Git. The restore adapter preserves the original saved-assessment integrity chain while relocating only input keys. Final publication and assessor access are separate from local functional verification.

## 5. Implementation boundaries

| Area | Implemented and evidenced | Limit |
| --- | --- | --- |
| Forecasting | One-hour-ahead observed-pickup forecasts; fixed validation-selected LightGBM | No months-ahead forecasting or unmet-demand estimate. |
| Data engineering | Coverage-aware annual preparation, direct/Kafka replay, durable inbox, transactional restart/reuse and reconciliation | One local Kafka broker and partition verified; no live TLC feed, broker-loss tolerance or multi-host throughput claim. |
| Serving | Local FastAPI, historical dashboard and shared-clock attached mode | No verified public production deployment or distributed SLA. |
| Performance | Local API latency, memory, 3/6/12-month preparation and fixed training cost | No full-year event-replay throughput or multi-host scaling claim. |
| Reproduction | Separate local checkout/venv with copied dependency image; checked data and forecasts | No independent package-install or different-platform certificate. |
| Handoff | Local archive, hashes, restoration and evidence/access records | Public artifact distribution still needs completion. |

New York source timestamps are converted under the explicit configured DST policy. Both indistinguishable autumn folds are quarantined rather than guessed; their counts remain unknown. Forecasts requiring that missing history are excluded until warm-up is complete. Elapsed UTC 24/168-hour lags need not match local wall-clock hours across DST.

To edit the figures, update [the renderer](architecture/render_diagrams.py) and rerun its documented command with the existing plotting dependency. The PNG, SVG and Mermaid files describe the same nodes and edges. Original Q1 checkpoint figures remain unchanged.

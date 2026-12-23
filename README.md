# StreamCast

## Invigilator quick start

The live demonstration uses the Kafka replay and combined dashboard. Start with the [invigilator quick-start guide](docs/final-handoff/StreamCast_Invigilator_Quick_Start.md) for exact commands, URLs, expected results and troubleshooting. The code is in Git; annual data/model assets and Kafka replay state are stored separately and must be made available to a separate checkout. A repository clone by itself is not sufficient to run this demo.

StreamCast forecasts hourly NYC Yellow Taxi pickups and ranks the five zones with the highest predicted counts. At the start of hour H, forecasts must use information available before H. Observed pickups are a proxy for demand; the data does not measure unmet requests.

**Final handoff (22 December 2026):** start with the [run guide, architecture and evidence index](docs/final-handoff/README.md). The package includes a separate checksummed annual asset archive and restoration commands. The [access audit](docs/final-handoff/StreamCast_Access_and_Submission_Check.md) records public `main` access, the older `code-only` default branch, unpublished local changes and pending artifact distribution/final-report work. No new model fitting or test scoring was performed for this handoff.

## Implemented

- Repeatable official TLC downloads with content validation, SHA-256 fingerprints and acquisition manifests.
- Source schema, timestamp, null and zone inspection.
- Pickup validation, overlapping rejection reasons and row-level exclusion audits.
- Coverage-aware hourly aggregation with explicit New York/UTC timestamp handling.
- Chronological train/validation/test splits and training-only selection of 20 Manhattan zones.
- Elapsed-hour forecasting lags and shifted rolling features with explicit missing-history handling.
- Training-only exploratory analysis with seven charts, CSV summaries and a local HTML report.
- Synthetic tests for transformations, source integrity and temporal leakage prevention.
- Previous-hour/day/week baselines and keyed error/hotspot evaluation on common eligible rows.
- LightGBM temporal/spatial experiment code, validation selection, immutable model/configuration freeze and separate final-test command.

Real Q1 baseline, temporal/spatial LightGBM and final held-out experiments are complete. Models, predictions, metrics and diagnostics are saved locally. A FastAPI service now provides historical one-hour-ahead replay and hotspot ranking from the selected model.

## Expanded experiment foundation

`configs/year2025-v1.toml` defines a separate January–December 2025 experiment with fixed January–August / September–October / November–December train/validation/test boundaries. Its output paths cannot overlap the protected Q1 paths or raw sources. All twelve months have been verified and the annual preparation run is complete. The original experiment-definition inventory retains its earlier missing-source state as provenance.

The new `quarantine_hours` policy retains both UTC folds of the repeated autumn local hour with explicitly unavailable counts, never zeros. Feature eligibility requires a known target and the complete preceding 168 hours. The original Q1 configuration retains `fail_month`. See the [Step 1–2 implementation handoff](docs/technical-checkpoint/Step_1_2_Experiment_Foundation.md) for contracts, evidence, limitations and checkpoint recovery commands.

```bash
.venv/bin/python -m streamcast init-experiment --config configs/year2025-v1.toml
.venv/bin/python -m streamcast coverage --config configs/year2025-v1.toml
```

These commands do not download anything. Initialization is write-once; a changed configuration requires a new experiment ID and isolated output paths. Coverage exits with status 2 when required sources are missing. Do not rebuild or re-evaluate the frozen Q1 experiment with the changed implementation.

December 17 update: all twelve source months have been verified and the annual preparation pipeline has completed. See the [Step 3 data and EDA handoff](docs/technical-checkpoint/Step_3_Expanded_Data_and_EDA.md) for counts, exclusions and training-only findings. The historical definition's missing-source inventory is retained as an acquisition-time record.

Supplementary monthly and neighbouring-zone analysis is available with:

```bash
.venv/bin/python -m streamcast expanded-eda --config configs/year2025-v1.toml
```

It reads only the verified training dataset and local boundaries, writes `artifacts/year2025-v1/eda-expanded/`, and refuses to overwrite existing analysis. Monthly/hour-of-week comparisons and H−1 neighbour correlations include sample counts and limitations; they do not evaluate model accuracy. Saved reports can be opened without rerunning this command.

## Validation feature comparison

Step 4 compares the historical-average baseline and seven LightGBM feature variants on the same September–October validation rows. The separate `configs/year2025-ablation-v1.toml` references prepared annual data read-only. See the [Step 4 validation handoff](docs/technical-checkpoint/Step_4_Validation_Comparison.md) for results and feature definitions. The best validation MAE is 17.6547 for spatial plus holiday/trend features; the subsequent final assessment is recorded below.

Use `streamcast init-experiment --config configs/year2025-ablation-v1.toml` and then `streamcast validation-ablation --config configs/year2025-ablation-v1.toml` for a fresh setup. A recorded attempt cannot be overwritten or silently repeated. Local saved models, predictions and the validation freeze are under `artifacts/year2025-ablation-v1/validation-ablation/`. The legacy `evaluate` command does not support this freeze. Annual serving and preserved-runtime assessment commands are described below.

## Frozen-model final assessment

Step 5 final assessment is complete. The validation-selected annual model has November–December test MAE **19.4335** and WAPE **12.40%** across 25,900 eligible zone/hour rows. Spatial-only scored slightly better (MAE 19.3699); the original model selection is retained. See the [final assessment handoff](docs/technical-checkpoint/Step_5_Frozen_Model_Assessment.md) for coverage exclusions, error analysis and limitations.

```bash
PYTHONPATH=artifacts/year2025-ablation-v1/step5-runtime .venv/bin/python -m streamcast evaluate-ablation --config configs/year2025-ablation-v1.toml --verify-only
PYTHONPATH=artifacts/year2025-ablation-v1/step5-runtime .venv/bin/python -m streamcast evaluate-ablation --config configs/year2025-ablation-v1.toml
```

The first command verifies validation parity without accessing test observations. The second assesses once, with an exclusive first-access record, then reuses verified saved results on later calls. Failed attempts remain exposed and require explicit investigation. The evaluator checks all frozen computational modules and dependencies; only CLI dispatch and the separately recorded evaluator are compatibility additions. Final results are in `artifacts/year2025-ablation-v1/final-test/`. The test period is now exposed; model changes require a new evaluation plan. The exact Step 5 runtime was preserved locally before serving additions; its strict checks remain intact.

## Annual dashboard

```bash
.venv/bin/python -m streamcast serve --config configs/year2025-ablation-v1.toml --port 8765
```

Open [the local dashboard](http://127.0.0.1:8765/dashboard). The annual configuration is now the default for serving. Forecasts cover September–December after the training cutoff, with DST/history gaps explicitly unavailable. The three views provide next-hour map/rankings with prior history and hourly replay, historical demand across 2025, and saved final-test comparisons with actual-versus-predicted charts. The latter reads saved results without refitting or scoring again. Explicit Q1 serving remains supported.

The dashboard supports two modes. Normal serving provides historical exploration using prepared hourly observations. **Attached trip replay** connects the runner, API and map to one run's saved forecasts and committed simulation clock. See the [integrated Step 6 walkthrough and acceptance evidence](docs/technical-checkpoint/Step_6_Replay_API_Dashboard.md); the [annual dashboard handoff](docs/technical-checkpoint/Step_6_Annual_Dashboard_Integration.md) documents the exploration views.

## Local trip event replay

Replay existing verified raw files with bounded batches, atomic SQLite checkpoints and per-zone reconciliation against offline counts. The frozen annual model forecasts H before consuming H's events; later forecasts use completed replay publications. No downloads, training or new model evaluation run.

```bash
.venv/bin/python -m streamcast replay-trips \
  --config configs/year2025-ablation-v1.toml \
  --start 2025-12-01T12:00:00Z --end 2025-12-01T14:00:00Z \
  --run-name my-replay-v2 --batch-size 500 --max-batches 2
```

This pauses after two newly committed batches. Resume with identical arguments and omit `--max-batches 2`. Outputs are under ignored `artifacts/year2025-ablation-v1/trip-replay/my-replay-v2/`: `state.sqlite3` is restart authority; `report.json` contains forecasts, progress and completed-hour comparisons. Changing inputs, implementation, configuration, interval or batch size requires a new run name. Identical raw rows remain separate events.

Attach the API/dashboard to that same run:

```bash
.venv/bin/python -m streamcast serve --config configs/year2025-ablation-v1.toml --replay-run my-replay-v2 --port 8767
```

Open [the attached replay dashboard](http://127.0.0.1:8767/dashboard). **Process next batch** ingests trips; only reconciled publication advances the server clock and saves the next forecast. Date/hour selection is locked to the run. Use `--prepare-only` instead of `--max-batches 2` when creating a new run to begin with zero target-hour events. Restart the server with the same `--replay-run` to restore progress and saved forecasts.

The verified December sample processed **5,409 events in 12 batches** across two hours; all **40 zone-hour counts** matched offline data. The integrated browser/API run matched the preserved uninterrupted counts and forecasts, and an actual server restart restored an identical snapshot. The targeted suite passed 100 Python tests and 10 JavaScript checks. See the [trip replay handoff](docs/technical-checkpoint/Step_6_Trip_Event_Replay.md) for event/coverage policies and the [integrated acceptance record](docs/technical-checkpoint/Step_6_Replay_API_Dashboard.md) for the shared-clock architecture, API and browser evidence. This is local historical replay; Kafka and throughput benchmarks remain outside this increment.

## Step 7A benchmarks

Run the isolated benchmark with existing local sources and the frozen annual model:

```bash
.venv/bin/python -m streamcast.benchmark --config configs/benchmark-step7a-v1.toml --run-name my-step7a-benchmark-v1
```

Each new run writes its protocol, machine/dependency metadata, pipeline timings, peak process RSS, real localhost API latency samples and JSON/CSV/Markdown reports under ignored `artifacts/benchmarks/<run-name>/`. It creates separate preparation/replay outputs, owns its temporary API servers, refuses to overwrite a previous run and checks protected source/model/result hashes before and after. Existing replay/CLI modules and frozen model files remain untouched; no fitting or accuracy scoring is performed.

The verified initial run used three repetitions of January preparation and a two-hour replay: 17 tests passed, all 567 API responses passed correctness checks, and all 476 protected files were unchanged. Warmed p95 at concurrency 1 was about 251 ms for computed forecasts, 4.3 ms for saved replay forecasts and 46 ms for dashboard snapshots. These are local measurements with uncontrolled OS cache, not full-year scalability evidence. See the [protocol and runner guide](docs/technical-checkpoint/Step_7A_Benchmark_Runner.md) and [measured report](docs/technical-checkpoint/Step_7A_Benchmark_Results.md). Step 7B below adds preparation scaling and fixed fitting cost; broader recovery/reproduction remain open.

## Step 7B scaling and training cost

```bash
.venv/bin/python -m streamcast.benchmark_step7b --config configs/benchmark-step7b-v1.toml --run-name my-step7b-v1
```

This declares three repetitions each for 3-, 6- and 12-month preparation workloads, then three fixed-model fitting repetitions on the original January–August training cohort. It records preparation, fit and serialization time separately, with CPU usage and lifetime peak RSS. Training uses the frozen method/settings and only training rows; disposable model copies remain outside serving and assessment paths. API load is disabled for this increment.

Fresh outputs use ignored `artifacts/benchmarks/<run-name>/` and `<run-name>-scaling/`. Existing names are refused, resource guards check available disk/RAM, and before/after hashes also protect earlier benchmark outputs. See the [Step 7B protocol and handoff](docs/technical-checkpoint/Step_7B_Scaling_and_Training_Benchmarks.md). This is preparation scaling and fixed fitting cost; full-year event replay and independent reproduction remain separate work.

The verified December 22 run passed 17 new tests, 39 pipeline/replay measurements and three fixed fits; all 666 protected files were unchanged. Median preprocessing took 6.710/13.519/27.449 seconds for 3/6/12 months; temporal features took 14.351/39.122/120.670 seconds. The fixed selected model fitted in a median 4.484 seconds; all three disposable copies matched the original model checksum. See the [measured Step 7B report](docs/technical-checkpoint/Step_7B_Benchmark_Results.md). Feature generation is the measured profiling priority; no optimization or new accuracy claim is made.

## Step 7C workflow restart and reuse

```bash
.venv/bin/python -m streamcast.workflow --config configs/workflow-step7c-v1.toml --run-name my-annual-workflow-v1
```

This rebuilds verified local sources → preprocessing → annual chronological splits → temporal features → frozen-model sample forecasts in separate `artifacts/workflows/` outputs. Add `--stop-after split` to pause, then repeat the same command without it to resume. Completed stages are reused only after checksums and input/configuration/code/dependency contracts match. An unfinished stage retries in a new attempt; its earlier partial files remain unpublished. The final forecast stage uses this workflow's rebuilt history and requires it to match the frozen annual history; it does not train or rescore the model.

```bash
.venv/bin/python -m streamcast.workflow_verification --config configs/workflow-step7c-v1.toml --run-name my-step7c-verification-v1
```

The separate verification command kills only an owned controller/worker process group during feature generation, resumes it, compares its generated data and forecasts with a second uninterrupted run, and verifies complete-stage reuse. SQLite publication records are authoritative; directory contents and JSON summaries are not completion markers. See the [Step 7C recovery guide](docs/technical-checkpoint/Step_7C_Workflow_Recovery.md) for commands, failure policies, scope and limits.

The implementation passed 31 synthetic tests. The separate annual-data acceptance verified an actual process interruption/restart: all 45 generated Parquet files were byte-identical between resumed and uninterrupted runs, all 40 sample zone forecasts matched, and a repeated completed invocation reused all five stages without new attempts. All 1,410 protected files were unchanged; the original Q1 checkpoint passed 311 comparisons. See the [final Step 7C recovery results](docs/technical-checkpoint/Step_7C_Workflow_Recovery_Results.md). Step 7D below adds separate-checkout/environment evidence; the final documentation/access handoff remains open.

## Step 7D separate-checkout/environment reproduction

```bash
.venv/bin/python -m streamcast.reproduction --config configs/reproduction-step7d-v1.toml --run-name my-step7d-preflight-v1 --preflight-only
.venv/bin/python -m streamcast.reproduction --config configs/reproduction-step7d-v1.toml --run-name my-step7d-reproduction-v1
```

Preflight checks frozen artifacts, source/reference identities, dependency pins, available resources and the local environment image. The full command makes a local Git checkout with a recorded working-tree overlay, copies installed dependency files into a separate venv, restores verified input/model context, rebuilds annual data and forecasts, compares them with the preserved Step 7C reference, and smoke-tests an owned local API/dashboard server. New outputs remain under ignored `artifacts/reproductions/<run-name>/`; existing names are refused.

Absolute frozen-input paths are relocated only in a checked metadata copy; original weights, configurations and saved assessment results remain unchanged. No downloads, package installation, model fitting or accuracy rescoring occurs. This mode uses the same host/OS/base Python and a local dependency image; it does not certify a fresh package installation or another machine. See the [Step 7D reproduction guide](docs/technical-checkpoint/Step_7D_Reproduction.md).

The verified December 22 run passed 20 synthetic tests and reproduced all 45 Parquet outputs byte-for-byte plus all 40 sample zone forecasts in the separate checkout/environment. All five workflow stages ran fresh on attempt 1; all 12 owned API/dashboard HTTP checks passed. The preflight verified 26 pins and 38 installed distributions, with no original-environment import/native-library leakage. All 1,844 original files, the original dependency image and computational code/configuration remained unchanged; 311 Q1 checkpoint comparisons passed. See the [measured reproduction report](docs/technical-checkpoint/Step_7D_Reproduction_Results.md). Step 7E below supplies the local handoff; publication and final assessment materials remain open.

## Step 7E final handoff

The [final package](docs/final-handoff/README.md) contains the run/restoration guide, four current PNG/SVG/Mermaid architecture diagrams, numbered evidence index, course reproducibility appendix draft and dated access audit. `streamcast.submission` creates/verifies a separate annual asset archive, restores compatible assets without overwriting existing files, and serves a checked relocated copy while retaining original model and assessment identities. See the [Step 7E record](docs/technical-checkpoint/Step_7E_Final_Handoff.md).

Twenty new synthetic tests passed. The 148-file archive restored into a different local directory; twelve real loopback HTTP checks passed and all 40 sample forecasts matched the original predictor. All 1,844 earlier inventory files and all 148 archive sources remained unchanged. No fitting, selection or accuracy rescoring occurred. Publish the reviewed files, verify a distribution link for the ignored archive, and finish the annual final report before claiming overall submission readiness.

## Requirements and setup

Python 3.12 or newer, plus `curl`, on Linux/macOS. File locks use POSIX `fcntl`. The reference environment uses Python 3.12.3. Run from the repository root:

```bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements-dev.txt
python -m pip install --no-build-isolation -e '.[dev]'
python -m pip check
streamcast --help
```

For EDA charts, also install the pinned optional plotting dependencies:

```bash
python -m pip install -r requirements-eda.txt
```

Install dependencies only in the virtual environment. If the system Python lacks pip/ensurepip, consult [pip's supported bootstrap instructions](https://pip.pypa.io/en/stable/installation/).

## Run the pipeline

The pilot configuration is `configs/pilot.toml`: January 2025, Manhattan, 20 modelling zones, approximately 70/15/15 chronological splits. Paths resolve relative to the configuration file. Data comes from the [official NYC TLC trip-record page](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page).

```bash
streamcast show-config --config configs/pilot.toml
streamcast download --config configs/pilot.toml
streamcast inspect --config configs/pilot.toml
streamcast preprocess --config configs/pilot.toml
streamcast split --config configs/pilot.toml
streamcast features --config configs/pilot.toml
streamcast eda --config configs/pilot.toml
```

`download` is the explicit network step. With verified local sources already available, preprocessing and later commands perform no downloads. Failed partial downloads are restarted safely; existing raw files are verified and preserved.

The commands recreate their local manifests/reports as needed. Raw files stay in `data/raw/`; derived Parquets in `data/processed/`; source/split metadata in `docs/reports/`; EDA charts, tables and reports in `artifacts/eda/`. Open `artifacts/eda/report.html` locally after running EDA.

Datasets, charts, generated reports, environments and local planning notes are excluded from the online code snapshot. Generate them locally with the pipeline. Retain download provenance and experiment definitions locally for reproducibility and the capstone submission.

## Milestone 2: January–March preparation, EDA and features

`configs/q1-2025.toml` defines a separate Q1 experiment. It reuses raw files in `data/raw/` and preserves January pilot outputs by writing to `data/processed/q1-2025/`, `docs/reports/q1-2025/` and `artifacts/q1-2025/`.

Download missing official files explicitly before rebuilding, or use the existing verified local downloads:

```bash
streamcast download --config configs/q1-2025.toml
streamcast coverage --config configs/q1-2025.toml
streamcast milestone2 --config configs/q1-2025.toml
```

`milestone2` performs no downloads: it audits actual monthly schemas/coverage, prepares hourly data, establishes splits/selects zones, generates features, reconciles selected accepted trips with hourly counts, and runs training-only EDA. A missing/invalid input produces a coverage report and stops the rebuild. Models and spatial features belong to Milestone 3 and are not trained here.

Individual stages remain available:

```bash
streamcast preprocess --config configs/q1-2025.toml
streamcast split --config configs/q1-2025.toml
streamcast features --config configs/q1-2025.toml
streamcast eda --config configs/q1-2025.toml
```

Features are zone ID (categorical intent), local hour, Monday-zero weekday, weekend, demand lags at 1/2/24/168 elapsed UTC hours, and means over the previous 3/6/24 hours ending at H−1. Timestamp joins and time-range windows protect against row-position errors when history has gaps. Daily/weekly lags can refer to a different local clock hour across daylight-saving transitions.

`features-all.parquet` retains every target row and unavailable history as null. `features-train.parquet`, `features-validation.parquet` and `features-test.parquet` contain complete-history rows only, without moving the saved split boundaries. `hour_start` is an explicit alias for the UTC hour key. No encoder, scaler, imputer or forecasting model is fitted.

Preparation permits later validation/test rows to use earlier observed counts as the clock advances. This is rolling one-hour-ahead evaluation, assuming completed historical pickup counts are available before forecasting; monthly files provide offline replay, not a live feed. Current/future demand never enters features for H.

Reports include `coverage-report.json`, `feature-report.json` and `milestone2-report.json`. The EDA report is `artifacts/q1-2025/eda/report.html`. All generated data/charts/reports remain ignored by Git. Rebuilds produce equivalent data and findings; check/acquisition timestamps and provenance metadata can differ. Q1 supports only limited seasonal description and cannot establish annual seasonality.

## Milestone 3: modelling and evaluation

The modelling code uses the existing Q1 splits and selected zones. It never downloads inputs or installs dependencies. User setup, from the repository root (official package distributions on PyPI):

```bash
.venv/bin/python -m pip install -r requirements-models.txt
```

For the spatial experiment, download the official [NYC Taxi Zones GeoJSON](https://catalog.data.gov/dataset/nyc-taxi-zones) once to the ignored raw directory. Preserve the downloaded file and capture acquisition time:

```bash
curl --fail --location \
  --dump-header data/raw/taxi_zones.geojson.response-headers.txt \
  'https://data.cityofnewyork.us/api/v3/views/8meu-9t5y/query.geojson?accessType=DOWNLOAD' \
  --output data/raw/taxi_zones.geojson
date -u +%Y-%m-%dT%H:%M:%SZ > data/raw/taxi_zones.geojson.acquired-at.txt
```

Do not overwrite an existing raw boundary file; reuse it and its acquisition record. Training records the source URL, size, SHA-256 and acquisition time. This is a static reference geography, not demand selected from held-out performance; its later publication/version is a retrospective boundary-stability assumption.

```bash
# Baseline development needs only existing dependencies and opens validation targets.
.venv/bin/python -m streamcast baselines --config configs/q1-2025.toml
# Train on training only, early-stop/select on validation, save and freeze.
.venv/bin/python -m streamcast train --config configs/q1-2025.toml
# Verify the freeze, then evaluate final test. Subsequent calls verify/reuse results.
.venv/bin/python -m streamcast evaluate --config configs/q1-2025.toml
```

The fixed experiment is one global Poisson LightGBM per variant, at most 500 rounds, learning rate 0.05, 31 leaves, minimum 40 rows/leaf, two threads and seed 42. Both variants use validation MAE early stopping with patience 40. Lowest validation MAE selects the LightGBM variant; temporal wins exact ties. No refit or clipping occurs; fractional nonnegative predictions enter metrics. Zone codes come from the frozen training-selected cohort, with unknown zones refused. No learned imputation/scaling is used.

Spatial neighbours use exact queen contiguity (shared edge or point, Shapely `touches`), restricted to selected modelled zones. Invalid polygons are repaired with `make_valid` and reported; empty/nonpolygonal/still-invalid repairs fail. Disconnected zones receive structural sum/mean zero and neighbour count zero; missing H−1 neighbour history remains null and prevents a silent row drop. There is no distance buffer or coordinate snapping. Two lagged features (sum/mean) plus fixed neighbour count are added. Temporal and spatial models use identical target rows and equal tuning budgets. Missing geometry/acquisition metadata permits a temporal run but explicitly marks spatial unfinished.

The actual source contains 263 valid polygon records and 260 unique LocationIDs. Consistently named parts for zones 56 (two rows) and 103 (three rows) are dissolved by LocationID with `unary_union`; conflicting names/boroughs fail. The fixed cohort has 30 undirected adjacency edges. Zone 140 has no eligible neighbours under exact `touches`: its geometry slightly overlaps zone 141, so this predicate excludes that pair. Geometry validity does not guarantee a perfect geographic partition; this is a limitation of the fixed topology rule, not evidence of physical isolation. No adjacency policy was changed after test results.

MAE/RMSE/WAPE are saved overall and by zone, local hour, weekday/weekend and peak/off-peak. Peak means local hours 16–19, fixed before test access. WAPE is a fraction and undefined for zero actual totals. The equal-zone summary averages each zone's metric, excluding undefined WAPE zones and recording how many are defined. Improvements retain negative values and are undefined for a zero baseline metric. Primary Precision@5/Recall@5 use complete 20-zone hours and ascending zone ID for ties; both measures coincide for equally sized five-zone sets.

Real **validation-only** results (6,480 rows / 324 complete hours):

| Method | MAE | RMSE | WAPE fraction | Precision@5 = Recall@5 |
|---|---:|---:|---:|---:|
| Previous hour | 36.7557 | 55.9344 | 0.238574 | 0.718519 |
| 24 elapsed hours earlier | 45.8307 | 81.5151 | 0.297479 | 0.699383 |
| 168 elapsed hours earlier | 32.9164 | 53.2985 | 0.213654 | 0.745062 |
| LightGBM temporal | 20.7525 | 33.3620 | 0.134701 | 0.793827 |
| LightGBM spatial | 20.6626 | 33.0700 | 0.134117 | 0.800000 |

Spatial LightGBM was selected using validation MAE, a 0.43% reduction versus temporal. Both models reached the preconfigured 500-round cap; no tuning-budget increase or refit followed. An initial temporal-only `q1-poisson-v1` run is preserved: the boundary acquisition record was not yet present when it started. It never evaluated test. The complete `q1-poisson-v2` experiment used the same hyperparameters, added verified geometry, and froze before any test evaluation.

Final **held-out test** results (6,480 identical targets / 324 complete hours; zero ranking exclusions):

| Method | MAE | RMSE | WAPE fraction | Precision@5 = Recall@5 |
|---|---:|---:|---:|---:|
| Previous hour | 35.8312 | 54.3197 | 0.231731 | 0.751235 |
| 24 elapsed hours earlier | 43.5798 | 77.6461 | 0.281844 | 0.732099 |
| 168 elapsed hours earlier | 25.4520 | 40.6188 | 0.164606 | 0.776543 |
| LightGBM temporal | 18.7092 | 29.1172 | 0.120998 | 0.827160 |
| LightGBM spatial — selected on validation | 18.6094 | 28.8910 | 0.120353 | 0.827778 |

The selected model reduces test MAE 26.88% versus the strongest (weekly) baseline. Spatial MAE is 0.53% below temporal on this test window: a small point-estimate gain, without a statistical-significance claim. Equal-zone spatial MAE/RMSE/WAPE are 18.6094 / 28.0027 / 0.121862 (20 defined zones). Pooled and equal-zone MAE coincide because every zone has the same number of eligible hours. Baseline development outputs remain in `artifacts/q1-2025/baseline-development/validation/`.

Frozen experiments are in `artifacts/q1-2025/experiments/<run_name>/`: native model text files, schema/category mapping, adjacency, `freeze.json`, validation predictions/metrics/plots/report, and (only after evaluation) `test/` predictions/metrics/plots/report. Metadata records input hashes, configuration, versions, source manifests, code fingerprints, Git revision/dirty state, fit duration and selected iterations. The saved selected model stays trained only on training data. The default completed run name is `q1-poisson-v2`; its selected artifact is `lightgbm_spatial.txt`.

Training refuses to overwrite a frozen run. Evaluation refuses changed code/configuration/inputs/models and writes an access marker before opening test targets. Completed evaluation is idempotent and verifies saved outputs. A failed final-test attempt retains its marker and requires investigation rather than an automatic retry. A separately named later experiment records earlier test access; it must not be presented as an untouched test experiment. To reproduce on a fresh checkout, restore the recorded input and dependency identities, run Milestone 2, then the commands above. Check/acquisition timestamps and timing measurements can differ.

Representative plots use the three busiest **training-selected** zones. Native gain/split importance describes associations. Short history, selected-zone scope, static boundary version, vendor observation quality and the assumption of timely prior-hour counts limit interpretation. Milestone 4 adds the prediction API below; Milestone 5 adds the interactive historical dashboard. Kafka and deep-learning work remain outside this implementation.

## Milestone 4: historical-replay API

The service loads the validation-selected `q1-poisson-v2/lightgbm_spatial` model once at application startup. No model is retrained and no modelling choices change. It uses the frozen feature order, zone-category mapping, adjacency and nonnegative fractional Poisson prediction policy.

User installation from the official [FastAPI](https://pypi.org/project/fastapi/0.115.12/), [Pydantic](https://pypi.org/project/pydantic/2.11.4/), [Uvicorn](https://pypi.org/project/uvicorn/0.34.2/) and [HTTPX](https://pypi.org/project/httpx/0.28.1/) PyPI distributions targets the existing `.venv`. Existing model dependencies must also be available:

```bash
.venv/bin/python -m pip install -r requirements-api.txt
.venv/bin/python -m pip check
MPLCONFIGDIR=artifacts/.matplotlib .venv/bin/python -m streamcast serve \
  --config configs/q1-2025.toml --host 127.0.0.1 --port 8000
```

An alternative is `.venv/bin/python -m uvicorn streamcast.api:app --host 127.0.0.1 --port 8000`; it uses `configs/q1-2025.toml` by default or the `STREAMCAST_CONFIG` environment variable. Run from the repository root. Interactive endpoint documentation is available at `http://127.0.0.1:8000/docs` while the service is running.

Required local inputs:

- `artifacts/q1-2025/experiments/q1-poisson-v2/`: `freeze.json`, `lightgbm_spatial.txt`, `feature-schema.json`, `adjacency.json`.
- `data/processed/q1-2025/modeling-hourly.parquet`, identical to the frozen input identity.
- The model-compatible library versions recorded in the freeze, plus the API dependencies above.

Startup validates selected-model/schema/category/adjacency/configuration compatibility, model/data checksums and the hourly source grid. Names come from the verified processed source. Missing/incompatible artifacts leave health available and readiness at 503. Required file changes/deletion after startup make readiness and prediction fail until the inputs are restored and the service restarted. No download, zero imputation or model fallback occurs.

For H, each request reads only the necessary zones in `[H−168h,H)` from aggregated Parquet through DuckDB. Spatial requests include neighbouring zones even when those zones are outside the requested output subset. Target calendar rows contain no actual target count. Offline processing and serving share the temporal SQL kernel; existing spatial SQL and category/matrix conversion are reused. Each request has its own database context; Booster prediction access is serialized.

| Endpoint | Contract |
|---|---|
| GET `/health` | 200 process health, independently of model readiness |
| GET `/ready` | 200 `ready=true`, or 503 with a structured readiness reason |
| GET `/zones` | Supported zone IDs and names |
| GET `/model` | Safe model ID, feature schema/names, training period, horizon, replay mode and supported range |
| POST `/predict` | `forecast_hour`, optional distinct nonempty `zone_ids`; omit/null for all 20 zones |
| POST `/hotspots` | `forecast_hour`, optional integer `k=5`; ranks the full 20-zone universe |

Only explicit ISO-8601 **UTC** timestamps ending in `Z` or `+00:00`, aligned exactly to the hour, are accepted. Naive/local-offset timestamps, ambiguous wall-clock representations, epochs and fractional hours are rejected. New York calendar features are derived from the UTC instant, including spring-forward. The historical source policy continues to refuse ambiguous fall-back months.

Source coverage is `[2025-01-01T05:00:00Z, 2025-04-01T04:00:00Z)`. Complete-history forecast starts are **2025-01-08T05:00:00Z through 2025-04-01T03:00:00Z inclusive**. The response interval is `[forecast_start, forecast_end)`, one elapsed hour. `latest_observation_hour_used=H−1h` denotes the start of the last completed observation interval; that interval ends at H. Forecast responses never include actual pickups from H. This is retrospective replay assuming timely completed counts; public monthly TLC files are not a live pickup feed.

`/model` reports the saved training-split boundaries before feature warm-up. The first 168 hours of that split were excluded from fitting, as recorded in the frozen feature report.

```bash
curl http://127.0.0.1:8000/health
curl http://127.0.0.1:8000/ready
curl http://127.0.0.1:8000/zones
curl http://127.0.0.1:8000/model
curl --json '{"forecast_hour":"2025-03-19T12:00:00Z","zone_ids":[161,237]}' \
  http://127.0.0.1:8000/predict
curl --json '{"forecast_hour":"2025-03-19T12:00:00Z","k":5}' \
  http://127.0.0.1:8000/hotspots
```

Actual selected-zone demonstration response:

```json
{
  "forecast_start": "2025-03-19T12:00:00Z",
  "forecast_end": "2025-03-19T13:00:00Z",
  "timezone": "UTC",
  "model_id": "q1-poisson-v2/lightgbm_spatial",
  "mode": "historical_replay",
  "latest_observation_hour_used": "2025-03-19T11:00:00Z",
  "predictions": [
    {"zone_id": 161, "zone_name": "Midtown Center", "predicted_pickups": 157.77389819428973},
    {"zone_id": 237, "zone_name": "Upper East Side South", "predicted_pickups": 247.75722199320026}
  ]
}
```

Hotspots return `hotspots` entries with rank, zone ID/name and predicted pickups, plus K and universe size. The demonstrated top five were 236, 186, 237, 239 and 162; the order matched full-zone prediction sorting. Ties use ascending zone ID. Hotspots indicate forecast pickup activity, not supply shortages or optimal driver repositioning.

Errors use `{"error":{"code":"...","message":"...","details":{...}}}`. Readiness failures additionally carry `ready=false`.

| Status | Examples |
|---|---|
| 422 | Invalid timestamp/alignment, unsupported/duplicate/empty zones, unknown fields, K outside 1–20, forecast outside source coverage |
| 409 | Covered hour without warm-up, or missing required lag/rolling/neighbour history |
| 503 | Unavailable/incompatible/changed artifact or history source, invalid model output or model failure |

Milestone 4 verification completed November 22: **130 tests passed**, including synthetic HTTP/history/leakage/compatibility checks and nine optional real-artifact checks. Seven representative historical hours cover the first warm-up boundary, validation start, both sides of spring-forward, test start, a demonstration hour and the last source hour. Serving matched offline features and saved forecasts within absolute tolerance `1e-10`; the shared kernel also reproduced all 43,180 original feature rows. The live localhost demonstration returned 200 for all six endpoints and 422 for invalid-zone/ambiguous-time requests. Full actual responses and runtime versions are in ignored `artifacts/q1-2025/service/demo-results.json`; parity and preservation evidence is in `verification-report.json` alongside it. The demonstration server was stopped after verification.

```bash
.venv/bin/python -m pytest -q
.venv/bin/python -m pytest -q -m real_artifacts
```

The real-artifact checks skip explicitly when local Q1 artifacts are absent; they never fetch inputs. Synthetic tests stay separate. ASGI/localhost tests need an execution environment that permits their event-loop/socket operations.

The original Milestone 3 freeze and all canonical results remain unchanged. Its `evaluate` command deliberately requires the complete original application-code identity, so adding service code/refactoring shared feature generation triggers that guard. Do not rewrite the freeze or retrain to bypass it. Serving validates its minimal model/schema/data bundle and uses the explicit parity tests above to demonstrate compatibility with the preserved experiment. Test outcomes are already exposed; further model tuning requires a separately identified experiment.

## Data and evaluation rules

- Preserve original files and duplicate trips; there is no reliable unique trip ID for blind deduplication.
- Report unusable pickup times/zones and scope exclusions. Missing passenger counts, fare fields and dropoff anomalies do not automatically invalidate pickups.
- Zero-fill zone/hour counts only after monthly source integrity, ingestion and whole-file hourly coverage checks pass. Missing sources or gaps cannot become zero demand.
- Interpret naive source timestamps as New York local wall time under the configuration assumption. Store UTC hour keys alongside local labels. Spring-forward omits the nonexistent hour; ambiguous fall-back months stop for review.
- Assign every zone for a UTC hour to the same split. Calculate boundaries before considering volumes; rank zones using training totals only, with ascending zone ID for ties.
- Keep boundaries fixed before feature warm-up. Lag/rolling features must use strictly earlier observations within each zone. Reserve test data for final assessment of a frozen method.
- EDA opens only the saved training dataset, preserves zeros/peaks and reports unequal exposure and partial days.

## Tests

```bash
python -m pytest -q
```

The complete current suite passed **130 cases**, without skips, in the verified local environment. This includes 121 synthetic/source/HTTP cases and nine explicitly marked real-artifact checks. Tests cover source integrity, coverage, aggregation, chronological boundaries, lag/rolling/spatial timing, H-or-later perturbations, metric/ranking edge cases, model persistence, service startup/readiness, invalid requests and real feature/prediction parity. Optional dependencies and real-artifact cases skip explicitly when unavailable; no test downloads external data. ASGI/source-server tests were run outside the socket-restricted execution sandbox.

## Code layout

```text
configs/pilot.toml        Period, source, storage and experiment configuration
src/streamcast/           Package and CLI implementation
tests/                   Synthetic tests and test documentation
pyproject.toml           Package metadata and dependencies
requirements-dev.txt     Pinned setup/runtime/test dependencies
requirements-eda.txt     Pinned optional plotting dependencies
.python-version          Reference Python version
.gitignore               Local-only files and generated output exclusions
```

Empty `.gitkeep` files preserve data/artifact directory structure and contain no data or charts.

## Milestone 5: interactive historical dashboard

Run the existing service (no additional dependencies or frontend build):

```bash
MPLCONFIGDIR=artifacts/.matplotlib .venv/bin/python -m streamcast serve \
  --config configs/q1-2025.toml --host 127.0.0.1 --port 8000
```

Open **http://127.0.0.1:8000/dashboard**. Choose a UTC date/hour and load a forecast. The interface shows the New York interval with EST/EDT labels, the corresponding UTC interval, the latest observation hour, all-zone expected pickups, a selectable choropleth, top-K hotspots and an expandable all-zone table. The zone dropdown and keyboard-operable map provide equivalent selection. The supported range comes from `/model`; the Q1 bundle supports January 8, 2025 at 05:00 UTC through April 1 at 03:00 UTC inclusive.

The dashboard requests all-zone forecasts from `/predict`. It ranks those same unrounded results descending, then by ascending zone ID on ties; changing K does not issue another prediction. Displayed counts use at most one decimal place. The map colour scale runs from zero to the maximum for the displayed hour and therefore changes between forecasts. Zone geometry is joined by ID, never array position or name alone. There is no current-hour observation, accuracy claim, live feed, or repositioning recommendation in this view.

`GET /zone-boundaries` reads only the configured local `modelling.boundary_file`. With the frozen spatial model it verifies the boundary SHA-256 against the model's verified adjacency, checks names and polygon validity, dissolves repeated records by zone ID, and returns only the supported zones. Geometry is cached after successful loading, with a file identity guard on subsequent calls. Missing/incompatible boundaries return 503 without affecting model readiness or the forecast table. Restore the expected source and restart after changing an already cached file. No input, tile, font, script or package is fetched externally by the dashboard.

`GET /dashboard` and `/dashboard-assets/*` serve packaged HTML, CSS and JavaScript from the same origin as the API. Failed requests clear the previous forecast; changing date/hour also clears results until a new request succeeds. Reconnect retries service initialization in the browser; missing model artifacts still require restoring the files and restarting the server. The existing API remains a local historical replay service.

Verification on November 25: **45 targeted Python tests passed**, including all existing API and real-artifact parity tests plus seven dashboard delivery/geometry tests. **Five JavaScript tests passed** for date boundaries, DST labels, unrounded ranking/ties, stale/incomplete responses, and geometry ID joins/holes. An offline wheel build included all four browser assets. Browser checks covered a real forecast, top-K changes, zone and keyboard map selection, an invalid warm-up hour, DST, and desktop/mobile layouts. Actual demo responses and screenshots are saved under ignored `artifacts/q1-2025/dashboard/`. The model and freeze checksums remain unchanged.

```bash
MPLCONFIGDIR=artifacts/.matplotlib .venv/bin/python -m pytest -q \
  tests/test_dashboard.py tests/test_api.py tests/test_service_parity.py
node tests/dashboard.test.mjs
```

Node is used only for the optional JavaScript tests; serving the dashboard requires only the existing Python environment and a modern browser. Kafka, annual data expansion, additional proposal analyses and hosted deployment remain separately scoped.

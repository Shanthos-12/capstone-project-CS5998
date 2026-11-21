# StreamCast

StreamCast forecasts hourly NYC Yellow Taxi pickups and ranks the five zones with the highest predicted counts. At the start of hour H, forecasts must use information available before H. Observed pickups are a proxy for demand; the data does not measure unmet requests.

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

Real Q1 baseline, temporal/spatial LightGBM and final held-out experiments are complete. Models, predictions, metrics and diagnostics are saved locally. FastAPI prediction serving remains planned.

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

Representative plots use the three busiest **training-selected** zones. Native gain/split importance describes associations. Short history, selected-zone scope, static boundary version, vendor observation quality and the assumption of timely prior-hour counts limit interpretation. No API, dashboard, Kafka or deep-learning component is included.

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

All 75 cases passed across the core suite (68) and seven localhost source-server cases run separately outside the socket-restricted sandbox. The geometry/model subset passed again after adapting to official multipart boundary records. Checks cover source integrity, schema/coverage, exact lag/rolling alignment, gaps, cross-zone isolation, H-or-later temporal/spatial perturbations, DST, warm-up nulls, metric formulas, keyed prediction joins, ranking ties, geometry construction/dissolution, model save/load and experiment freeze/test gates. Optional dependency cases skip explicitly when unavailable. Fixtures are synthetic and never fetch external data. Real validation/test experiments and cached-evaluation integrity checks also completed.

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

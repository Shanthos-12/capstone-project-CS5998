# StreamCast

StreamCast forecasts hourly NYC Yellow Taxi pickups and ranks the five zones with the highest predicted counts. At the start of hour H, forecasts must use information available before H. Observed pickups are a proxy for demand; the data does not measure unmet requests.

## Implemented

- Repeatable official TLC downloads with content validation, SHA-256 fingerprints and acquisition manifests.
- Source schema, timestamp, null and zone inspection.
- Pickup validation, overlapping rejection reasons and row-level exclusion audits.
- Coverage-aware hourly aggregation with explicit New York/UTC timestamp handling.
- Chronological train/validation/test splits and training-only selection of 20 Manhattan zones.
- Training-only exploratory analysis with six charts, CSV summaries and a local HTML report.
- Synthetic tests for transformations, source integrity and temporal leakage prevention.

Historical baselines, LightGBM, evaluation and FastAPI prediction serving are the next stages. No trained forecasting model or API is implemented yet.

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
streamcast eda --config configs/pilot.toml
```

`download` is the explicit network step. With verified local sources already available, preprocessing and later commands perform no downloads. Failed partial downloads are restarted safely; existing raw files are verified and preserved.

The commands recreate their local manifests/reports as needed. Raw files stay in `data/raw/`; derived Parquets in `data/processed/`; source/split metadata in `docs/reports/`; EDA charts, tables and reports in `artifacts/eda/`. Open `artifacts/eda/report.html` locally after running EDA.

Datasets, charts, generated reports, environments and local planning notes are excluded from the online code snapshot. Generate them locally with the pipeline. Retain download provenance and experiment definitions locally for reproducibility and the capstone submission.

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

There are 42 passing cases with plotting dependencies installed. The renderer case skips explicitly if Matplotlib is absent. Fixtures are synthetic; source download tests use a localhost-only HTTP server and do not fetch external data.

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

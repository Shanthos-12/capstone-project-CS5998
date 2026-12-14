# Milestone 3: forecasting models, spatial features and evaluation

Completed November 21, 2026 (Asia/Colombo). Real baseline, temporal/spatial LightGBM, validation selection and frozen held-out experiments are complete. All 75 synthetic test cases passed across core/source runs. The selected model is ready for a separately scoped Milestone 4; API/dashboard/Kafka/deep learning were not implemented here.

## Incremental plan and evidence

1. Verify existing Q1 feature, split and selected-zone identities. Implement previous-hour/day/week baselines and strict keyed comparisons. Completed: the real validation baseline command passed the saved-input checks and evaluated 6,480 rows, 324 hours, all 20 zones. No model-specific exclusions or test target access occurred.
2. Add and test global Poisson LightGBM with categorical zone mapping and validation-MAE early stopping. Completed: real training and save/load prediction checks passed.
3. Construct fixed modelled-zone adjacency from official GeoJSON; compare temporal and temporal-plus-H−1-neighbour variants with equal budgets. Completed: geometry/SQL alignment/leakage checks and real ablation passed.
4. Freeze validation-selected model, configuration, data/code hashes and metadata before test access. Completed: `q1-poisson-v2` froze at 2026-11-21T13:05:57.147031Z, with no prior final-test access; held-out evaluation subsequently completed once.
5. Save predictions, sliced metrics, ranking, native feature importance and diagnostics; update measured findings and hand off after successful experiments. Completed, including visual inspection of comparison/time-series charts and verified idempotent cached evaluation.

The initial `q1-poisson-v1` temporal-only validation run is retained. Boundary download/acquisition metadata were not yet complete when it began. The complete `q1-poisson-v2` run used unchanged hyperparameters; no v1 test was performed. The first spatial preflight rejected repeated official LocationIDs; a documented geometry-only dissolution rule resolved that prerequisite before the complete run. No test-based policy or hyperparameter change occurred.

## Preserved data definition

The real Q1 dataset contains 43,180 zone-hours (20 zones × 2,159 real elapsed hours). Geographic scope and selected IDs are unchanged from Milestone 2. It represents 6,375,525 accepted pickups in selected zones; the broader Manhattan accepted total is 9,827,037, with 1,370,989 scope/quality exclusions from 11,198,026 raw rows. See the Milestone 2 report for overlapping reasons and full selected names/IDs.

Half-open New York intervals:

| Split | Start included | End excluded | Complete-history rows |
|---|---|---|---:|
| Train | 2025-01-01 00:00 −05:00 | 2025-03-04 23:00 −05:00 | 26,860 |
| Validation | 2025-03-04 23:00 −05:00 | 2025-03-18 12:00 −04:00 | 6,480 |
| Test | 2025-03-18 12:00 −04:00 | 2025-04-01 00:00 −04:00 | 6,480 |

The first 168 training hours exclude 3,360 zone-hours from all methods; null history remains in the full feature dataset. Validation/test counts may become lagged observations as the retrospective clock advances. Parameters never change within a period. This assumes prior-hour counts are timely; TLC monthly files are not a live feed. DST uses elapsed UTC hours and saved New York calendar values. A weekly or daily lag need not match local clock time across spring-forward.

## Fixed model and spatial protocol

One global LightGBM per variant; Poisson objective, validation MAE early stopping, seed 42, two threads, maximum 500 iterations, patience 40, rate 0.05, 31 leaves, minimum leaf size 40. No hyperparameter search. Categorical zone codes follow ascending frozen selected ID; unknown zones fail. Predictions remain fractional and nonnegative without clipping. Select the lowest-validation-MAE LightGBM variant, temporal on exact ties. Models remain fitted only on training data; no refit follows selection.

Neighbours are fixed independently of demand: exact queen-contiguous official polygons (edge or point contact), restricted to the 20 modelled zones. No metric distances, buffers or snapping are used. Shapely validates and `make_valid` repairs invalid polygons, recording repair IDs; unusable results fail. Empty neighbour sets have structural sum/mean zero plus neighbour_count=0. Missing previous-hour observations are null and fail rather than silently excluding targets. Features add H−1 neighbour sum/mean and fixed neighbour count. Official boundary publication/version may postdate Q1: use is a stated static-geography assumption, not a reconstruction of historical geometry revisions.

The acquired source has 263 valid feature rows, 260 distinct LocationIDs, size 3,923,049 bytes and SHA-256 `f8b1f3d5e015701a36eb54c5adfacffb9a49730f79527950b3d82fee3b9080f8`; recorded acquisition is 2026-11-21T13:02:43Z. Multiple parts for zones 56 (two rows) and 103 (three rows) are dissolved with `unary_union`, requiring consistent zone names/boroughs. No validity repair was needed. The selected adjacency contains 30 undirected edges and isolated zone 140. Exact `touches` excludes a tiny overlap between 140 and 141 (approximately 1.14e−13 square degrees), so the isolate is a property of this strict geometry rule, not a physical-isolation claim. The rule and source version are limitations; neither was altered after final test outcomes.

Peak means New York hours 16–19, chosen before test inspection. All methods share identical eligible keys. Metrics: MAE, RMSE, WAPE as a fraction; per-zone/hour/day-type/peak slices and equal-weight zone summaries. Equal-zone RMSE is the arithmetic mean of per-zone RMSE, not a renamed pooled metric. WAPE with zero actual totals is undefined, and equal-zone summaries record defined-zone counts. Improvements are undefined for zero baselines and negative for deterioration. Ranking uses all 20 zones in a complete forecast hour, descending count/forecast then ascending zone ID. Precision@5 equals Recall@5 for equal five-zone sets. Missing/incomplete hours are counted; missing per-model predictions cause a failure, not favourable filtering.

## Measured development results

Real validation-only results from `python -m streamcast baselines --config configs/q1-2025.toml`:

| Method | MAE | RMSE | WAPE fraction | Precision@5 = Recall@5 |
|---|---:|---:|---:|---:|
| H−1 | 36.755710 | 55.934382 | 0.238574 | 0.718519 |
| H−24 | 45.830710 | 81.515062 | 0.297479 | 0.699383 |
| H−168 | 32.916358 | 53.298461 | 0.213654 | 0.745062 |
| LightGBM temporal | 20.752541 | 33.361958 | 0.134701 | 0.793827 |
| LightGBM spatial | 20.662584 | 33.069987 | 0.134117 | 0.800000 |

All use 6,480 targets and 324 complete hours, zero ranking exclusions. Spatial is selected by lower validation MAE, 0.43% below temporal. Both variants reached the configured 500-round maximum; training took approximately 1.60 seconds temporal and 1.77 seconds spatial (fit only). No extra tuning was performed.

Final held-out results, with the selection unchanged:

| Method | MAE | RMSE | WAPE fraction | Precision@5 = Recall@5 |
|---|---:|---:|---:|---:|
| H−1 | 35.831173 | 54.319693 | 0.231731 | 0.751235 |
| H−24 | 43.579784 | 77.646132 | 0.281844 | 0.732099 |
| H−168 | 25.452006 | 40.618758 | 0.164606 | 0.776543 |
| LightGBM temporal | 18.709189 | 29.117153 | 0.120998 | 0.827160 |
| LightGBM spatial — selected before test | 18.609432 | 28.891018 | 0.120353 | 0.827778 |

All methods use 6,480 rows and 324 complete hours; no test rows/ranking hours were excluded. Selected-model test MAE is 26.88% below the strongest weekly baseline. Spatial MAE is 0.53% below temporal: a small point-estimate gain, without a statistical-significance claim. Precision/recall improves approximately 5.12 percentage points versus weekly. Equal-zone spatial MAE/RMSE/WAPE are 18.609432 / 28.002651 / 0.121862, all 20 zones defined. Per-zone/hour/weekday-weekend/peak metrics and signed baseline improvements remain in each period's `metrics.json`.

Runtime versions: Python 3.12.3, DuckDB 2.0.0, LightGBM 4.6.0, NumPy 2.5.4, SciPy 1.18.1, Shapely 2.1.2 and Matplotlib 3.11.2. Full exact metadata and Git revision/dirty state are in `freeze.json`; no dependencies were installed by the pipeline.

## Commands and artifact lifecycle

README contains official dependency/boundary sources and user setup commands. Processing never fetches missing inputs.

```bash
.venv/bin/python -m streamcast baselines --config configs/q1-2025.toml
.venv/bin/python -m streamcast train --config configs/q1-2025.toml
.venv/bin/python -m streamcast evaluate --config configs/q1-2025.toml
.venv/bin/python -m pytest -q
```

Baseline development outputs: `artifacts/q1-2025/baseline-development/validation/`. Complete frozen models and evaluations: `artifacts/q1-2025/experiments/q1-poisson-v2/`; the selected artifact is `lightgbm_spatial.txt`. Configuration remains `configs/q1-2025.toml`. Metadata preserves raw source identities through the saved preprocessing manifests, hashes prepared inputs, and records versions, code identity and Git dirty state. The raw boundary is preserved and identified by source URL, acquisition time, size and SHA-256. Artifacts remain ignored by Git.

`train` refuses to overwrite existing runs. `evaluate` checks the code/configuration/input/artifact freeze and records test access before opening targets. Completed runs return verified saved results on repetition. Interrupted test access remains visible and requires investigation. New named runs record prior test-access markers; any subsequent analysis must acknowledge earlier test exposure. Do not modify hyperparameters in response to final test diagnostics.

Representative zones are the three busiest training-selected zones. Models, validation/final predictions, JSON/CSV metrics, comparison/error/time-series/importance plots, schema, mapping and adjacency are saved when those stages execute. Native importance is associative. Selected-zone scope, limited history, vendor reporting, geography version and timely-count assumptions limit generalisation. Hotspots indicate predicted pickup activity, not shortages or repositioning decisions.

## Verification and remaining limitations

Verification executed: `python -m pytest -q --ignore=tests/test_sources.py` passed all 68 core cases after user setup. The seven source-integrity cases passed separately with localhost socket access outside the sandbox (75 total, no skips). The seven-case geometry/model subset passed again after handling official multipart geometries. The source server never accesses external data. Real `baselines`, `train` and `evaluate` commands completed. A subsequent cached evaluation verified every saved artifact and left the entire experiment, access marker and frozen metadata byte-for-byte unchanged. Model save/load consistency was checked for both real variants during training. Dependency consistency (`pip check`), compilation and diff whitespace checks passed.

There are no unresolved implementation/input blockers for this scope. Limitations remain the short historical window, selected-zone scope, source observation quality, timely-history assumption and exact-topology/static-geography treatment described above. Test outcomes are now exposed: do not tune against them and call them untouched. Any later refit or new experiment must be separately identified and acknowledge this history. The November 30 submission still needs its accessible repository/artifact/video links and submission checks; those are outside this modelling milestone.

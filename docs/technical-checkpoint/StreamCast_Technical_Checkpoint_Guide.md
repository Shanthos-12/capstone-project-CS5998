# StreamCast Technical Checkpoint Report

## Table of contents

- [1 Introduction](#1-introduction)

- [2 Problem and Data](#2-problem-and-data)

- [3 Data Preparation and Exploration](#3-data-preparation-and-exploration)

- [4 Feature Engineering](#4-feature-engineering)

- [5 Forecasting Methods](#5-forecasting-methods)

- [6 Results](#6-results)

- [7 System Implementation](#7-system-implementation)

- [8 Testing and Reproducibility](#8-testing-and-reproducibility)

- [9 Limitations and Next Steps](#9-limitations-and-next-steps)

- [10 Checkpoint Submission](#10-checkpoint-submission)

- [Appendix 1 Offline architecture](#appendix-1-offline-architecture)

- [Appendix 2 Inference architecture](#appendix-2-inference-architecture)

- [Appendix 3 Data preparation and EDA evidence](#appendix-3-data-preparation-and-eda-evidence)

- [Appendix 4 Feature definitions and leakage evidence](#appendix-4-feature-definitions-and-leakage-evidence)

- [Appendix 5 Model evaluation evidence](#appendix-5-model-evaluation-evidence)

- [Appendix 6 Supporting documents and submission checklist](#appendix-6-supporting-documents-and-submission-checklist)

CS5998 Capstone Project | MSc in Data Science and Artificial Intelligence
Technical checkpoint | Week 8

### List of Appendices

The appendices bring together the architecture diagrams, analysis, model results and supporting documentation referenced in this report.

| Appendix | Included material |
| --- | --- |
| 1 Offline architecture | Figure A1 and module responsibilities |
| 2 Inference architecture | Figure A2 and API error behavior |
| 3 Data preparation and EDA | Coverage totals and Figure A3 training calendar profiles |
| 4 Feature and leakage evidence | Feature definitions and numbered verification checks |
| 5 Model evaluation evidence | Figure A4 and measured comparison source |
| 6 Reproduction and submission | Numbered supporting documents and final checklist |

### About the Appendices

The main report describes completed work, methodology, measured results and limitations. Appendices 1 to 6 follow Section 10. Figure captions use A1 to A4. The Word edition embeds the figures; the Markdown edition uses the adjacent assets folder. Keep both assets and supporting-documents with the Markdown file when sharing it.

## 1 Introduction

### Project Overview

StreamCast is intended to forecast pickups in an upcoming hour for 20 selected Manhattan taxi zones. The current checkpoint demonstrates this forecasting method using historical replay: for each historical target hour, the system uses only observations from completed earlier hours to make a prediction, then compares it with the recorded outcome.

For example, a forecast for 19 March 2025 at 12:00 UTC uses information available before 12:00; pickups during 12:00–13:00 are the target. Although the date is now in the past, it is a future interval relative to the model input. Leakage tests check that changing target-hour and later counts does not change the forecast.

The current dashboard does not forecast the actual upcoming hour. Monthly TLC files are published retrospectively, and the model needs recent prior-hour, daily and weekly observations. A future operational service would require a suitable timely data source, a reliable update process and evaluation on genuinely later data. The displayed hotspot ranking is a prediction of recorded pickups, not a live recommendation or a measure of unmet demand.

The project has completed preprocessing, exploratory analysis, baseline comparisons and model evaluation for the checkpoint. The following sections describe the methods and results. A repository accessible to the assessor and a demonstration video of no more than six minutes are still needed for submission.

| Checkpoint component | Evidence status |
| --- | --- |
| Data preparation and EDA | Completed with source and quality reports |
| Baseline and improved model | Three naive baselines and two LightGBM variants evaluated |
| Feature-group experiment | Temporal/history versus spatial comparison completed |
| Architecture and inference | Diagrams API and dashboard available |
| Verification | 137 Python and 5 JavaScript tests passed on 26 November |
| Submission links and video | Must be checked and completed before submission |

### Report Structure

Sections 2 to 8 explain the technical work and evidence. Section 9 identifies limitations and outstanding scope. Section 10 provides a demonstration script and final submission checklist. The Markdown and Word editions contain the same technical content.

## 2 Problem and Data

The prediction target y(z,H) is the number of observed pickups in zone z during [H,H+1 hour). At cutoff H, features may contain only information from completed intervals before H. Observed trips are a demand proxy: they do not measure unserved requests, driver supply or optimal repositioning.

| Item | Implemented definition |
| --- | --- |
| Source | Official NYC TLC Yellow Taxi monthly Parquet |
| Period | January to March 2025 |
| Geography | 20 Manhattan zones selected by training pickup volume |
| Time | UTC interval identity and America/New_York calendar features |
| Granularity | One zone per elapsed hour; one-hour prediction horizon |
| Raw volume | 11,198,026 records across the three source months |
| Retained Manhattan pickups | 9,827,037 |
| Excluded records | 1,370,989 scope or quality exclusions |
| Selected-zone pickups | 6,375,525 |
| Modelled grid | 43,180 rows = 20 zones × 2,159 hours |

### Quality controls

Monthly schemas, timestamps and zone identifiers are inspected before preprocessing. Exclusion reasons are reported and may overlap; their individual counts must not be summed as if mutually exclusive. Raw files remain unchanged and source identities include URLs, acquisition timestamps, sizes and SHA-256 checksums. Trips are not blindly deduplicated without a reliable unique identifier.

Zero-count hours are created only inside confirmed successfully ingested coverage. A missing file or failed ingestion is not zero demand. Spring-forward has one fewer local hour. Ambiguous autumn local timestamps cause the current ingestion policy to refuse the affected run rather than guess an ordering.

### Scope agreement

The master specification proposes six contiguous months. Q1 is the implemented reduced scope and supports a checkpoint prototype, but not annual seasonal claims. Record and obtain any required academic acceptance of this adjustment. The original full-year proposal and the later six-month master plan should be reconciled with the actual submitted scope.

## 3 Data Preparation and Exploration

The offline pipeline prepares and evaluates models independently of the API. Reusable components are under src/streamcast; configuration is in configs/q1-2025.toml. Data and generated artifacts remain outside Git.

The numbered architecture diagram is included in Appendix 1.

### Observed training-period findings

Training-only EDA contains 30,220 zone-hours and 4,375,229 pickups. The mean hourly profile peaks at 18:00 New York time with 5,519.7 pickups across selected zones, based on 63 observed hours. Midtown Center has the largest training total at 352,539 pickups. There are 118 zero-count zone-hours, or 0.39% of the training grid.

The upper-IQR rule flags 579 zone-hours for investigation without removing them. Partial days and exposure counts are reported. These findings describe the selected training sample; they are not citywide, causal or annual-seasonal conclusions. Charts and tables are retained in artifacts/q1-2025/eda/.

## 4 Feature Engineering

| Feature group | Definition and availability |
| --- | --- |
| Zone and calendar | Categorical zone ID; New York hour weekday and weekend status known at H |
| Own-zone lags | Observed counts at H−1 H−2 H−24 and H−168 elapsed hours |
| Rolling means | Means over the previous 3 6 and 24 hours ending before H |
| Neighbour features | Sum and mean of neighbouring-zone counts at H−1 |
| Neighbour count | Number of selected modelled zones in the fixed adjacency graph |

For example, rolling_mean_3h at 10:00 is the mean of counts during 07:00–08:00, 08:00–09:00 and 09:00–10:00. The count during 10:00–11:00 is the unknown target and cannot enter this feature. All historical calculations are independent within each zone.

### GIS contribution

Official taxi-zone polygons define exact queen contiguity: zones touch at an edge or vertex. Neighbour activity therefore enters the model through geographic relationships, making GIS part of the forecasting method as well as its visualization. Multipart records are dissolved by LocationID after checking consistent identities.

The source contains 263 features and 260 distinct IDs. The selected graph has 30 undirected edges. Zone 140 is isolated under exact touches because a tiny polygon overlap with zone 141 prevents that predicate from matching. This is a topology limitation, not a claim of physical isolation. Empty neighbour sets use structural zero sum/mean and neighbour_count = 0; missing observations for existing neighbours remain missing.

### Leakage and missing-history policy

The first 168 hours are a common warm-up period. Null history is preserved in the full dataset; models and baselines use identical complete-history rows. Zone selection and categorical mapping use training data only. Earlier validation/test observations may become history as the replay clock advances, but model parameters remain fixed. UTC daily/weekly lags may refer to a different local clock hour across DST.

Tests perturb target-hour and future counts and verify that features and predictions at H do not change. Other tests check missing-hour handling, zone separation, spatial alignment, chronological boundaries and saved-model consistency.

## 5 Forecasting Methods

| Split in UTC | Start included | End excluded | Eligible rows |
| --- | --- | --- | --- |
| Training | 2025-01-01 05:00 | 2025-03-05 04:00 | 26,860 |
| Validation | 2025-03-05 04:00 | 2025-03-18 16:00 | 6,480 |
| Test | 2025-03-18 16:00 | 2025-04-01 04:00 | 6,480 |

All zones at a timestamp belong to the same split. Training spans 1,511 hours before warm-up; validation and test each span 324 hours. Warm-up excludes 3,360 training rows from every comparison. No method-specific row dropping is allowed.

### Baselines and improved models

The baselines copy the previous-hour, previous-day or previous-week count. The temporal LightGBM model already includes calendar, lag and rolling features. The spatial model adds H−1 neighbour sum/mean and neighbour count. Both are global models shared across the selected zones, using a frozen categorical zone mapping.

Training uses a Poisson objective, learning rate 0.05, 31 leaves, minimum leaf size 40, seed 42 and two CPU threads. The maximum is 500 boosting rounds with validation-MAE early stopping and patience 40. Both real variants reached 500 rounds. Fit-only durations were approximately 1.60 seconds for temporal and 1.77 seconds for spatial. There was no hyperparameter search or post-selection refit.

### Selection and test protection

The spatial model was selected by the lower validation MAE, 20.6626 versus 20.7525. The experiment q1-poisson-v2 froze configuration, model, data and code identities before its first final-test evaluation. An earlier temporal-only validation run is preserved and never evaluated test data. Predictions remain nonnegative fractional expectations without clipping.

### Experimental coverage

Baseline versus ML and the spatial contribution comparison are complete. Calendar-only versus calendar plus history is not implemented, so the master specification’s separate lag-feature experiment remains open. Any subsequent experiment must acknowledge that Q1 final-test results are already exposed; use training/validation for development and do not present repeated Q1 test inspection as a fresh holdout.

## 6 Results

Table 1 reports the preserved q1-poisson-v2 final-test results. Each method is evaluated on the same 6,480 zone-hours and 324 complete forecast hours. No ranking hours are excluded.

| Model | MAE | RMSE | WAPE | P at 5 |
| --- | --- | --- | --- | --- |
| Previous hour | 35.831 | 54.320 | 23.17% | 0.7512 |
| Previous day | 43.580 | 77.646 | 28.18% | 0.7321 |
| Previous week | 25.452 | 40.619 | 16.46% | 0.7765 |
| Temporal and history | 18.709 | 29.117 | 12.10% | 0.8272 |
| Temporal history spatial | 18.609 | 28.891 | 12.04% | 0.8278 |

### Meaning of the metrics

MAE is mean absolute prediction error in pickups per zone-hour. RMSE takes the square root of mean squared error and is more sensitive to large errors. WAPE is the sum of absolute errors divided by total observed pickups; it is undefined if that denominator is zero. P at 5 is the fraction of the predicted five zones that also appear in the observed top five.

Predicted and observed rankings each contain exactly five zones, so Precision@5 equals Recall@5. These are not independent pieces of evidence. Ties use ascending zone ID. The spatial model’s score of 0.8278 corresponds to approximately 4.14 shared zones out of five per hour on average.

### Main findings

The selected spatial model reduces MAE by 26.88% relative to the weekly baseline. Its MAE is 0.53% lower than the temporal/history model. The latter is a small point-estimate improvement; no statistical-significance claim is supported. Baseline improvement and spatial improvement answer different questions and should be reported separately.

### Error analysis and explainability

Saved diagnostics include per-zone, hour-of-day, weekday/weekend and peak/off-peak metrics; peak hours are 16–19 New York time. Time-series plots cover the three busiest training-selected zones. LightGBM gain and split importance are saved for both models. These importance values describe predictive associations, not causation.

The final report should explain particular large errors and compare stable versus volatile zones. It should also discuss why spatial improvement is small and whether performance differs across locations. Existing metrics and plots provide evidence for that discussion, but do not by themselves complete the narrative analysis.

## 7 System Implementation

The numbered architecture diagram is included in Appendix 2.

The service loads the selected model once at startup, validates artifact and runtime identities, and constructs features from bounded history for each request. Forecast timestamps must be UTC and exactly hour-aligned. The supported Q1 interval is 2025-01-08 05:00 UTC through 2025-04-01 03:00 UTC inclusive.

| Route | Purpose |
| --- | --- |
| GET /health and /ready | Liveness and model/data readiness |
| GET /zones and /model | Supported zones metadata and forecast coverage |
| POST /predict | One-hour forecasts for supported zones |
| POST /hotspots | Top-K ranking over the full modelled cohort |
| GET /zone-boundaries | Verified local polygons for the selected zones |
| GET /dashboard | Historical forecast map ranking and zone inspection |

The lightweight HTML/JavaScript dashboard is served by FastAPI, rather than Streamlit. It displays UTC controls and New York EST/EDT labels, ranks unrounded predictions, and rounds display counts to one decimal place. Invalid inputs or unavailable history produce explicit errors. A map-loading failure leaves forecast tables usable. Historical-analysis and model-evaluation views remain future work.

## 8 Testing and Reproducibility

On 26 November 2026, the full existing environment passed 137 Python tests and five JavaScript tests, with no Python skips. One Starlette/AnyIO deprecation warning was non-blocking. These are dated observed results, not a claim that the tests were rerun while preparing this document.

The verification includes synthetic source validation, aggregation, chronological splitting, lag/rolling leakage, spatial topology, model persistence, frozen test gates, API error handling and dashboard geometry contracts. Nine real-artifact checks cover saved-data feature and prediction parity. Earlier service verification checked 140 feature vectors and 120 saved forecasts across seven hours with maximum absolute differences of zero; the shared kernel reproduced all 43,180 offline feature rows.

### Run the existing local service and checks

```bash
MPLCONFIGDIR=artifacts/.matplotlib .venv/bin/python -m streamcast serve \
  --config configs/q1-2025.toml --host 127.0.0.1 --port 8000

# Open http://127.0.0.1:8000/dashboard
MPLCONFIGDIR=artifacts/.matplotlib .venv/bin/python -m pytest -q
node tests/dashboard.test.mjs
```

The server must remain running while the dashboard is open. Existing dependencies and verified local inputs are required. Dependency installation and external acquisition are explicit user setup steps, never automatic preprocessing behavior.

### Environment and saved evidence

Recorded model runtime: Python 3.12.3, DuckDB 2.0.0, LightGBM 4.6.0, NumPy 2.5.4, SciPy 1.18.1, Shapely 2.1.2 and Matplotlib 3.11.2. API direct pins: FastAPI 0.115.12, Pydantic 2.11.4, Uvicorn 0.34.2 and HTTPX 0.28.1. JavaScript tests used Node 20.18.0; Node is not required to serve the dashboard.

Evidence locations: docs/reports/q1-2025 for provenance and preprocessing; artifacts/q1-2025/eda for EDA; artifacts/q1-2025/experiments/q1-poisson-v2 for the frozen experiment; artifacts/q1-2025/service and dashboard for verification reports.

### Reproduction boundary

The original evaluate command enforces the full frozen application-code identity. Later API/dashboard additions therefore trigger its guard. Do not rewrite the freeze to bypass it. Provide a verified historical-code reproduction procedure or a separately identified fresh run, and retain the parity tests for the preserved model. A clean-environment end-to-end reproduction remains to be demonstrated.

## 9 Limitations and Next Steps

| Area | Limit and consequence |
| --- | --- |
| Data duration | One quarter cannot establish annual or cross-season generalisation |
| Geography | Busy training-selected Manhattan zones do not represent all NYC activity |
| Observations | Pickups exclude unserved requests and may reflect supply constraints |
| Replay timing | Assumes completed-hour counts are available promptly; monthly TLC publication is retrospective |
| Spatial reference | Static later-acquired geography and strict touches can create topology artifacts |
| Evaluation | Single short holdout and small spatial gain limit robustness claims |
| Deployment | Local historical service; no production availability or latency guarantee |

### Checkpoint and final-project distinction

The technical checkpoint requires a baseline, improved model, initial evaluation and at least one feature-group comparison. These are implemented. The master specification’s final scope also requires the separate lag-feature experiment, fuller error interpretation, reproducibility handoff and academic documentation. Our five software increments are not the university’s three academic milestones.

### Prioritized follow-up

First, prepare the repository and submission evidence, check all links, and record the six-minute demonstration. Next, document the reduced data scope and HTML dashboard choice. Complete calendar-only versus historical-feature evaluation using training/validation data, add historical/evaluation dashboard views, and expand discussion of large errors and influential features. Finish with a clean-environment reproduction and final report.

Kafka, weather, MLflow, Docker and deep or graph models are optional or portfolio-oriented additions under the supplied plan. The checkpoint does not require them. The implemented JSON metadata and artifact hashes already provide experiment traceability; optional tools should not displace the missing academic evidence.

### Repository delivery

Repository URL: https://github.com/Shanthos-12/capstone-project-CS5998. Commit and push the checkpoint evidence and verify that the assessor can access the repository. Raw data, generated artifacts and environments remain outside Git.

## 10 Checkpoint Submission

### Six minute demonstration plan

| Time | Demonstration |
| --- | --- |
| 0:00–0:40 | Define observed-pickup target one-hour cutoff and 20-zone scope |
| 0:40–1:30 | Show quality summary coverage checks and training-only EDA |
| 1:30–2:20 | Explain splits lag/rolling features and spatial adjacency |
| 2:20–3:20 | Compare baselines and LightGBM and explain the small spatial gain |
| 3:20–4:40 | Load a dashboard forecast inspect a zone and show hotspot ranking |
| 4:40–5:20 | Show API validation and dated automated-test results |
| 5:20–6:00 | Summarize limitations repository commands and remaining work |

### Before submission

Confirm student name, student ID, module details and any required cover template. Verify the official submission fields and deadline. Check the repository link from a reviewer-accessible session. Include the architecture diagram, data-quality report, selected EDA charts, feature definitions, leakage evidence and measured comparison table. Verify that the video is no longer than six minutes and its link is accessible. Explain Q1 scope, optional components and remaining work consistently. Retain the submitted package and submission acknowledgement.

### Sources and traceable evidence

[1] NYC TLC Trip Record Data: https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page. Official monthly trip data and lookup source recorded in local acquisition manifests.
[2] NYC Open Data Taxi Zones: https://data.cityofnewyork.us/Transportation/Taxi-Zones/8meu-9t5y. Boundary source identity is recorded in adjacency.json.
[3] StreamCast master project specification supplied for the alignment review on 26 November 2026, especially sections 20, 23, 26 and 27. Official university instructions remain the controlling submission requirements.

[4] configs/q1-2025.toml and docs/reports/q1-2025: source identities, exclusions, splits and feature coverage.
[5] artifacts/q1-2025/experiments/q1-poisson-v2/freeze.json and test/comparison.csv: frozen model protocol and measured final results.
[6] artifacts/q1-2025/eda/report.md: dated training-sample findings.
[7] tests/ and the 26 November verification session: 137 Python and five JavaScript passes.
[8] README.md and docs/milestone-4-report.md and milestone-5-report.md: service/dashboard behavior and limitations.

The student should verify the evidence, adapt the presentation to the official template, acknowledge assistance according to university policy, and be able to explain each modelling and engineering decision independently.

## Appendix 1 Offline architecture

![Figure A1 Offline preparation training and evaluation architecture](assets/offline-pipeline.png)

Figure A1 Offline preparation training and evaluation architecture

### Module responsibilities

| Modules | Responsibility |
| --- | --- |
| ingestion inspection coverage | Source acquisition identity and completeness checks |
| preprocessing splitting eda | Validated counts chronology zone selection and exploration |
| features spatial | Own-zone history and geographic neighbour history |
| modelling evaluation model_plots | Train freeze evaluate and produce diagnostic evidence |

The fixed polygon source enters spatial feature construction independently of pickup-volume selection. Validation selects the model; test data is reserved for the frozen assessment. Detailed architecture: supporting document 01.

## Appendix 2 Inference architecture

![Figure A2 Historical replay API and dashboard architecture](assets/inference-pipeline.png)

Figure A2 Historical replay API and dashboard architecture

### Request and artifact behavior

Startup verifies model, feature schema, category mapping, source identities and supported library versions. Each prediction reads history strictly before H and applies the saved model without fitting. The dashboard reads the same API response and joins zone polygons by ID. No Kafka producer or consumer participates in this implemented path.

| Status | Meaning |
| --- | --- |
| 200 | Successful health readiness metadata or forecast response |
| 409 | Requested forecast lacks required historical observations |
| 422 | Invalid request unsupported zone or cutoff outside source coverage |
| 503 | Required model data or geometry is unavailable or incompatible |

Geometry failure is independent of forecasting readiness; the map can fail while tables remain usable. Detailed API and dashboard handoffs: supporting documents 05 and 06.

## Appendix 3 Data preparation and EDA evidence

Source coverage is January to March 2025. Counts reconcile as 11,198,026 raw records = 9,827,037 retained Manhattan pickups + 1,370,989 exclusions. The selected modelled zones contain 6,375,525 pickups. Exclusion-reason categories may overlap.

![Figure A3 Observed calendar profiles from training data only](assets/training-calendar.png)

Figure A3 Observed calendar profiles from training data only

The training sample contains 1,511 elapsed hours and 30,220 zone-hours. The peak mean local-hour profile is 18:00, with 5,519.7 pickups per hour across selected zones. Weekday and weekend means are descriptive exposure-adjusted averages for this selected sample.

### Evidence to show during the demonstration

Use the coverage and preprocessing reports to explain exclusions and verified source availability. Use the EDA report to explain partial-day exposure, zero-count hours and retained unusual observations. Data preparation and split details are supplied as documents 02 and 03. The original generated reports remain under docs/reports/q1-2025 and artifacts/q1-2025/eda.

## Appendix 4 Feature definitions and leakage evidence

| Feature | Definition at cutoff H |
| --- | --- |
| zone_id | Frozen categorical mapping for training-selected zones |
| hour_of_day day_of_week is_weekend | Calendar labels in America/New_York |
| lag_1h lag_2h lag_24h lag_168h | Exact elapsed-UTC observation at the named prior hour |
| rolling_mean_3h 6h 24h | Mean over the named preceding window excluding H |
| neighbour_sum_1h neighbour_mean_1h | Sum and mean of graph neighbours observed at H−1 |
| neighbour_count | Fixed count of neighbours among selected zones |

### Numbered verification checks

L1 Target exclusion: changing counts at H and later does not change features at H.
L2 Zone independence: lag and rolling calculations do not cross zone boundaries.
L3 Missing history: absent prior intervals remain missing rather than becoming a previous-row substitute or zero.
L4 Spatial alignment: neighbour inputs use H−1 observations and fixed adjacency.
L5 Chronology: all zones for one timestamp remain in one split.
L6 Training-only decisions: zone selection and learned mappings exclude held-out outcomes.
L7 Model persistence: reloaded models reproduce predictions.
L8 Serving parity: service features and forecasts match preserved offline evidence.

Relevant tests are tests/test_features.py, test_splitting.py, test_spatial.py, test_modelling.py, test_prediction.py and test_service_parity.py. The dated full-suite result is 137 Python passes on 26 November 2026. Synthetic fixtures test transformations; real-artifact checks test compatibility with the Q1 experiment.

Missing-history warm-up is 168 hours. No imputation is performed. An isolated graph node has structural zero neighbour activity and neighbour_count zero, whereas an existing neighbour with missing observations causes incomplete history.

## Appendix 5 Model evaluation evidence

![Figure A4 Preserved final test MAE comparison](assets/test-comparison.png)

Figure A4 Preserved final test MAE comparison

All five methods use the same 6,480 zone-hours. The selected spatial model has MAE 18.609, RMSE 28.891 and Precision@5 0.8278. The weekly baseline has MAE 25.452. The selected model improves MAE by 26.88% over weekly, while the spatial addition improves MAE by 0.53% over temporal/history.

### Supporting results

Supporting document 08 contains the exact measured CSV values. Document 04 records model parameters, splits, validation selection, spatial graph assumptions, results and limitations. Section 6 of this guide explains the metrics and their interpretation.

These are preserved final-test observations, not newly generated results. Model selection used validation MAE before test access. The calendar-only lag-feature experiment remains unimplemented. No significance or causal claim is made for spatial feature importance or the small spatial improvement.

## Appendix 6 Supporting documents and submission checklist

| Number | Included supporting file |
| --- | --- |
| 01 | 01_Architecture.md |
| 02 | 02_Data_Preparation.md |
| 03 | 03_Features_and_Splits.md |
| 04 | 04_Model_Experiments.md |
| 05 | 05_API_Handoff.md |
| 06 | 06_Dashboard_Handoff.md |
| 07 | 07_Run_Instructions.md |
| 08 | 08_Test_Comparison.csv |
| 09 | 09_Dashboard_Verification.json |

All numbered files are in supporting-documents beside this guide. Historical milestone documents describe their completion-time state; the current guide records later API/dashboard additions and the remaining reproduction limitation. Preserve the original experiment freeze rather than editing its identity to match later code.

### Numbered submission checks

S1 Complete student identification and required university cover details.
S2 Confirm the official submission requirements and deadline.
S3 Verify GitHub synchronization and reviewer permissions.
S4 Include this guide, its assets and the numbered supporting documents.
S5 Supply selected generated evidence required by the assessor; do not upload raw datasets or secrets.
S6 Record and verify a demonstration no longer than six minutes.
S7 Verify the video link from a reviewer-accessible session.
S8 State the Q1 scope, historical-replay assumption and pending final-project work.
S9 Check startup and reproduction instructions in the delivery environment.
S10 Retain the submitted package and submission acknowledgement.

None of these checks is automatically marked complete by creating this document. The guide records implemented technical evidence; submission and access checks require explicit verification.

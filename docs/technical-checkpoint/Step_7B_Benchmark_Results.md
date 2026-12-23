# StreamCast Step 7B scaling and training-cost report

Status: **complete**. Generated 2026-12-22T01:08:09.531994+00:00.

Run: `step7b-2026-12-22-v1`. Protocol SHA-256: `f3d0c0e60b04188eee1eeed327a05f165a1d0c3bfb9df4b6efb40f345e34585c`.
Protected files checked: 666; unchanged: True.

## Machine and protocol

CPU: Intel(R) Core(TM) Ultra 7 155H; allowed CPUs: 22; Python: 3.12.3; platform: Linux-7.0.0-44-generic-x86_64-with-glibc2.39.
Memory bytes: `{'MemTotal': 33077321728, 'MemAvailable': 9473581056}`. Initial free disk bytes: 286598025216.
Dependency versions: `{'streamcast-capstone': '0.1.0', 'duckdb': '2.0.0', 'numpy': '2.5.4', 'lightgbm': '4.6.0', 'scipy': '1.18.1', 'fastapi': '0.115.12', 'uvicorn': '0.34.2', 'httpx': '0.28.1'}`.
Prefix order: [3, 6, 12]; 3 repetitions each, sequential fresh workers. Fixed fitting follows all scaling/replay work.

## Preparation scaling

| Months | Repeats completed | Raw rows | Input bytes | Verify median s | Preprocess median s | Split median s | Features median s | Max process RSS MiB | Median prepared output bytes | Failed stages |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 3 month(s) | 3 | 11198026 | 189478400 | 0.333 | 6.710 | 1.702 | 14.351 | 911.871 | 63026531.0 | 0 |
| 6 month(s) | 3 | 24083384 | 408212043 | 0.662 | 13.519 | 3.254 | 39.122 | 976.988 | 135366949.0 | 0 |
| 12 month(s) | 3 | 48722602 | 829985630 | 1.252 | 27.449 | 6.527 | 120.670 | 987.887 | 274775771.0 | 0 |

Timings are worker operation medians. Verification is an extra audit; preprocessing includes its own verification, validation, coverage-aware aggregation, hashing and writes. Outputs are cumulative processed/report bytes after features, not incremental stage sizes. RSS is the maximum lifetime high-water mark of any preparation worker, not a sum or fitting-only memory.
Benchmark-only 70/15/15 chronological splits select their zones from their training portion. They do not redefine annual splits, zones or accuracy. The 12-month case exercises the existing New York DST quarantine and missing-history rules.
Raw scaling measurements, per-stage p95/CPU/RSS, source identities and repeated two-hour replay checks: `/home/shanthosh/Learning/streamcast/artifacts/benchmarks/step7b-2026-12-22-v1-scaling`. API load is disabled; Step 7A remains the serving benchmark. The reused scaling engine retains its original Step 7A report title.

## Controlled fitting cost

Frozen method: `spatial_holiday_trend`; 17 features; 500 fixed boosting rounds; parameters: `{'objective': 'poisson', 'metric': 'l1', 'learning_rate': 0.05, 'num_leaves': 31, 'min_data_in_leaf': 40, 'num_threads': 2, 'seed': 42, 'deterministic': True, 'force_col_wise': True, 'verbosity': -1}`.
Training interval: [2025-01-01T05:00:00+00:00, 2025-09-01T04:00:00+00:00); expected eligible rows: 113260.
Freeze SHA-256: `65566f816723a966cc2911c7244f2013486e5e5b4e2d5524eb650986ff2b485f`.

| Repeat | Status | Rows | Actual rounds | Verify s | Preparation s | Fit s | Serialization s | Whole worker operation s | Peak worker RSS MiB | Model bytes |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | complete | 113260 | 500 | 0.281 | 2.443 | 4.484 | 0.023 | 7.291 | 485.637 | 1799877 |
| 2 | complete | 113260 | 500 | 0.317 | 1.995 | 4.375 | 0.022 | 6.777 | 486.922 | 1799877 |
| 3 | complete | 113260 | 500 | 0.297 | 2.212 | 4.487 | 0.026 | 7.090 | 486.438 | 1799877 |

Fit median seconds: 4.484; p95: 4.487; successful repeats: 3; failed repeats: 0.
Fit timing wraps lgb.train, including lazy Dataset construction/binning. Preparation includes training-row reads, spatial H−1 history, calendar/trend features and matrix/label creation. Verification/imports and model serialization/reload are recorded separately; process wall time also includes interpreter startup. Training RSS includes the whole fresh worker and native allocations; pre/post-fit RSS are cumulative high-water marks, not incremental fitting allocations.
The saved validation choice supplies settings and the fixed iteration count. Only train.parquet and features-train.parquet supply training rows; no validation/test Dataset, early stopping, prediction accuracy scoring, model selection or deployment activation occurs. Disposable model copies stay in this run. Integrity hashing may read protected held-out files as bytes; it does not materialize their targets for fitting.

## Limits and preservation

OS caches are uncontrolled and may be warmed by hashing or earlier repetitions; no cache eviction or unrelated process shutdown occurs. Small repeated samples are descriptive. The earlier one-month Step 7A report remains a separate-session reference, not a controlled speedup baseline. Preparation scaling does not establish full-year event-replay throughput or distributed scalability. Fitting measures the fixed annual training cohort, not a growing-data learning experiment or a new accuracy result.
Before/after hashes include existing raw/prepared/model/result roots, existing benchmark outputs, current code and this protocol. New outputs occupy fresh sibling benchmark directories. Existing paths are never used for writes. A stage, training, timeout or preservation failure prevents completion. Independent reproduction, broader recovery and final handoff remain Step 7 work.

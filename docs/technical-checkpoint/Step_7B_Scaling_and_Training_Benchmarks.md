# Step 7B: workload scaling and controlled training cost

Implemented and verified: 22 December 2026. **Step 7B is complete for the declared local protocol.** This increment extends the [Step 7A benchmark](Step_7A_Benchmark_Runner.md) with three-, six- and twelve-month preparation workloads and a separate fixed-model training-cost measurement. See the [measured report](Step_7B_Benchmark_Results.md). Broader recovery, independent reproduction and final handoff remain separate Step 7 work.

## Scope and protocol

`configs/benchmark-step7b-v1.toml` declares January–March, January–June and January–December 2025 prefixes, in that order, with three repetitions each. Every repetition uses fresh source-verification, preprocessing, split and feature workers. Existing functions retain timestamp/zone exclusions, confirmed-coverage zero filling and New York DST handling. Benchmark-only 70/15/15 whole-hour splits and training-selected zones belong to these disposable preparation workloads; they do not change the annual assessment's split or cohort.

The scaling engine also repeats the existing two-hour, twenty-zone December replay three times in new databases, reconciling completed counts. It does not benchmark a full-year replay. API load is disabled: [Step 7A's report](Step_7A_Benchmark_Results.md) remains the API latency evidence. Its one-month measurements were recorded in a separate session and are a descriptive reference rather than a controlled speedup baseline.

After scaling, three fresh workers fit disposable copies of `spatial_holiday_trend`, using the selected model's frozen parameters, feature order, zone encoding and 500 boosting rounds. Each uses only the original January–August training interval, `[2025-01-01T05:00:00Z, 2025-09-01T04:00:00Z)`, with 113,260 complete-history target rows and seventeen features. Spatial history comes exclusively from `train.parquet` at H−1; other features come from `features-train.parquet` and the existing target-free kernels.

This is a fixed-cost measurement of a previously selected method. No validation/test Dataset, new early stopping, parameter search, accuracy scoring or deployment activation occurs. The saved validation selection supplies the iteration count. These runs do not create a fresh final assessment or demonstrate that more data improves accuracy; the existing November–December results remain the reference.

The original validation fits evaluated validation predictions during boosting and used an early-stopping protocol. Their saved `training_seconds` values are therefore not a controlled speedup baseline for this fixed-round, train-only measurement.

## Run and outputs

Run from `/home/shanthosh/Learning/streamcast`, with the existing environment, local sources and frozen annual preparation/model:

```bash
.venv/bin/python -m streamcast.benchmark_step7b \
  --config configs/benchmark-step7b-v1.toml \
  --run-name my-step7b-v1
```

No downloads or dependency installations occur. The runner refuses either existing output directory. Select a new run name for another attempt; failed runs stay available for review.

```text
artifacts/benchmarks/<run-name>/
  plan.json                      # Protocol, machine/versions, hashes and fixed training contract
  report.json                    # Combined results, failures and preservation verification
  report.md                      # Scaling and fitting tables with measurement limits
  pipeline-comparison.csv        # Prefix timing/RSS/input/output comparison
  training.csv                   # Each fit's preparation, fit, serialization, CPU and RSS
  training-r*/
    job.json, worker.log, result.json, measurement.json
    trained/model.txt            # Disposable copy, never activated

artifacts/benchmarks/<run-name>-scaling/
  plan.json, report.json, report.md, stages.csv
  pipeline-{03,06,12}m-r*/        # Separate preparation configs, data, reports and worker logs
  replay-r*/                     # Separate two-hour replay checkpoints and reports
```

The reused scaling engine retains its Step 7A Markdown report title. The outer Step 7B report identifies this explicitly and includes the scaling directory. Raw measurements, models, prepared data and logs remain ignored by Git; the compact reviewed results report can be tracked in `docs/technical-checkpoint/`.

## Measurement definitions

| Measurement | Meaning |
| --- | --- |
| Source verification | Separate source-manifest, schema, size and checksum audit |
| Preprocessing | Composite verification, timestamp/zone validation, aggregation, coverage handling, hashing and writes; the standalone audit is not subtracted |
| Split / features | Existing chronological selection/splitting and complete-history temporal feature generation, each in a fresh worker |
| Output bytes | Cumulative processed/report file bytes after features, excluding raw inputs, logs and model copies |
| Training verification | Frozen metadata/input hashes and dependency/kernel checks, plus imports used by verification |
| Training preparation | Training-row loading, spatial/calendar/trend features, numerical matrix and labels; Dataset binning remains lazy |
| Fit time | `lgb.train` with the fixed round count, including lazy Dataset construction/binning; excludes matrix creation, validation scoring and serialization |
| Serialization | Save/reload, feature/iteration checks and disposable-model checksum |
| Worker operation / process wall | Worker operation includes its verification/preparation/fitting/serialization; parent process wall also includes interpreter start/IPC |
| Peak memory | Linux `ru_maxrss` converted from KiB to bytes; entire fresh worker including native allocations. Pre/post-fit readings are cumulative high-water marks, not incremental fitting allocations |

Reports retain individual repetitions, CPU time, p50/p95 and errors. Successful-sample summaries never turn an unsuccessful run into a success. Small-sample p95 values use the existing explicit linear interpolation convention and are descriptive. Sequential prefixes and fingerprinting may warm OS caches; no caches or unrelated applications are stopped. Hardware, installed versions, input bytes/rows and configuration hashes are recorded before execution.

## Preservation and failures

Both directories must stay inside the source project's `artifacts/benchmarks` namespace, without symlink traversal or overlap with protected source/experiment outputs. A preflight guard requires at least 20 GiB free disk and 2 GiB reported available RAM; resource availability is checked again before each fit. This is a Linux memory-availability guard, not a continuous memory limiter or a clean-machine reproduction.

Before/after fingerprints cover existing raw/prepared/report/model/result roots, recursively protected experiments, prior benchmark outputs, current Python/dashboard code and this protocol. Only the two fresh Step 7B directories are excluded. Protected held-out files may be read as opaque bytes for integrity hashing; their rows are not used for fitting or model selection.

The worker independently verifies the frozen training contract before each fit. Changed inputs/configuration/kernels/dependencies, invalid training timestamps, incompatible zone encodings and incomplete coverage refuse fitting. Timeouts stop the owned child and retain failed measurements. Failed scaling prevents downstream fits. Preserved output names cannot be reused, and any changed protected file invalidates the combined run.

## Verification

The synthetic test suite is `tests/test_benchmark_step7b.py`. It covers train-only data access with unusable held-out/shared files, absence of validation/early-stopping arguments, real fresh-process training/RSS, disposable serialization, changed frozen/planned inputs, history outside the training interval, invalid protocols, resource refusal, timeout cleanup, failed-stage propagation, prior-benchmark mutation detection and successful combined reporting. Synthetic freezes are explicitly labelled fixtures and provide no real model-selection findings.

All **17 synthetic tests passed** with `.venv/bin/python -m pytest -q tests/test_benchmark_step7b.py` (48.42 seconds). No skips or warnings were reported by this test command.

The real run `step7b-2026-12-22-v1` completed **39 pipeline/replay measurements and three fixed fits**, with no failures. Each of the three independent two-hour replays processed 5,409 events in twelve batches and matched all forty zone-hour counts. The table reports medians over three preparation repetitions:

| Source prefix | Raw trips | Preprocessing seconds | Split seconds | Feature seconds | Maximum preparation-worker RSS MiB |
| --- | ---: | ---: | ---: | ---: | ---: |
| January–March | 11,198,026 | 6.710 | 1.702 | 14.351 | 911.871 |
| January–June | 24,083,384 | 13.519 | 3.254 | 39.122 | 976.988 |
| January–December | 48,722,602 | 27.449 | 6.527 | 120.670 | 987.887 |

The full-year preparation retained **41,809,531** pickups across all geographic Manhattan candidates before benchmark-only zone selection. Its selected-zone grid retained forty unavailable autumn-fold targets and excluded forecasts with incomplete history rather than manufacturing zero counts. The benchmark's fractional split boundaries differ from the preserved annual assessment, as declared above.

Fixed fitting used **113,260 training rows, seventeen features, 500 rounds, two LightGBM threads and seed 42**. Median `lgb.train` time was **4.484 seconds**, p95 4.487 seconds; median training preparation was **2.212 seconds** and median complete worker operation **7.090 seconds**. Maximum whole-worker RSS was **486.922 MiB**, with its high-water mark already reached before fitting. Each disposable model had 1,799,877 bytes and the same SHA-256 as the preserved selected model: `b75d3be70eb805f394e094ff54eacd8a0d0b5a188e4afd1b45cdce50b0df2a0e`. This verifies deterministic model reproduction under these inputs/settings, not a new accuracy assessment.

All **666 protected files**, including previous benchmark outputs, were unchanged. The scaling sub-run independently verified 477 protected files. The original Q1 checkpoint passed all 311 comparisons; the archived Step 5 evaluator returned `Reused saved results: True`, retaining MAE 19.4335, RMSE 29.7222 and WAPE 0.1239546466. The existing integrated Step 6 replay still attached with its saved completed state. The curated results file exactly copies the generated Step 7B Markdown report; raw JSON/CSV, logs, data and models stay in the ignored benchmark directories.

Feature generation dominates measured preparation time and grows faster than raw row count across these prefixes. This identifies a profiling priority; no cause or optimization benefit is established by these timing samples. Peak preparation memory remained below 1 GiB on this machine. Wider event-replay duration, broader recovery and independent environment reproduction remain unverified.

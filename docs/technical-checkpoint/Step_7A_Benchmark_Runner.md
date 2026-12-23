# Step 7A: isolated pipeline and API benchmarks

Implemented and verified: 21 December 2026. **Step 7A is complete:** the runner, reports and declared initial workload have passed the checks below. Broader workload scaling, fitting-time measurement, recovery and independent reproduction remain separate Step 7 work. See the [recorded laptop results](Step_7A_Benchmark_Results.md).

## Protocol declared before measurement

The checked-in `configs/benchmark-step7a-v1.toml` specifies three repetitions of a one-month prefix of the confirmed source months. The runner supports other available prefix lengths through a new protocol and run name; this initial protocol does not claim one/three/six/twelve-month scalability evidence.

Each repetition measures source verification, composite preprocessing/aggregation, chronological split preparation and temporal feature generation in separate fresh processes. Each process reports wall time, user/system CPU time and peak resident memory. The peak covers the process lifetime, including imports and native allocations. It is not incremental memory and cannot be summed across stages. Process wall time including interpreter start/IPC is recorded separately from the worker's operation time.

Preprocessing includes its own source verification, timestamp/zone cleaning, coverage handling, aggregation, output writes and checksums. The separate source-verification stage is an additional audit, so these timings are not an exclusive decomposition of the preprocessing algorithm. Input rows/bytes, retained/excluded rows, output rows and cumulative output sizes remain available in detailed stage results.

Preparation uses benchmark-only 70/15/15 chronological whole-hour splits and training-only zone selection for each workload. These outputs are not a replacement experiment and do not change the frozen annual splits or cohort. No model is fitted, selected or scored. A separate two-hour December replay uses the existing frozen annual model and verifies its counts against the established offline reference.

API profiles use owned temporary servers bound only to an ephemeral `127.0.0.1` port:

- Exploration `POST /predict`, computing the frozen model forecast from preceding observations.
- Attached replay `POST /predict`, returning the saved forecast at the committed simulation clock.
- Attached replay `POST /replay/snapshot`, returning the map's consistent progress/forecast/history snapshot.

Each profile uses a fresh server for every repetition. Startup is measured from launch to a successful readiness response. The first measured request follows readiness; then two unreported-in-summary warmup requests precede 30 requests at concurrency 1 and 30 at concurrency 4, in that order. Raw warmup observations remain in the CSV. Requests use a new TCP connection each time. Latency includes connection, server work, body transfer and JSON decoding; correctness checking follows the timer. Request bursts retain wall time and successful requests/second.

The predeclared warmed p95 target at concurrency 1 is **500 ms**, reflecting a half-second local dashboard interaction goal. A target miss is a performance finding; execution, response correctness and preservation failures are reported separately. Results include success and failure counts. The p50/p95 calculation linearly interpolates sorted successful observations at `(n−1)×q`; failed requests are retained and cannot make a failed run successful.

The client load generator and API server are separate processes, so API RSS is server-only. It is a lifetime peak over startup and all requests, not a per-request allocation measurement. OS page cache is uncontrolled and can be warmed by fingerprinting or earlier repetitions. No caches or other running applications are stopped. Readiness can touch model/data/SQLite state; first-request “cold” means a fresh application after readiness, not a cold disk or untouched cache.

## Run

From `/home/shanthosh/Learning/streamcast`, using the existing environment and local verified inputs:

```bash
.venv/bin/python -m streamcast.benchmark \
  --config configs/benchmark-step7a-v1.toml \
  --run-name step7a-local-v1
```

The separate module entry point leaves the existing CLI, replay source identities and frozen forecasting kernels untouched. No installation or download is performed. The benchmark owns its API servers and stops them after measurement; it does not send load to an existing dashboard server.

Use a new name for every attempt. The runner refuses an existing output directory instead of overwriting previous evidence. Output is confined to the source project's `artifacts/benchmarks/` namespace; paths that escape it, traverse symlinks or overlap source/experiment data paths are rejected.

```text
artifacts/benchmarks/<run-name>/
  plan.json                   # Exact protocol, input/code hashes, machine and versions
  report.json                 # Measurements, summaries, failures and preservation checks
  report.md                   # Readable performance report and limitations
  stages.csv                  # Individual pipeline/replay process measurements
  api-requests.csv            # Every measured/warmup request, including failures
  api-latency.csv             # Successful latency summaries and failure counts
  pipeline-01m-r*/            # Separate config, processed data, reports and stage logs
  replay-r*/                  # Separate replay DB/report and per-profile server logs
```

`plan.json` is written before measurement. Every source/preparation stage uses the existing pipeline functions; preprocessing retains its local-only, manifested coverage contract. Missing inputs fail the stage and stop dependent work. There is no automatic fetching, model retraining or final-test metric recomputation.

## Preservation and failure behavior

Before and after execution, the runner fingerprints existing source/serving configurations, their raw/prepared/report/artifact paths, recursively declared protected configurations, and relevant implementation files. The benchmark namespace is excluded from that protected inventory because it contains the new outputs. Changed, missing or unexpected protected files invalidate the run. This verifies preservation, not an independent clean-machine reproduction.

Each stage has a configured timeout. Owned workers are stopped on timeout or interruption; failed or incomplete worker results stay failed. Each API response is checked against the already reconciled replay forecast, including model, zones, cutoff and numerical parity. Snapshot history must precede the target hour. Failed first/warmup requests stop that load profile. Saved correctness checks do not calculate prediction accuracy or influence model selection.

A JSON/Markdown failure report and worker logs retain genuine blockers. A successful report requires all requested stages/profiles and before/after preservation verification to succeed. Latency-target results remain separate from that execution status.

## Verification and measured results

All **17 benchmark tests passed**:

```bash
.venv/bin/python -m pytest -q tests/test_benchmark.py
```

The tests cover explicit percentile interpolation and empty samples, invalid/unsafe protocols, output-path symlinks, isolated preparation in fresh processes, preserved raw/prepared files, refusal to overwrite a run, missing source manifests, failing and timed-out workers, invalidation on changed protected inputs, actual loopback HTTP cold/warm/concurrent requests with server RSS, retention of failed correctness responses and exclusion of warmups/failures from successful latency percentiles. Test data and native models are explicitly synthetic.

The declared real run, `step7a-2026-12-21-v1`, completed 15 stage measurements and nine owned API-server profiles. Each preparation repetition processed **3,475,226 January raw trips**, retaining **3,089,258** pickups across all geographic Manhattan candidates before benchmark-only zone selection. All **567 HTTP responses** passed correctness checks: 9 first requests, 18 warmups and 540 warmed requests. All **476 protected files** were unchanged.

| Stage | Median elapsed seconds, 3 repetitions | Maximum process RSS MiB |
| --- | ---: | ---: |
| Source verification | 0.122 | 68.645 |
| Preprocessing and aggregation | 2.343 | 658.137 |
| Chronological splits and selection | 0.770 | 94.910 |
| Temporal features | 3.574 | 190.230 |
| Two-hour replay, including initialization and verification | 7.981 | 155.078 |

| API profile | Warm p50 ms, concurrency 1 | Warm p95 ms, concurrency 1 | Warm p95 ms, concurrency 4 |
| --- | ---: | ---: | ---: |
| Computed exploration forecast | 221.142 | 251.097 | 267.663 |
| Saved replay forecast | 3.691 | 4.294 | 27.889 |
| Replay dashboard snapshot | 42.530 | 46.342 | 82.039 |

All three concurrency-1 profiles met the predeclared 500 ms warmed p95 target on this machine. Server startup ranged from approximately **6.63–7.30 seconds**. Maximum API-server lifetime RSS was approximately **264.14 MiB**. These are separate startup and request-latency findings, not a universal service guarantee.

The [curated report](Step_7A_Benchmark_Results.md) records the exact protocol checksum, machine, raw input sizes, sample counts, per-repeat startup/RSS and measurement limits. Full JSON, raw CSVs, isolated data/replay outputs and logs remain under ignored `artifacts/benchmarks/step7a-2026-12-21-v1/`.

Additional preservation checks passed: the original Q1 checkpoint verified all **311 comparisons**, the archived Step 5 runtime returned `Reused saved results: True`, and the original Step 6 run still attached with its existing completed clock and counts. Existing CLI/replay code and forecasting kernels were not modified by this increment.

For this one-month workload, feature generation took longer than composite preprocessing. The replay timing includes model/source initialization and reconciliation, so it is not a bare event-consumer throughput measurement. Wider prefixes and targeted profiling are needed before choosing an optimization. Fitting was not rerun or timed here; a controlled train-only fitting benchmark remains part of the broader Step 7 measurement work.

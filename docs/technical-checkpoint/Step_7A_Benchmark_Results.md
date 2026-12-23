# StreamCast Step 7A benchmark report

Status: **complete**. Generated 2026-12-21T04:18:47.643536+00:00.

## Protocol and preservation

Run: `step7a-2026-12-21-v1`. Protocol SHA-256: `83f10ee56cb364cadcd7223d4504b637b8b973f07394545553fcb2db8f77a6f0`.
Protected input/model/result files: 476; unchanged: True.

No model fitting, selection or accuracy scoring is performed. API correctness compares the existing frozen forecast with reconciled replay output.
All generated preparation data, replay state, logs and measurements are confined to this new benchmark directory. Existing inputs are read-only.

## Machine

CPU: Intel(R) Core(TM) Ultra 7 155H; allowed CPUs: 22; Python 3.12.3.
Platform: Linux-7.0.0-44-generic-x86_64-with-glibc2.39. Memory bytes: `{'MemTotal': 33077342208, 'MemAvailable': 9806880768}`.

## Input workloads

| Workload / repeat | Raw trip rows | Input bytes incl. lookup | Retained pickups | Hourly rows |
| --- | ---: | ---: | ---: | ---: |
| 1 month(s) / 1 | 3475226 | 59170569 | 3089258 | 51336 |
| 1 month(s) / 2 | 3475226 | 59170569 | 3089258 | 51336 |
| 1 month(s) / 3 | 3475226 | 59170569 | 3089258 | 51336 |

## Pipeline measurements

| Workload | Stage | Repeats | Median seconds | p95 seconds | Max worker RSS MiB |
| --- | --- | ---: | ---: | ---: | ---: |
| 1 month(s) | source_verification | 3 | 0.122 | 0.123 | 68.645 |
| 1 month(s) | preprocess | 3 | 2.343 | 2.579 | 658.137 |
| 1 month(s) | split | 3 | 0.770 | 0.820 | 94.910 |
| 1 month(s) | features | 3 | 3.574 | 3.575 | 190.230 |
| configured replay interval | replay | 3 | 7.981 | 8.257 | 155.078 |

Source verification is an extra standalone audit. Preprocessing also verifies sources and combines timestamp/zone validation, aggregation, coverage checks, hashing and Parquet writes. These are composite stage timings, not disjoint internal algorithm timings.
Each stage runs in a fresh worker. RSS is the full process high-water mark, including Python imports and native DuckDB/LightGBM allocations; it is not incremental allocation or a sum across stages. `stages.csv` also records process wall time including interpreter/IPC overhead, CPU time and cumulative workspace output bytes after the stage.
Prefix workload preparation uses the declared benchmark-only chronological fraction split and training-selected cohort. This does not replace the annual experiment boundaries/cohort. The API uses the unchanged annual model.

## API latency

| Mode | Route | Phase | Concurrency | Successes | Failures | p50 ms | p95 ms | Target met |
| --- | --- | --- | ---: | ---: | ---: | ---: | ---: | --- |
| exploration | /predict | first_request | 1 | 3 | 0 | 239.705 | 254.539 | not assessed |
| exploration | /predict | warm | 1 | 90 | 0 | 221.142 | 251.097 | True |
| exploration | /predict | warm | 4 | 90 | 0 | 237.713 | 267.663 | not assessed |
| replay | /predict | first_request | 1 | 3 | 0 | 7.917 | 7.997 | not assessed |
| replay | /predict | warm | 1 | 90 | 0 | 3.691 | 4.294 | True |
| replay | /predict | warm | 4 | 90 | 0 | 22.664 | 27.889 | not assessed |
| replay | /replay/snapshot | first_request | 1 | 3 | 0 | 53.165 | 55.573 | not assessed |
| replay | /replay/snapshot | warm | 1 | 90 | 0 | 42.530 | 46.342 | True |
| replay | /replay/snapshot | warm | 4 | 90 | 0 | 69.586 | 82.039 | not assessed |

Fresh-server startup and server-only lifetime RSS:

| Mode / route | Repeat | Startup seconds | Server RSS MiB | Status |
| --- | ---: | ---: | ---: | --- |
| exploration /predict | 1 | 6.852 | 261.730 | complete |
| replay /predict | 1 | 7.188 | 174.922 | complete |
| replay /replay/snapshot | 1 | 6.646 | 177.035 | complete |
| exploration /predict | 2 | 6.987 | 264.141 | complete |
| replay /predict | 2 | 6.964 | 172.793 | complete |
| replay /replay/snapshot | 2 | 7.303 | 175.918 | complete |
| exploration /predict | 3 | 6.701 | 245.891 | complete |
| replay /predict | 3 | 6.625 | 177.750 | complete |
| replay /replay/snapshot | 3 | 6.807 | 175.988 | complete |

Latency uses actual loopback TCP HTTP on an owned ephemeral localhost port and a new connection per request. The timer includes connect, response transfer and JSON decoding; correctness checks follow the timer. Warmup requests are recorded but excluded from latency summaries. Raw success/failure samples and per-condition throughput are retained.
First-request cold means a fresh application process after readiness checks, not a cold disk cache. Source fingerprinting and prior repetitions can warm the OS page cache; no caches are dropped. Concurrency conditions run sequentially in declared order. Server RSS excludes the load-generator process and cannot be attributed to an individual request.
The predeclared warmed p95 target at concurrency 1 is 500 ms for an interactive local dashboard. Target misses are performance findings, separate from execution/correctness failures.

## Limits and next work

Results describe this machine, workload, repetitions and cache conditions. Other applications were not stopped. Small samples are descriptive; no distributed scalability or production SLA is established. Expanding prefix workloads, broader recovery and independent reproduction remain separate Step 7 work. Missing/failed stages and preservation changes make the run failed; successful samples do not hide failures.

# StreamCast Step 7C workflow recovery report

Status: **complete**. Finished 2026-12-22T03:06:52.104547+00:00.
Protocol SHA-256: `b840d6ef208ef02b2f5e8047850c5f4baacca27e0927c7f0de8bfe06e743ed3a`.

## Verified interruption and reuse

Interruption: `SIGKILL` at `features`; original controller return code: -9.
Published before interruption: `['sources', 'preprocess', 'split']`. Unfinished stage published: False.
Resumed upstream reuse: `['sources', 'preprocess', 'split']`.
Repeated completed CLI invocation reused: `['sources', 'preprocess', 'split', 'features', 'forecasts']`; no additional stage attempts.

## Resumed versus uninterrupted

Runs: `step7c-2026-12-22-v2-resumed` and `step7c-2026-12-22-v2-uninterrupted` in separate workflow directories.
Generated Parquet outputs compared: 45; byte-identical: 45; data-equal: 45.
Scientific report fields equal: True.
Forecast hours: 2; zone forecasts: 40; all comparison checks passed: True.

| Stage | Attempt | State |
| --- | ---: | --- |
| features | 1 | interrupted |
| features | 2 | complete |
| forecasts | 1 | complete |
| preprocess | 1 | complete |
| sources | 1 | complete |
| split | 1 | complete |

## Preservation and limits

Protected original source/model/result/benchmark files: 1410; unchanged: True.
Original annual splits, forecast kernels and model weights are reused read-only. Forecast parity uses each workflow's rebuilt annual history, required to match the frozen history checksum. This is fixed-model walk-forward verification, not new accuracy scoring or an API/dashboard replay test.
Publication authority is one FULL-synchronous SQLite transaction after payload checks and fsync. Restart retries an unfinished stage in a fresh attempt and retains the abandoned attempt. Consumers must resolve SQLite manifests; partial directory contents and JSON summaries are not completion markers.
Storage paths, generation times, source-report hashes, attempt numbers and timing metadata can differ. Comparisons cover every generated Parquet payload, source identities, counts/exclusions, split/selection/eligibility contracts and forecast responses. Raw comparison details, events, logs and attempts remain in ignored artifacts/workflows.
The actual failure is SIGKILL of an owned controller/worker process group. It does not simulate physical power loss, disk loss or distributed delivery. Stage-level recovery and a second isolated run on this machine do not certify clean-machine/environment reproduction. EDA, training, assessment publication and API deployment are outside this workflow; their original evidence stays preserved.

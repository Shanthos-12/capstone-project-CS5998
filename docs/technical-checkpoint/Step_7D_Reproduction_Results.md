# StreamCast Step 7D reproduction report

Status: **complete**. Finished 2026-12-22T13:42:40.493980+00:00.
Protocol SHA-256: `b3bf8da7ad8eabe6877356de4c7493fd5e44380c92e2ebaac0ad8ede0609395e`.

## Reproduction scope

Separate local Git checkout plus a recorded current-working-tree overlay, and a separate virtual environment with copied installed dependency files. Same host, operating system and base Python. No package downloads/installations, model fitting or accuracy scoring.
Git HEAD: `3202cbadf233f0780dde536c05aac974a49ad17e`. Reference: `step7c-2026-12-22-v2-uninterrupted`.
Environment probe passed: complete.
Frozen metadata relocation changes only absolute freeze.inputs keys. Original freeze, model weights and saved assessment bytes remain preserved; the mapping and checksums are recorded separately.

## Data and forecast comparison

Generated Parquet files: 45; byte-identical: 45; data-equal: 45.
Forecast hours: 2; zone forecasts: 40; all data/scientific/forecast comparisons equal: True.
API/dashboard smoke test: complete.

## Preservation and limits

Original source/model/result/artifact files checked: 1844; unchanged: True.
Original dependency image unchanged: True.
All checkout, copied inputs, relocated metadata, environment, rebuilt data, logs and comparisons stay under this fresh artifacts/reproductions run. Original Git index/worktree/model/results are not written by the reproduction runner.
This verifies separate-checkout and separate-environment execution using a local dependency image. It does not certify an independent package resolver/install, another host/OS/base interpreter, new training/accuracy, a new browser walkthrough or full-year event-replay throughput.

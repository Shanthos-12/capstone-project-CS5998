# Step 7C: restartable workflow and recovery verification

Implemented and verified: 22 December 2026. **Step 7C is complete for the declared local preparation/forecast workflow.** This increment adds stage-level restart and reuse for local source verification, preprocessing, chronological splitting, temporal features and fixed-model forecast verification. It preserves the checkpoint, annual model/assessment and Step 7A–7B benchmark outputs. See the [final recovery results](Step_7C_Workflow_Recovery_Results.md). Clean-environment reproduction and final handoff remain open.

## What the workflow covers

```mermaid
flowchart LR
    A[Local sources and manifests] --> B[Source verification]
    B --> C[Pickup validation and aggregation]
    C --> D[Chronological splits and training-only zones]
    D --> E[Past-only temporal features]
    D --> F[Frozen-model forecast verification]
    E --> F
    G[Preserved frozen annual bundle] --> F
    H[(Workflow SQLite ledger)] --- B
    H --- C
    H --- D
    H --- E
    H --- F
```

The default protocol rebuilds all twelve 2025 months using the existing annual UTC split boundaries and training-selected twenty-zone policy. Unlike the fractional preparation benchmarks, this uses the original annual split contract. It does not change the original source configuration or overwrite its outputs.

Each workflow stage runs in a fresh worker and receives its own stable attempt directory. Dependencies are copied from already-published upstream manifests, verified before use and checked again after processing. The existing preprocessing, splitting and feature kernels remain unchanged. Raw sources are local and read-only; missing inputs are never fetched or treated as zero demand.

The final stage generates the two configured December 1 forecasts from the new workflow's rebuilt `modeling-hourly.parquet`, using the preserved selected model. Its history must match the already-verified frozen history checksum, cohort and training cutoff. This is fixed-model walk-forward forecast parity. It does not fit or select a model, score accuracy, advance the raw-trip replay clock or deploy an API. The integrated replay/API/dashboard evidence remains in [Step 6](Step_6_Replay_API_Dashboard.md).

## Commands

Run from `/home/shanthosh/Learning/streamcast`, using existing local inputs and dependencies:

```bash
.venv/bin/python -m streamcast.workflow \
  --config configs/workflow-step7c-v1.toml \
  --run-name my-annual-workflow-v1
```

To pause after a published split stage, add `--stop-after split`. Resume with the same configuration and run name, omitting `--stop-after`. Running a completed workflow again verifies its dependencies and outputs, then reuses completed stages without creating new stage attempts. JSON summaries can be regenerated this way; SQLite remains the authority.

Run the separate interruption-and-comparison demonstration with a new verification name:

```bash
.venv/bin/python -m streamcast.workflow_verification \
  --config configs/workflow-step7c-v1.toml \
  --run-name my-step7c-verification-v1
```

This launches an owned workflow process group, waits until the feature worker is recorded as running, sends that group `SIGKILL`, and checks that the feature stage has no published manifest. It restarts the same workflow, builds a second uninterrupted workflow, compares them, and invokes the completed workflow again to verify full reuse. Only processes launched for this demonstration are signalled. It requires POSIX process groups/file locks and the existing Linux resource guard; no downloads, installations or existing-server shutdowns occur.

## Outputs and publication

```text
artifacts/workflows/<workflow-run>/
  .workflow.lock                 # One controller/worker lineage per run
  state.sqlite3                  # Authority: plan, stages, attempts, event history
  report.json                    # Replaceable summary, not restart authority
  attempts/<stage>-0001/
    pipeline.toml, job.json       # Exact private configuration and work request
    worker.log, receipt.json      # Execution evidence, not publication markers
    processed/, reports/         # Private copied inputs and generated payloads
  attempts/<stage>-0002/         # Retry; earlier attempts remain intact

artifacts/workflows/<verification-name>/
  plan.json, report.json, report.md
  interrupted.log, resumed.log, uninterrupted.log, reused.log
  comparison/report.json
artifacts/workflows/<verification-name>-resumed/
artifacts/workflows/<verification-name>-uninterrupted/
```

All generated data, SQLite files, logs and comparison details stay ignored by Git. The compact reviewed Markdown recovery report can be tracked alongside this guide.

Publication is a manifest pointer committed with stage completion in **one `synchronous=FULL` SQLite transaction**, after payload checksums, copied-input checks, configuration/input checks and payload/directory `fsync`. Attempts are never renamed, so their recorded paths remain valid. Consumers resolve the SQLite publication, not files discovered in a partially populated directory. These are local SQLite/filesystem guarantees; physical power or storage failure is not certified.

The ledger allocates an attempt before writing its directory or copying inputs. A crash during setup therefore also leaves a recoverable attempt number. An unfinished `running` attempt becomes `interrupted` on restart and is retried from the beginning of that stage in a fresh directory. Completed upstream stages stay published and are reused only after validation. A worker inherits the controller's file-lock descriptor, preventing a new controller from using the run while an orphaned worker still owns it.

## Refusal and recovery policy

| Condition | Behavior |
| --- | --- |
| Interrupted/failed unfinished stage | Preserve its attempt, validate prior publications, retry that stage in a fresh attempt |
| Existing valid complete stage | Recheck payload set, sizes/hashes, configuration/code/input identity and dependency-manifest digests; reuse |
| Changed/missing/corrupt published output | Refuse downstream reuse; preserve evidence; restore verified original bytes or select a new run name |
| Changed source/manifest/configuration/model/code/dependency | Refuse the old run identity; use a separately declared run |
| Missing source or incomplete ingestion coverage | Stop before downstream publication; never synthesize zero pickups |
| Concurrent controller or surviving worker | Refuse the second writer while the run lock is held |
| Worker timeout or exception | Stop the owned worker, leave the stage unpublished and retain diagnostics |
| Inconsistent/corrupt SQLite authority | Refuse reuse rather than rebuilding state from untrusted summary files |
| Output path/symlink escapes workflow namespace | Refuse the operation |

Preflight disk/RAM guards are inherited from the existing benchmark utility. They check available resources, not a continuous memory limit. New outputs are confined to `artifacts/workflows`; other raw/prepared/model/result roots and existing benchmarks are fingerprinted before and after. Source identities, acquisition manifests, timezone rules, Python/dependency versions and current implementation hashes are part of the restart contract. Integrity hashing can read existing held-out files as bytes; forecast generation uses only preceding observations, and no assessment targets are rescored.

## Comparison policy and limits

The recovery suite passed **31 tests** on 22 December 2026 (104.45 seconds):

```bash
.venv/bin/python -m pytest -q tests/test_workflow.py
```

Fixtures are explicitly synthetic. Cases cover publication failures on both sides of the SQLite commit, interruption during input setup and during recovery itself, missing/changed sources and ordinary-hour coverage, incompatible frozen models, modified/missing/extra/symlink payloads, dependency/SQLite corruption, worker timeouts, actual process-group termination, a surviving orphaned worker's lock, private-history prediction, duplicate/null/schema-aware Parquet comparison, completed reuse and detection of earlier benchmark changes. They do not fabricate real-data model findings or simulate physical power loss.

The final annual-data acceptance run is **`step7c-2026-12-22-v2`**, using the expanded all-artifact preservation inventory. All twelve months were rebuilt in separate resumed and uninterrupted directories. The actual process-group `SIGKILL` left source verification, preprocessing and splitting published, with feature attempt 1 unpublished. Restart recorded that attempt as interrupted, reused those three upstream stages, completed feature attempt 2 and generated the configured two-hour forecast sample from private rebuilt history.

| Acceptance check | Verified result |
| --- | --- |
| Generated Parquet outputs | All 45 byte-identical between resumed and uninterrupted runs |
| Scientific report fields | Source identities, exclusions/counts, zone selection, splits and feature eligibility equal |
| Frozen-model sample forecasts | All 40 zone forecasts across two hours equal |
| Rebuilt annual history | Byte-identical to the verified frozen annual history |
| Completed CLI invocation | All five stages reused; no additional stage attempts |
| Current implementation/input identity | Both completed runs still match the recorded 83-file contract |
| Protected original artifacts/inputs | All 1,410 files unchanged, including 722 existing benchmark files |
| Original Q1 checkpoint | All 311 comparisons verified |

The [curated recovery report](Step_7C_Workflow_Recovery_Results.md) exactly copies the generated Markdown from the final acceptance directory. Detailed manifests, attempts, events, worker logs, private data and comparison JSON remain under ignored `artifacts/workflows/`. This is verified local process recovery and deterministic rebuilding, with the limitations below.

The comparer opens completed SQLite authorities read-only, validates every published payload and requires identical input contracts. It compares all generated Parquet outputs: identical byte hashes pass directly; otherwise exact schema and bidirectional `EXCEPT ALL` comparisons preserve duplicate multiplicity and null semantics. Explicit source, count/exclusion, zone-selection, split, feature-eligibility and forecast fields are also compared. Storage paths, generation timestamps, input-report hashes, attempt identifiers and elapsed times are allowed to differ; original evidence is retained rather than rewritten to manufacture byte parity.

The recovery run and uninterrupted run share this machine and environment. This demonstrates isolated rebuilding and process recovery; clean-machine/environment reproduction remains open. Training, EDA, final-assessment publication and API deployment are not orchestrated by this workflow. Their existing deliverables remain preserved. Full-year event-replay throughput, distributed processing and physical power-loss durability are not established by this increment.

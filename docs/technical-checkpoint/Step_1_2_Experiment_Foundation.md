# StreamCast: checkpoint preservation and expanded experiment foundation

Implementation date: 2 December 2026.

This implements Steps 1–2 of the [proposal-aligned roadmap](StreamCast_Proposal_Aligned_Implementation_Roadmap.md). The checkpoint is preserved, the new experiment is defined, and timestamp/coverage handling is implemented and tested with synthetic inputs. A full-year data or modelling run has **not** been completed.

## 1. Preserved checkpoint

The local snapshot is `artifacts/checkpoint-preservation/2026-12-02-before-year2025-v1/`. It contains 185 copied files, totalling 81,055,899 bytes: pre-change source/tests/configuration, checkpoint documentation, Q1 processed outputs, reports, models and saved evaluation evidence. Fifteen raw/input-provenance files were hashed in place; the raw files were not changed or duplicated.

The snapshot records package versions, Python/platform information, Git revision and dirty working-tree state. Its manifest SHA-256 is `bf8f30849be93eefc55e4282f57ff94ba2e5f5413ec95d5aee435071090d2967`. It is a local recovery copy with integrity checks, not a remote backup or a tamper-proof archive. Large artifacts remain ignored by Git.

Run from the project root:

```bash
.venv/bin/python -m streamcast verify-checkpoint --snapshot artifacts/checkpoint-preservation/2026-12-02-before-year2025-v1
```

This checks preserved copies plus original Q1/raw files: 311 file comparisons passed after implementation. Current development source is allowed to change; the preserved source copy must still match its recorded hash. The existing Q1 configuration, model freeze, test-access record and results remain intact.

### Recovering the original training implementation

Before this work, API/dashboard development had already changed the source relative to the model freeze. The pre-change workspace therefore cannot be described as the exact training implementation. The frozen evaluator correctly refuses a mismatching implementation.

Local Git revision `d37c1beff03c9c164868c45bee9bc2c4bd358f22` matches all 17 module hashes in the `q1-poisson-v2` freeze, with no extra Python modules. Those exact files were recovered into `artifacts/checkpoint-preservation/q1-poisson-v2-training-source/src/streamcast/`; `recovery-manifest.json` records their hashes and source revision. No freeze checks were weakened.

With the existing saved `test/report.json` present, this command was verified to check and return the saved results without retraining or performing a new test evaluation:

```bash
PYTHONPATH=artifacts/checkpoint-preservation/q1-poisson-v2-training-source/src .venv/bin/python -m streamcast evaluate --config configs/q1-2025.toml
```

The stored spatial LightGBM test MAE remains 18.6094. This is the existing checkpoint result, not a new finding. Do not delete `test/report.json` or `test-access.json`. Absolute input paths in the old freeze mean moving this bundle to another machine requires a separately documented recovery process; the freeze must not be silently rewritten. A clean-machine retraining reproduction is still future work.

## 2. New experiment definition

Configuration: `configs/year2025-v1.toml`.

| Choice | Definition |
| --- | --- |
| Task | Predict observed pickups during hour H from information before H |
| Sources | Official monthly 2025 Yellow Taxi files and existing geographic inputs |
| Geography | 20 Manhattan zones, selected using this experiment's training volumes only |
| Training | 2025-01-01 05:00 UTC to 2025-09-01 04:00 UTC; 5,831 clock hours |
| Validation | 2025-09-01 04:00 UTC to 2025-11-01 04:00 UTC; 1,464 clock hours |
| Final test | 2025-11-01 04:00 UTC to 2026-01-01 05:00 UTC; 1,465 clock hours |
| Intervals | Half-open; boundaries correspond to midnight New York time |
| Model selection | Validation MAE; planned maximum 12 candidate fits, not yet an enforced training budget |
| History | Lags 1/2/24/168 hours; shifted rolling windows 3/6/24 hours; complete 168-hour history required |
| Seed | 42 |
| Previous exposure | Q1 test has been inspected and is now development history |

These are clock-hour counts, not confirmed observed or eligible sample counts. Actual eligibility is determined only after successful source ingestion and coverage checks. The later test period must not guide feature selection or tuning.

Output locations are isolated:

- `data/processed/year2025-v1/`
- `docs/reports/year2025-v1/`
- `artifacts/year2025-v1/`

Configuration loading resolves symlinks and rejects overlap between these output directories, raw sources and the Q1 directories. A write-once definition records configuration SHA-256, source-code hashes at definition time, dependency versions, planned calendar/splits and local input identities. Once defined, changing the configuration in place is rejected; use a distinct experiment ID and output paths for a revision.

```bash
.venv/bin/python -m streamcast init-experiment --config configs/year2025-v1.toml
.venv/bin/python -m streamcast coverage --config configs/year2025-v1.toml
```

Initialization succeeded with status `defined_not_run`. Its record is `artifacts/year2025-v1/experiment-definition.json`. The coverage audit verified the available January–March files and lookup, and reported nine missing months, April–December. Exit code 2 is the expected incomplete-coverage result. The audit for a new experiment checks provenance, schema and row-count integrity without exploring target distributions. Planned calendar hours are not treated as evidence that missing data exists.

No external download or dependency installation was performed. Before Step 3 acquisition, provide the official source, local destination and exact commands for the user to run. Preprocessing never fetches missing files itself.

## 3. Timestamp and coverage contracts

Raw timestamps retain their documented modelling interpretation as timezone-naive New York wall time. Derived keys are elapsed UTC hours, stored in explicitly named naive-UTC columns. Local labels and UTC offsets remain available for interpretation; features never use row position as elapsed time.

| Situation | Implemented behavior |
| --- | --- |
| Spring-forward nonexistent local hour | Reject records carrying that local hour; do not invent a grid hour |
| Autumn repeated local hour under original `fail_month` | Refuse the requested run before publishing outputs |
| Autumn repeated local hour under new `quarantine_hours` | Audit affected raw records once; retain both UTC grid hours with NULL counts and `coverage_status=ambiguous_local_time` |
| Known source hour with no accepted pickups in a zone | Count is zero and `coverage_status=covered` |
| Missing file, invalid manifest or corrupt file | Fail preflight; do not synthesize that month |
| No source pickups in an ordinary hour anywhere in the source file | Refuse publication because that hour's coverage cannot be confirmed |
| Coverage flags or quarantine manifest disagree with the calendar | Refuse downstream split/feature preparation |

On 2 November 2025, local 01:00 occurs at both 05:00 UTC and 06:00 UTC. The source's naive local timestamp cannot reliably assign a pickup to one fold. Both counts therefore remain unknown. The join excludes ambiguous labels from UTC assignment so one raw event is never duplicated into both hours. No heuristic assignment or trip deduplication is performed.

The full November calendar has 721 elapsed hours: 719 unambiguous hours requiring source-hour evidence and two quarantined folds. These are calendar facts, not measured November trip findings. `covered` means the ingestion contract was satisfied; it does not prove complete real-world vendor reporting.

The new experiment requires a known target and every hour in `[H−168h, H)` to be observed. It excludes the two unknown target hours and all targets whose required history overlaps them. If the surrounding data is complete, eligibility resumes at 9 November 2025 07:00 UTC. The timeline is never compressed and unknown counts are never imputed as zero. The original Q1 experiment keeps its legacy feature-specific eligibility policy and saved outputs.

### Stage outputs and failure behavior

Preprocessing version `pickup-validation-v3` adds `coverage_status` to newly generated hourly outputs, plus explicit quarantined-hour and unavailable-row counts in the report. The existing rejection mask bits retain their meanings; an additional bit records ambiguous local timestamps. Raw row offsets identify positions in an immutable file, not unique real-world trips.

Splits retain all clock hours and assign every zone at a timestamp together. Features retain NULL targets/history in `features-all.parquet`; eligible split files contain only usable targets. Feature reports distinguish unavailable targets from other missing-history exclusions.

Source hashes are checked, outputs are staged and reports are published last using the existing locks. Missing/corrupt-input tests verify that existing valid outputs are preserved. Multi-file publication is not a single filesystem transaction: after an interruption, mismatching report/file hashes must block consumers and the isolated run must be rebuilt. General checkpoint/resume orchestration remains Step 7 work.

The existing Q1 API/dashboard remains on its existing model and data. The serving loader currently requires complete history and has not been extended to serve the new nullable annual dataset; that integration belongs to Step 6. Do not point the production/demo command at the new configuration and assume annual serving is ready.

## 4. Verification and remaining work

Synthetic tests cover both DST transitions, both repeated UTC folds, raw-row reconciliation, missing ordinary hours, nullable-versus-zero semantics, unchanged raw files, history exclusion and recovery, fixed UTC boundaries, protected/symlinked output paths, changed definitions and checkpoint corruption. Existing leakage, training-only zone selection and saved-Q1 parity tests remain applicable.

Verification on 2 December 2026: **156 Python tests passed**, no skips, in 136.19 seconds, with one existing Starlette/AnyIO deprecation warning. After the final configuration-definition guard was added, all eight setup/protection tests passed again. The checkpoint verifier passed all 311 file comparisons. The annual coverage command returned the expected exit code 2 for nine missing inputs.

ASGI tests require normal local event-loop/socket permissions; the restricted sandbox stalled at TestClient startup, and the complete suite passed outside it. Test discovery now explicitly targets `tests/` to avoid collecting the preserved snapshot as a second test suite.

Remaining work is separate from Steps 1–2: acquire/validate the later months, execute the expanded pipeline, add the proposed baseline/features, select and assess models, adapt annual serving, benchmark, and complete a clean-machine reproduction. No additional model accuracy, full-year data quality or performance claim is made here.

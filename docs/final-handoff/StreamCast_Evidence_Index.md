# StreamCast evidence index

22 December 2026 · [Contents](README.md)

## How to use this index

The **tracked evidence** column is intended to be readable on GitHub after publication. The **full local record** column identifies ignored experiment artifacts for deeper inspection; it is not a promise that those paths are downloadable. File paths in backticks are relative to the repository root. The separate asset archive includes the annual inputs/prepared data/model/assessment listed in its [manifest](evidence/annual-assets.manifest.json); it does not include entire benchmark, workflow, reproduction or Q1 preservation directories.

Recorded experiment findings below come from their dated runs. They have not been presented as new Step 7E training or evaluation.

## 1. Data, methods and application

| ID | Claim and tracked evidence | Full local record |
| --- | --- | --- |
| E01 | Proposal scope and decisions: [roadmap](../technical-checkpoint/StreamCast_Proposal_Aligned_Implementation_Roadmap.md), [engineering depth plan](../technical-checkpoint/StreamCast_Capstone_Depth_and_Engineering_Plan.md) | Original user-supplied project proposal and student guide; these are reference documents, not new executable instructions. |
| E02 | Q1 preservation and annual timestamp/coverage design: [Steps 1–2](../technical-checkpoint/Step_1_2_Experiment_Foundation.md) | `artifacts/checkpoint-preservation/2026-12-02-before-year2025-v1/`; 311 recorded comparisons. Not in annual archive. |
| E03 | Annual preparation: [Step 3 guide and counts](../technical-checkpoint/Step_3_Expanded_Data_and_EDA.md), [source inventory](evidence/source-manifests.json), [coverage](evidence/coverage-report.json), [preparation audit](evidence/preprocessing-report.json) | `data/raw/` and `docs/reports/year2025-v1/`. 48,722,602 source rows; 41,809,531 retained Manhattan pickups. Scope exclusions are not all corrupt trips. |
| E04 | Training-only EDA: [monthly pattern figure](../technical-checkpoint/assets/year2025-training-months.png), [neighbour figure](../technical-checkpoint/assets/year2025-training-neighbours.png), explanations in [Step 3](../technical-checkpoint/Step_3_Expanded_Data_and_EDA.md) | `artifacts/year2025-v1/eda/` and supplementary training EDA. One year supports within-year patterns, not stable multi-year seasonality. |
| E05 | Splits/features: [split report](evidence/split-report.json), [feature report](evidence/feature-report.json), [selected zones](evidence/selected-zones.json), [Step 4](../technical-checkpoint/Step_4_Validation_Comparison.md) | Frozen annual prepared data and `validation-ablation/freeze.json`. Same timestamps across zones; train-only cohort; features strictly before H. |
| E06 | Baseline/improved-method selection: [Step 4](../technical-checkpoint/Step_4_Validation_Comparison.md), [validation CSV](../technical-checkpoint/supporting-documents/10_Annual_Validation_Comparison.csv), [ablation chart](../technical-checkpoint/assets/year2025-validation-ablation.png) | `artifacts/year2025-ablation-v1/validation-ablation/`. Four baselines and seven LightGBM variants, selected using validation MAE only. |
| E07 | Fixed final assessment: [Step 5](../technical-checkpoint/Step_5_Frozen_Model_Assessment.md), [comparison CSV](../technical-checkpoint/supporting-documents/11_Annual_Final_Test_Comparison.csv), [comparison image](../technical-checkpoint/assets/year2025-final-test-comparison.png), [hourly error image](../technical-checkpoint/assets/year2025-final-test-hourly-errors.png) | `artifacts/year2025-ablation-v1/final-test/`, including per-key predictions, metrics, coverage and assessment provenance. |
| E08 | Annual serving/dashboard: [annual dashboard guide](../technical-checkpoint/Step_6_Annual_Dashboard_Integration.md), [history](../technical-checkpoint/assets/year2025-dashboard-history.jpg), [forecast](../technical-checkpoint/assets/year2025-dashboard-forecast.jpg), [evaluation](../technical-checkpoint/assets/year2025-dashboard-evaluation.jpg) | Frozen annual model/history and saved assessment. Screenshots are historical recorded examples, not a public running URL. |
| E09 | Raw-trip runner: [replay guide](../technical-checkpoint/Step_6_Trip_Event_Replay.md) | `artifacts/year2025-ablation-v1/trip-replay/`. SQLite progress and reconciliation; no blind deduplication. |
| E10 | End-to-end shared clock and restart: [integrated acceptance record](../technical-checkpoint/Step_6_Replay_API_Dashboard.md), [clock](../technical-checkpoint/assets/year2025-integrated-replay-clock.png), [map](../technical-checkpoint/assets/year2025-integrated-replay-map.png) | `artifacts/year2025-ablation-v1/trip-replay/step6-integrated-v2/`. 5,409 events / 12 batches / 40 matching zone-hours, recorded real browser/server restart evidence. |

## 2. Engineering evidence and handoff

| ID | Tracked evidence | Full local record and limits |
| --- | --- | --- |
| E11 | [Step 7A protocol](../technical-checkpoint/Step_7A_Benchmark_Runner.md), [measured results](../technical-checkpoint/Step_7A_Benchmark_Results.md) | `artifacts/benchmarks/step7a-2026-12-21-v1/`; 567 correct HTTP responses, 476 protected files unchanged. Local cache conditions and workload stated. |
| E12 | [Step 7B protocol](../technical-checkpoint/Step_7B_Scaling_and_Training_Benchmarks.md), [measured results](../technical-checkpoint/Step_7B_Benchmark_Results.md), [hardware snapshot](evidence/benchmark-hardware.json) | `artifacts/benchmarks/step7b-2026-12-22-v1/` and sibling `-scaling/`; 3/6/12-month preparation, three fixed training fits, 666 protected files unchanged. |
| E13 | [Step 7C guide](../technical-checkpoint/Step_7C_Workflow_Recovery.md), [final results](../technical-checkpoint/Step_7C_Workflow_Recovery_Results.md) | `artifacts/workflows/step7c-2026-12-22-v2/` and siblings `-resumed/`, `-uninterrupted/`; actual interruption, 45 identical Parquets and 40 equal forecasts, 1,410 protected files unchanged. Earlier v1 is preliminary. |
| E14 | [Step 7D guide](../technical-checkpoint/Step_7D_Reproduction.md), [measured results](../technical-checkpoint/Step_7D_Reproduction_Results.md), [dependency snapshot](evidence/dependency-versions.json) | `artifacts/reproductions/step7d-2026-12-22-v1/`; 45 identical Parquets, 40 matching forecasts, 12 HTTP checks, 1,844 protected files unchanged. Same-host copied-dependency mode. |
| E15 | [Final architecture](StreamCast_Final_Architecture.md), PNG/SVG/Mermaid sources | Annual, replay, workflow and reproduction/handoff diagrams. Original Q1 images remain historical evidence. |
| E16 | [Run guide](StreamCast_Final_Run_Guide.md), [asset manifest](evidence/annual-assets.manifest.json), [Step 7E verification](evidence/handoff-verification.json), [submission code](../../src/streamcast/submission.py), [synthetic tests](../../tests/test_submission.py) | `artifacts/handoff/step7e-2026-12-22-v2/`; exact 148-file archive, checked local relocation, saved-model/assessment loading and owned HTTP smoke checks. No new fit/accuracy scoring. |
| E17 | [Access/submission record](StreamCast_Access_and_Submission_Check.md), [access audit JSON](evidence/access-audit.json) | Anonymous GitHub results, Drive discovery and asset availability status. Public archive/final report still require completion. |
| E18 | [Reproducibility appendix draft](Appendix_A_Reproducibility_Checklist.md), [updated final report](final-report/StreamCast_Final_Report_Kafka_Update.docx) | The 23 December report includes the current appendix and local Kafka evidence. The separate checklist retains its original handoff scope. |
| E19 | [Kafka experiment](../technical-checkpoint/Kafka_Experiment.md), [verified results](../technical-checkpoint/Kafka_Experiment_Results.md) | `artifacts/year2025-ablation-v1/kafka-replay/kafka-acceptance-20261223-v2/acceptance.json`. 5,409 trips, 14 logical envelopes and 17 delivered records; all 40 zone-hour counts and forecasts match the reference. Consumer kill/restart, producer resend and API restart verified; 65 regression tests passed. One local broker/partition and a two-hour sample, with no new model training or accuracy assessment. |
| E20 | [Kafka UI walkthrough](../technical-checkpoint/Kafka_UI_Demo.md), [six-minute script](StreamCast_Six_Minute_Demo_and_Presentation_Script.md) | `artifacts/kafka-ui-20261223/ui-verification.json`, [messages](assets/kafka-ui-messages.png) and [hour completion](assets/kafka-ui-hour-completion.png). Read-only local UI and retained messages verified; all 17 payload hashes match the inbox. The updated report embeds the actual hour-end screenshot. UI read-only mode is not broker ACL enforcement. |

## 3. Scientific results to cite consistently

| Item | Preserved result |
| --- | --- |
| Cohort and grid | 20 training-selected Manhattan zones; 175,200 selected zone/hour rows before warm-up/coverage filtering. |
| Train | `[2025-01-01T05:00Z, 2025-09-01T04:00Z)`; 113,260 complete-history training rows. |
| Validation | `[2025-09-01T04:00Z, 2025-11-01T04:00Z)`; 29,280 common eligible rows. |
| Final assessment | `[2025-11-01T04:00Z, 2026-01-01T05:00Z)`; 25,900 eligible rows / 1,295 complete-cohort hours. |
| Selected method | `spatial_holiday_trend`; validation MAE 17.6547; fixed after validation. |
| Final MAE / RMSE | 19.4335 / 29.7222 pickups per zone-hour. |
| Final WAPE | 0.1239546466 as a fraction, approximately 12.40%; not “87.60% accuracy.” |
| Previous-hour baseline final MAE | 33.5347 on the same eligible keys. |
| Spatial-only final MAE | 19.3699; slightly lower after test inspection, with no change to the preselected model. |
| Final top-five precision / recall | 0.81173745; equal-sized top-five sets make these coincide. Ascending zone ID resolves ranking ties. |

The source timestamp policy is `America/New_York` with UTC chronology. Both uncertain autumn hours remain unknown; the November eligibility gap includes subsequent look-back warm-up. Missing history is retained as null and ineligible rows are excluded consistently across methods. Poisson forecasts are nonnegative fractional values without clipping; WAPE is undefined/null when actual-count sums are zero. The one-year, busy-zone cohort and retrospective availability assumptions limit generalisation. Feature gain is associational, and small score differences are not significance tests.

## 4. Code map

| Responsibility | Code |
| --- | --- |
| Sources and coverage | [ingestion](../../src/streamcast/ingestion.py), [coverage](../../src/streamcast/coverage.py), [preprocessing](../../src/streamcast/preprocessing.py) |
| Chronology and features | [splits](../../src/streamcast/splitting.py), [features](../../src/streamcast/features.py), [spatial](../../src/streamcast/spatial.py), [candidates](../../src/streamcast/forecast_candidates.py) |
| Model selection and saved assessment | [ablation](../../src/streamcast/validation_ablation.py), [final assessment](../../src/streamcast/ablation_evaluation.py) |
| Annual forecasts and interface | [annual predictor](../../src/streamcast/annual_prediction.py), [API](../../src/streamcast/api.py), [dashboard script](../../src/streamcast/dashboard/app.mjs) |
| Shared-clock event replay | [trip replay](../../src/streamcast/trip_replay.py), [replay service](../../src/streamcast/replay_service.py) |
| Optional Kafka transport and inspection | [producer/consumer/serving](../../src/streamcast/kafka_replay.py), [acceptance helper](../../src/streamcast/kafka_verification.py), [Kafka/UI Compose](../../infra/kafka/compose.yaml), [synthetic tests](../../tests/test_kafka_replay.py) |
| Engineering verification | [benchmarks](../../src/streamcast/benchmark.py), [scaling/fits](../../src/streamcast/benchmark_step7b.py), [workflow](../../src/streamcast/workflow.py), [recovery acceptance](../../src/streamcast/workflow_verification.py), [reproduction](../../src/streamcast/reproduction.py) |
| Offline handoff | [submission assets](../../src/streamcast/submission.py), [test guide](../../tests/README.md) |

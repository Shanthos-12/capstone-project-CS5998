# StreamCast Step 4: baseline, features and validation comparison

Completed 18 December 2026. Experiment: `configs/year2025-ablation-v1.toml`.

Update, 19 December 2026: the separate `evaluate-ablation` command now supports this freeze and final assessment has completed. See the [Step 5 handoff](Step_5_Frozen_Model_Assessment.md). The results below remain the original validation evidence.

The new run reuses the verified annual preparation read-only and writes to isolated `artifacts/year2025-ablation-v1/`. Q1 and annual preparation remain preserved. It opens only full training/validation data and their eligible features; test and shared observations are not opened or hashed.

## Methods and constraints

The historical-average baseline fits zone/local-hour means using all covered training counts, including warm-up and observed zeros. Missing history is excluded. Fallbacks are the training zone mean and then the training global mean; validation targets never update parameters.

Holiday indicators use the 11 scheduled nationwide federal observed dates in 2025 from [OPM](https://www.opm.gov/policy-data-oversight/pay-leave/federal-holidays/#url=2025), checked 18 December 2026. These scheduled dates were knowable before the forecast interval. The indicator is a calendar proxy, not an exhaustive NYC event/closure calendar; DC-only Inauguration Day and one-off closures are excluded. Unsupported calendar years fail explicitly.

Trends are `lag_1h - lag_2h` and `rolling_mean_3h - rolling_mean_24h`. All underlying observations strictly precede H. Signed values are retained. Calendar derivation uses the New York date at H, including UTC/local day boundaries.

Seven fixed LightGBM Poisson candidates use identical hyperparameters, seed 42, two threads, maximum 500 rounds and validation-MAE early stopping with patience 40. Calendar-only, temporal, temporal+holiday, temporal+trend, temporal+holiday+trend, spatial, and spatial+holiday+trend variants provide the ablations. The fit budget is 12; seven fits were attempted/completed. A persistent attempt ledger prevents accidental repeated fitting under the same ID after success or failure.

All eleven methods use exactly 29,280 eligible validation rows: 20 zones × 1,464 hours in September–October 2025. Training models use 113,260 eligible rows. The historical average additionally uses the training warm-up counts by design. No candidate-specific row dropping occurs. The selected method minimizes validation MAE across baselines and models, with method name ascending for an exact tie. No refit follows selection.

## Recorded validation results

| Method | MAE | RMSE | WAPE (%) | Precision@5 |
| --- | ---: | ---: | ---: | ---: |
| previous_hour | 35.1121 | 52.0428 | 21.843 | 0.73128 |
| previous_day | 40.5012 | 70.1826 | 25.195 | 0.71721 |
| previous_week | 28.2109 | 47.1473 | 17.550 | 0.75383 |
| historical_average | 42.2609 | 66.9639 | 26.290 | 0.73320 |
| calendar | 24.1925 | 39.2493 | 15.050 | 0.78907 |
| temporal | 17.7619 | 27.5413 | 11.049 | 0.80587 |
| temporal_holiday | 17.6997 | 27.5166 | 11.011 | 0.80656 |
| temporal_trend | 17.8048 | 27.5684 | 11.076 | 0.80505 |
| temporal_holiday_trend | 17.6825 | 27.4208 | 11.000 | 0.80519 |
| spatial | 17.6798 | 27.3550 | 10.998 | 0.80656 |
| spatial_holiday_trend | 17.6547 | 27.3465 | 10.983 | 0.80820 |

Selected: **spatial_holiday_trend**, validation MAE **17.6547**, 37.42% lower than previous-week MAE. The gain over spatial-only is small; significance and final-test generalisation have not been established. Trend-only slightly worsens temporal MAE, and the historical average is weaker than the naive baselines. Report these outcomes alongside successful candidates.

Precision@5 and Recall@5 coincide because both lists contain five zones from the same complete cohort. Ties use ascending zone ID. WAPE uses a fraction in stored metrics, displayed as percent here; a zero denominator is undefined. No clipping or imputation is applied. Validation metrics are used for selection and therefore are not an unbiased final assessment.

![Validation comparison](assets/year2025-validation-ablation.png)

## Reproduction and saved evidence

```bash
.venv/bin/python -m streamcast init-experiment --config configs/year2025-ablation-v1.toml
.venv/bin/python -m streamcast validation-ablation --config configs/year2025-ablation-v1.toml
```

The comparison command refuses a repeat attempt. Inspect saved results instead of rerunning; additional experiments require a new configuration ID and isolated paths. No downloads or dependency installations are performed.

Local outputs are under `artifacts/year2025-ablation-v1/validation-ablation/`: `freeze.json`, seven saved models, fitted `historical-average.json`, `adjacency.json`, `validation/metrics.json`, per-key CSV/Parquet predictions, `comparison.png`, and the exact implementation snapshot. The freeze records input/output checksums, feature schemas, native gain importance, selected iterations, fit times, dependency versions and prior test exposure. The write-once experiment definition and attempt ledger are in the parent directory.

This is a new `validation-ablation-v1` freeze format. The legacy `evaluate` command does not support it. Step 5 requires a dedicated compatible evaluator that checks this freeze and computes trends/holidays and history features with the same rules. Serving integration also remains future work.

## Verification

37 targeted tests passed, including seven new synthetic cases for train-only averaging, weighted fallbacks, local holiday dates, signed/target-free trends, unsupported inputs, common validation keys, held-out access denial, budget control, saved-model parity and overwrite refusal. The existing feature, spatial, metric and model-freeze tests also passed. Every saved input/artifact checksum was verified, the comparison chart was visually inspected, and the Q1 checkpoint verifier passed all 311 comparisons. Annual final-test performance has not been evaluated.

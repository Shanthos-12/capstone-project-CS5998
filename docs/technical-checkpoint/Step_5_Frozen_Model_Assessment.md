# StreamCast Step 5: frozen-model final assessment

Completed 19 December 2026. Experiment: `configs/year2025-ablation-v1.toml`.

Serving update: the annual dashboard is now integrated. The strict Step 5 runtime has been preserved separately for assessment verification after API changes; use the commands in the [Step 6 handoff](Step_6_Annual_Dashboard_Integration.md). The assessment below is unchanged.

## Outcome

The frozen **spatial_holiday_trend** model was assessed on the reserved November–December 2025 period. Its test MAE is **19.4335 pickups per eligible zone/hour**, RMSE **29.7222**, WAPE **12.40%**, and Precision@5/Recall@5 **81.17%**. Models, training parameters, feature definitions and selection were unchanged.

The model reduces MAE by 42.05% against the strongest of the four baseline methods on this test (previous hour), and by 52.80% against previous week. Spatial-only LightGBM has slightly lower test MAE, 19.3699: the selected model is 0.33% worse by this measure. This reverses the small validation advantage for the holiday/trend combination. The original validation-selected method is retained; test performance does not trigger reselection or tuning. Differences this small are not evidence of statistical significance.

## Fixed evaluation protocol

- Training: January–August 2025; validation: September–October; test: November–December. Boundaries and zone cohort come from the saved preparation reports.
- Test interval: `[2025-11-01T04:00:00Z, 2026-01-01T05:00:00Z)`, corresponding to local November 1 through December 31.
- All eleven methods use the same 25,900 eligible rows: 1,295 complete hours × 20 training-selected Manhattan zones.
- Features are reconstructed from validated hourly observations and checked against prepared test features. UTC elapsed-hour joins use only observations before H.
- Earlier completed validation/test counts become available as the evaluation clock advances; fitted models and historical averages remain fixed. This is rolling one-hour-ahead evaluation, not a single two-month-ahead forecast.
- The preselected method remains spatial_holiday_trend. Saved model iterations and feature order are used exactly. No clipping, imputation, refit, model search or new dependency installation occurs.
- WAPE is undefined when actual totals are zero; stored fractions are displayed as percent here. Descending counts/forecasts and ascending zone ID resolve ranking ties. Precision and recall coincide for equal-sized top-five sets.

## Test comparison

| Frozen method | MAE | RMSE | WAPE (%) | Precision@5 |
| --- | ---: | ---: | ---: | ---: |
| previous_hour | 33.5347 | 49.7921 | 21.390 | 0.74734 |
| previous_day | 40.4511 | 67.8838 | 25.801 | 0.71151 |
| previous_week | 41.1698 | 70.5836 | 26.260 | 0.73467 |
| historical_average | 49.3177 | 74.2038 | 31.457 | 0.71598 |
| calendar | 39.6361 | 64.3819 | 25.281 | 0.75568 |
| temporal | 19.5551 | 29.9975 | 12.473 | 0.81127 |
| temporal_holiday | 19.6700 | 30.1959 | 12.546 | 0.80927 |
| temporal_trend | 19.5832 | 29.9883 | 12.491 | 0.80927 |
| temporal_holiday_trend | 19.6371 | 30.0899 | 12.525 | 0.80973 |
| spatial | 19.3699 | 29.6692 | 12.355 | 0.81189 |
| spatial_holiday_trend | 19.4335 | 29.7222 | 12.395 | 0.81174 |

![Final test comparison; preselected model highlighted](assets/year2025-final-test-comparison.png)

## Coverage and monthly results

The full test calendar has 1,465 hours and 29,300 zone/hour rows. The fixed DST policy excludes two ambiguous autumn target hours (40 rows) and the subsequent 168 hours whose lookback includes unknown counts (3,360 rows). Thus 170 clock hours, 11.60% of the test calendar, are absent from the scores. Unknown counts are never zeros, and the timeline is never compressed. Results cannot establish performance during these excluded windows.

| Local month | Calendar hours | Eligible hours | Eligible rows | Selected MAE | Selected WAPE (%) |
| --- | ---: | ---: | ---: | ---: | ---: |
| 2025-11 | 721 | 551 | 11020 | 18.9983 | 12.112 |
| 2025-12 | 744 | 744 | 14880 | 19.7559 | 12.606 |

November includes the DST-related exclusions; December has complete calendar eligibility. Month comparisons use different eligible periods and should not be interpreted as a controlled seasonal experiment.

## Error analysis

The selected model has MAE 27.3258 during the predefined 16:00–19:00 New York peak hours, versus 17.8536 off-peak. Peak WAPE is lower (10.78% versus 12.99%), illustrating how absolute and relative error can tell different stories when volumes differ.

Largest zone-level MAE is 29.4775 for Penn Station/Madison Sq West (186), followed by 27.0561 for Upper East Side South (237) and 26.2049 for Midtown Center (161). Lenox Hill East (140) has the lowest zone MAE, 13.2129. Raw MAE depends on demand scale; per-zone WAPE and equal-zone summaries are saved alongside these figures. These are descriptive test slices, not a new zone selection.

The largest saved error is zone 79 at 2025-12-06 06:00 UTC: 869 observed pickups versus a forecast of 497.39, an underprediction of 371.61. Another example is Midtown Center at 2025-11-27 01:00 UTC: 291 observed versus 609.81 predicted. These identify under/overprediction failures; no weather, event or holiday cause is inferred from timestamps alone. Twenty examples are saved for review.

![Hourly error comparison](assets/year2025-final-test-hourly-errors.png)

The fixed selected model’s five largest native gain importances, recorded during training, are:

| Feature | Native gain importance |
| --- | ---: |
| lag_168h | 86,299,679.5 |
| lag_1h | 20,625,780.4 |
| lag_24h | 2,423,852.5 |
| hour_of_day | 1,162,221.8 |
| trend_previous_hour | 739,953.1 |

Gain importance describes the fitted model’s associations and can be shared among correlated features. It does not establish causal influence or an independent contribution. Feature ablations on validation and the disclosed test reversal provide the stronger evidence about added holiday/trend value.

## Integrity and first access

Before held-out observations were opened or hashed, the new evaluator verified the original configuration, input/model/output fingerprints and frozen dependency versions. Every frozen computational Python module must match its recorded hash. CLI dispatch changes and the separately recorded evaluator are explicit compatibility additions; the legacy evaluator and original freeze were not modified to bypass their guards. Unexpected extra runtime modules are rejected.

The evaluator reproduced all 322,080 saved validation predictions (11 × 29,280) within absolute tolerance 1e-10, with temporal feature values/keys matching the prepared validation data. The first-access record was then created exclusively at `artifacts/year2025-ablation-v1/final-test-access.json`. Failed attempts remain recorded and cannot silently retry.

Frozen validation SHA-256: `65566f816723a966cc2911c7244f2013486e5e5b4e2d5524eb650986ff2b485f`. The same freeze was verified after assessment. Its `test_accessed: false` field describes its original state when frozen; the later separate access record and final report establish that final assessment has now occurred.

Saved-result reuse was tested after completion: the command returned `Reused saved results: True`, verified checksums and did not recompute forecasts. Further source/runtime/output differences cause refusal. This period is now exposed and must not guide further tuning followed by a claim of untouched evaluation.

## Commands and artifacts

```bash
# Before first assessment: validation parity only; no test observation access.
.venv/bin/python -m streamcast evaluate-ablation --config configs/year2025-ablation-v1.toml --verify-only

# First execution assesses once; subsequent executions verify/reuse saved results.
.venv/bin/python -m streamcast evaluate-ablation --config configs/year2025-ablation-v1.toml
```

The command requires the existing local preparation and Step 4 freeze. Use evaluate-ablation for this format; the legacy evaluate command serves older experiments. A repeat validation-ablation training command remains refused under the same experiment ID.

Final outputs under `artifacts/year2025-ablation-v1/final-test/`: `report.md`, `report.json`, `metrics.json`, `comparison.csv`, `monthly-metrics.json`, `coverage.json`, `largest-errors.json`, two charts, and per-key CSV/Parquet files under `predictions/`. The JSON report records checksums, access-record identity, evaluator hashes, eligibility, validation parity and unchanged selection. Large local outputs/models remain outside Git; curated charts and the small comparison table accompany this document.

## Verification and limitations

46 targeted tests passed in 57.26 seconds, including seven new evaluator tests for validation-only parity with inaccessible held-out files, identical comparison keys, no fitting, saved reuse/corruption detection, interrupted first access, corrupt held-out sources, runtime/version mismatch refusal, and full DST/history recovery. Earlier feature, ranking, baseline and coverage tests are included. Both result charts were visually inspected. All 311 Q1 checkpoint integrity comparisons passed after this assessment.

One year and high-volume Manhattan zones do not establish citywide or multi-year performance. Vendor reporting and the DST exclusions limit coverage. Pickups are a demand proxy; unmet requests, driver availability and optimal repositioning are not measured. API/dashboard integration of the annual model remains Step 6 work; no claim is made that the existing Q1 dashboard now serves this model.

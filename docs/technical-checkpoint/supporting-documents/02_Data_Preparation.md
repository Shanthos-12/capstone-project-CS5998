# Milestone 2: Q1 preparation, training-only EDA and features

Completed November 14, 2026 (Asia/Colombo). This completes the supplied implementation prompt for data preparation/EDA/features. The November 30 academic technical checkpoint still requires forecasting baselines, an improved model and evaluation. No forecasting model was trained here.

## Coverage and sources

The user downloaded February and March through the existing downloader after official links and HEAD sizes were verified. January and the lookup were reused. All three file manifests, SHA-256 fingerprints and actual schemas were checked. There are no schema differences across the three files (20 columns each). Raw files remain unchanged and excluded from Git. Raw Parquet totals approximately 181 MiB; disk space was checked before expanding.

Coverage is January 1 through April 1, 2025, New York local time. There are **2,159 real UTC hours** because March includes spring-forward. Monthly receipt does not establish perfect real-world vendor reporting; the pipeline also requires a raw pickup observation in every real hour before filling zone-level zeros.

| Source month | Raw rows | Retained geographic Manhattan pickups | Unique exclusions |
| --- | ---: | ---: | ---: |
| 2025-01 | 3,475,226 | 3,089,258 | 385,968 |
| 2025-02 | 3,577,543 | 3,158,843 | 418,700 |
| 2025-03 | 4,145,257 | 3,578,936 | 566,321 |
| **Total** | **11,198,026** | **9,827,037** | **1,370,989** |

Exclusions include other geographic boroughs and unusable geographic entries; they are not all corrupt trips. Independent reason counts overlap, and quality reports retain mutually exclusive combinations. The established conservative source-month policy is preserved: a pickup must fall within its monthly source partition, so cross-month spillovers are excluded even if a date also lies within the wider quarter. This does not assert that every spillover is erroneous. All raw rows remain preserved for any explicitly versioned policy revision.

No missing/unrecognised pickup IDs or missing/nonfinite pickup timestamps were found in these files. The reports record non-geographic lookup entries, source-month mismatches, ancillary missingness and dropoff diagnostics. Passenger count, fare/distance and dropoff anomalies do not automatically reject a pickup. No blind deduplication is performed.

## Selected zones and count reconciliation

The hourly source grid includes all 69 geographic Manhattan lookup zones. Training-only ranking selects 20 zones for **43,180 model-cohort zone/hour rows**. Accepted event-level pickups in those 20 zones total **6,375,525**, independently reconciled to the selected hourly count sum. The broader retained count above covers all 69 zones, not only the 20-zone cohort.

| Rank | ID | Zone | Training pickups |
| ---: | ---: | --- | ---: |
| 1 | 161 | Midtown Center | 352,539 |
| 2 | 237 | Upper East Side South | 342,371 |
| 3 | 236 | Upper East Side North | 323,688 |
| 4 | 230 | Times Sq/Theatre District | 257,747 |
| 5 | 186 | Penn Station/Madison Sq West | 248,932 |
| 6 | 162 | Midtown East | 246,672 |
| 7 | 142 | Lincoln Square East | 229,712 |
| 8 | 234 | Union Sq | 212,532 |
| 9 | 170 | Murray Hill | 205,745 |
| 10 | 239 | Upper West Side South | 204,031 |
| 11 | 163 | Midtown North | 202,933 |
| 12 | 68 | East Chelsea | 201,917 |
| 13 | 79 | East Village | 194,142 |
| 14 | 48 | Clinton East | 183,020 |
| 15 | 249 | West Village | 177,437 |
| 16 | 141 | Lenox Hill West | 171,768 |
| 17 | 164 | Midtown South | 165,336 |
| 18 | 140 | Lenox Hill East | 156,041 |
| 19 | 107 | Gramercy | 151,823 |
| 20 | 238 | Upper West Side North | 146,843 |

## Exact splits and feature eligibility

Splits are half-open and share one assignment across all zones for each UTC hour. Boundaries are fixed before ranking zones or applying feature warm-up. Times below include New York offsets; the validation interval crosses spring-forward.

| Split | Local start included | Local end excluded | Hours | All rows | Complete-history rows |
| --- | --- | --- | ---: | ---: | ---: |
| train | 2025-01-01T00:00:00-05:00 | 2025-03-04T23:00:00-05:00 | 1,511 | 30,220 | 26,860 |
| validation | 2025-03-04T23:00:00-05:00 | 2025-03-18T12:00:00-04:00 | 324 | 6,480 | 6,480 |
| test | 2025-03-18T12:00:00-04:00 | 2025-04-01T00:00:00-04:00 | 324 | 6,480 | 6,480 |

The first 168 hours have unavailable weekly history: **3,360 rows** remain in the full feature file with nulls and `feature_ready=false`. Complete-history subsets contain **39,820 rows** overall. Missing history is never converted to zero. The 70/15/15 ratios apply before warm-up; no split is moved to compensate.

## Feature definitions and time handling

- `zone_id`: unencoded integer with categorical intent saved for Milestone 3.
- `hour_of_day`: New York hour, 0–23; `day_of_week`: Monday=0 through Sunday=6; `is_weekend`: Saturday/Sunday.
- `lag_1h`, `lag_2h`, `lag_24h`, `lag_168h`: exact timestamp joins within the same zone on the elapsed UTC axis.
- `rolling_mean_3h`, `rolling_mean_6h`, `rolling_mean_24h`: time-range means over H−N through H−1, requiring all N observations. The forecast-hour target is excluded.
- `hour_start` explicitly aliases `pickup_hour_utc`; both store naive UTC values. Local labels remain available separately.
- Spring-forward contains no invented 02:00 grid row. A 24/168-hour lag can refer to a different local clock hour across DST. Ambiguous fall-back months fail before publication; no offset is invented.
- Calendar values are known at forecast issuance. No scalers, encoders, imputers or models are fitted.

Features may use earlier observed validation/test counts as evaluation time advances. This is rolling one-hour-ahead evaluation under the explicit assumption that completed earlier pickup counts are available before H. It is not multi-step forecasting from one frozen origin, and public monthly files do not establish a live data feed. Test targets are prepared but no test score, model decision or test-period EDA is produced.

## Actual training-only EDA findings

- Training EDA uses **30,220 rows**, **1,511 hours**, and **4,375,229 observed pickups** in the frozen selected cohort.
- The mean hour-of-day profile peaks at **18:00** New York time: **5,519.7** pickups/hour summed across selected zones, from 63 occurrences.
- **Thursday** has the highest descriptive mean hourly total in this training window (3,270.0). Partial-day/hour composition limits generalisation.
- **118 zero-count rows** (0.39%) are retained. Unusual peaks are flagged for review, not removed.
- Seven PNGs cover temporal totals, calendar/weekend profiles, zone totals, distributions, weekday/hour patterns, partial-day coverage and a zone-by-hour heatmap. CSV tables record exposure.
- Only the training portion of Q1 informs this EDA; three source months cannot establish annual seasonality or behavior in other seasons.

## Reproduce and locate outputs

```bash
cd /home/shanthosh/Learning/streamcast
source .venv/bin/activate
streamcast coverage --config configs/q1-2025.toml
streamcast milestone2 --config configs/q1-2025.toml
```

The rebuild performs no downloads. For a fresh checkout, the explicit `streamcast download --config configs/q1-2025.toml` step must first be run by the user. Existing dependencies are sufficient; no new packages were installed.

Individual commands:

```bash
streamcast preprocess --config configs/q1-2025.toml
streamcast split --config configs/q1-2025.toml
streamcast features --config configs/q1-2025.toml
streamcast eda --config configs/q1-2025.toml
python -m pytest -q
```

- `data/processed/q1-2025/`: monthly hourly/accepted/rejected projections, selected model cohort, split files, `features-all.parquet` (null history retained), and complete-history `features-train/validation/test.parquet`.
- `docs/reports/q1-2025/`: actual source inspections, schema/coverage audit, quality report, selected IDs, exact split definitions, feature definitions/null counts and `milestone2-report.json`.
- `artifacts/q1-2025/eda/report.html`: readable local EDA with seven charts; tables and provenance are nearby.
- Original January pilot files remain in their prior directories and are unchanged. All generated files stay ignored by Git.

## Verification and remaining limitations

All **57 tests passed** in the full suite; the accepted-selected-trip reconciliation was additionally verified by the focused end-to-end test and the real rebuild. New synthetic fixtures cover exact lag/rolling alignment, zone isolation, missing clock-hour gaps, H-or-later perturbation invariance, known zero history, warm-up nulls, DST and fixed split boundaries. Coverage tests record missing sources and actual optional-column differences. A complete synthetic rebuild forbids downloads and creates no trained model.

A repeated real Q1 rebuild produced identical hashes for all processed Parquets, charts, CSV tables and narrative reports. Run/check timestamps and provenance fingerprint references may change. The original pilot output hashes still match their saved manifests.

The Q1 data/EDA/features milestone is ready for Milestone 3: historical baselines, shared evaluation, LightGBM and subsequent spatial experiments. No forecasting performance or improvement is claimed. The broader proposal’s approximately 12-month final scope, autumn DST support, FastAPI and map dashboard remain future work.

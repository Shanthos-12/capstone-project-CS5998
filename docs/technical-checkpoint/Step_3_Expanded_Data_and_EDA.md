# StreamCast Step 3: expanded data and training analysis

Completed 17 December 2026. Configuration: `configs/year2025-v1.toml`.

## Data preparation

All twelve 2025 Yellow Taxi files and the zone lookup passed local source verification. The user downloaded the missing months using the explicit downloader; existing manifests record URLs, acquisition times, sizes and checksums. Raw inputs remain local and preserved. The write-once experiment definition retains the earlier inventory, when nine months were missing; the current coverage report records successful verification.

The annual preparation workflow completed source verification, pickup validation/aggregation, fixed chronological splitting, training-only zone selection, elapsed-hour features and training-only EDA.

| Measurement | Recorded result |
| --- | ---: |
| Raw trips | 48,722,602 |
| Retained Manhattan pickups | 41,809,531 |
| Excluded rows | 6,913,071 |
| Pickups in 20 selected zones | 26,570,025 |
| Elapsed UTC hours | 8,760 |
| Selected zone/hour rows | 175,200 |
| Training eligible rows | 113,260 |
| Validation eligible rows | 29,280 |
| Test eligible rows | 25,900 |

Exclusions include geographic scope as well as invalid/unassignable observations. They must not all be described as corrupt data. Every monthly reconciliation check passed. Accepted selected-zone trips reconcile to hourly sums. Two ambiguous autumn hours retain unknown counts: 40 unavailable target rows across 20 zones, followed by 3,360 rows excluded for affected history. Training also loses 3,360 warm-up rows. These are preparation eligibility counts; no annual final-test performance has been calculated.

## Training findings

The selected training cohort contains 20 zones, 5,831 hours and 17,238,799 pickups. Monthly analysis uses January–August only; September–October are reserved for validation and November–December for final assessment. No held-out dataset is opened by the supplementary EDA.

| Training month | Observed hours | Mean pickups/hour across selected zones |
| --- | ---: | ---: |
| January | 744 | 2,751.9 |
| February | 672 | 3,028.2 |
| March | 743 | 3,080.8 |
| April | 720 | 3,080.8 |
| May | 744 | 3,299.7 |
| June | 720 | 3,182.8 |
| July | 744 | 2,775.8 |
| August | 744 | 2,469.8 |

All eight training months have complete expected elapsed-hour exposure. March has 743 hours because of spring DST. May has the largest mean and August the smallest in this sample. The variation motivates checking calendar and trend features on validation; it does not establish recurring annual seasonality or explain why demand changed. The existing training profile peaks at 18:00 New York time, averaging 5,425.6 pickups/hour across selected zones over 243 observed hours.

![Monthly training demand and observed-hour exposure](assets/year2025-training-months.png)

The fixed official-geometry graph has 29 undirected exact-touch neighbouring pairs among 190 possible selected-zone pairs. Zones 140 and 246 have no exact-touch neighbour within this selected cohort; their neighbour correlations are undefined. This differs from the Q1 graph because training selection produced a different cohort. The geometry rule was retained.

For 18 zones with neighbours, the correlation between target count at H and the mean neighbouring-zone count at H−1 has median **0.8245**, range **0.4925–0.9269**. Each zone has 5,830 aligned training hours. After subtracting each zone's training weekday/hour mean, the residual correlation has median **0.6841**, range **0.2808–0.8048**. Residualization is a descriptive training calculation and is not a new production feature or independently evaluated method.

![Raw and calendar-adjusted lagged neighbour correlations](assets/year2025-training-neighbours.png)

These correlations support testing neighbouring-zone features. They do not establish causal effects, statistical significance or incremental predictive value beyond a zone's own history. Counts are temporally dependent; a validation ablation is needed. Same-hour pair correlations are also saved as descriptive tables, never forecast inputs. Results apply to training-selected busy zones and observed pickups, not citywide unmet requests.

## Reproduce and inspect

From the repository root, after local inputs are present:

```bash
.venv/bin/python -m streamcast coverage --config configs/year2025-v1.toml
.venv/bin/python -m streamcast milestone2 --config configs/year2025-v1.toml
.venv/bin/python -m streamcast expanded-eda --config configs/year2025-v1.toml
```

The preparation workflow writes to isolated annual paths. Do not run it against frozen Q1 paths. Supplementary EDA refuses to overwrite its existing output; open the saved report or preserve/move it explicitly before an intentional rerun. No acquisition or dependency installation occurs in these analysis commands.

Local evidence:

- `docs/reports/year2025-v1/coverage-report.json`: actual schemas and source availability.
- `docs/reports/year2025-v1/preprocessing-report.json`: manifests, exclusions, quarantine and count reconciliation.
- `docs/reports/year2025-v1/milestone2-report.json`: preparation summary and report fingerprints.
- `artifacts/year2025-v1/eda/report.html`: existing temporal/geographic training analysis.
- `artifacts/year2025-v1/eda-expanded/report.html`: supplementary charts and limitations.
- `artifacts/year2025-v1/eda-expanded/tables/`: monthly counts/exposure, all selected-zone pair correlations, lagged neighbour correlations and isolates.
- `artifacts/year2025-v1/eda-expanded/manifest.json`: input/code/output fingerprints and dependency versions.

Training Parquet SHA-256: `57af05636154e224c4d815e040a8123c6cae2a33f60a306307ed68ff9785eb42`.

The earlier generic EDA report contains a legacy Q1 limitation sentence. Its plots and figures use the verified annual training input; the scope and interpretation in this supplementary handoff apply to the expanded experiment. The Step 1–2 handoff is a dated record of the earlier foundation state.

## Verification and next step

Fourteen targeted tests passed: the existing training EDA suite and three new supplementary-analysis cases using explicitly synthetic fixtures. They verify monthly exposure, undefined correlations for constant series, isolates, missing-hour alignment, H−1 direction, held-out access denial, publication checksums and overwrite refusal. Both new charts were visually inspected. The checkpoint verifier passed 311 comparisons again. No source data, saved Q1 models or frozen evaluation records changed.

Step 4 is next: add the training-fitted historical-average baseline and explicit holiday/trend candidates, then compare feature sets using validation. Additional features require a separately versioned experiment/configuration as specified by the write-once setup. The final test remains reserved for assessment after model selection.

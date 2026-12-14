# Chronological splits and training-only zone selection

Implemented November 12, 2026 (Asia/Colombo), using existing local hourly data. No downloads, package installs, new raw-file reads or model fitting were required.

## Method

1. Verify the preprocessing report and the size/SHA-256 of every configured monthly hourly file. Verify complete, consistent geographic zone/hour grids, nonnegative integer counts and UTC/local labels against the documented New York calendar.
2. Build a continuous UTC-hour timeline before examining pickup volumes. Every zone for an hour uses the same assignment. This stage rejects gaps between configured months; it never compresses January and March into adjacent forecast hours or creates missing February demand.
3. Use the configured 70/15/15 fractions with cumulative floor rounding: `train_end = floor(N * train_fraction)`; `validation_end = floor(N * (train_fraction + validation_fraction))`; test takes the remaining hours. Every split must be nonempty.
4. Rank all 69 candidate Manhattan zones by **SUM(pickup_count) on training rows only**, descending; break ties by ascending LocationID. Keep exactly 20 zones and reuse the same IDs for validation and test, including zero-count rows. Names and borough labels come from the existing lookup metadata.
5. Save exact UTC and New York boundaries, the ranked zone list and training totals, source fingerprints, configuration, output hashes and split datasets. No validation/test pickup totals are used for ranking or reported as modelling evidence.

## Exact January pilot boundaries

All intervals are half-open: start included, end excluded. New York is UTC-05:00 throughout this pilot.

| Split | New York start, included | New York end, excluded | Hours | Selected-zone rows | Actual share of hours |
| --- | --- | --- | ---: | ---: | ---: |
| train | 2025-01-01T00:00:00-05:00 | 2025-01-22T16:00:00-05:00 | 520 | 10,400 | 69.8925% |
| validation | 2025-01-22T16:00:00-05:00 | 2025-01-27T08:00:00-05:00 | 112 | 2,240 | 15.0538% |
| test | 2025-01-27T08:00:00-05:00 | 2025-02-01T00:00:00-05:00 | 112 | 2,240 | 15.0538% |

The UTC boundaries are January 1 at 05:00, January 22 at 21:00, January 27 at 13:00 and February 1 at 05:00. The complete selected dataset has **14,880 rows: 20 zones × 744 hours**. Rounding produces approximately 70/15/15 rather than exact fractional hours. No random row split is used.

## Selected zones

Volumes below refer only to the 520-hour training interval. Selection uses no held-out demand, and rank is metadata rather than an additional model feature.

| Training rank | LocationID | Zone | Training pickups |
| ---: | ---: | --- | ---: |
| 1 | 161 | Midtown Center | 110,176 |
| 2 | 237 | Upper East Side South | 105,778 |
| 3 | 236 | Upper East Side North | 102,888 |
| 4 | 230 | Times Sq/Theatre District | 86,700 |
| 5 | 186 | Penn Station/Madison Sq West | 81,115 |
| 6 | 162 | Midtown East | 76,168 |
| 7 | 142 | Lincoln Square East | 73,341 |
| 8 | 239 | Upper West Side South | 65,806 |
| 9 | 163 | Midtown North | 63,729 |
| 10 | 170 | Murray Hill | 62,042 |
| 11 | 234 | Union Sq | 60,938 |
| 12 | 68 | East Chelsea | 60,456 |
| 13 | 48 | Clinton East | 57,409 |
| 14 | 141 | Lenox Hill West | 54,906 |
| 15 | 79 | East Village | 52,982 |
| 16 | 249 | West Village | 50,608 |
| 17 | 164 | Midtown South | 49,905 |
| 18 | 140 | Lenox Hill East | 49,496 |
| 19 | 238 | Upper West Side North | 46,100 |
| 20 | 263 | Yorkville West | 45,054 |

## Saved outputs

| File | Purpose | Rows |
| --- | --- | ---: |
| data/processed/modeling-hourly.parquet | Selected hourly observations with a split label | 14,880 |
| data/processed/train.parquet | Training observations | 10,400 |
| data/processed/validation.parquet | Validation observations | 2,240 |
| data/processed/test.parquet | Reserved test observations | 2,240 |
| data/processed/split-hours.parquet | One universal assignment per forecast hour | 744 |
| [docs/reports/selected-zones.json](reports/selected-zones.json) | Ranked IDs/names/training totals and source/window definitions | 20 zones |
| [docs/reports/split-report.json](reports/split-report.json) | Configuration, boundaries, source/output hashes and checks | Summary |

The modelling Parquets retain zone metadata, UTC/local hour labels, offset, count and split. Stored timestamps follow the preprocessing contract: timezone-naive UTC values in `pickup_hour_utc` and New York wall-clock labels in `pickup_hour_local`. No lag or rolling features exist yet. Generated datasets are ignored by Git; small definitions/reports are versioned. Original raw and hourly source files are unchanged.

## Reproduce without downloading

```bash
cd /home/shanthosh/Learning/streamcast
source .venv/bin/activate
streamcast split --config configs/pilot.toml
python -m pytest -q
```

An absolute configuration path also works outside the repository. Rerunning this command recreates the artifacts from the current configuration and verified input hashes. It is not an immutable experiment registry: changing the period/configuration intentionally replaces the canonical split outputs and reports. Before Q1 expansion, version the pilot definitions and create an explicit new experiment configuration; do not mix pilot and Q1 results.

Inputs are preflighted, then checked again before publication. Shared/exclusive locks coordinate with preprocessing and other split runs. Outputs are staged and individually replaced, selected-zone JSON is promoted next, and the split report is written last. Consumers should verify the report hashes; this is not a multi-file filesystem transaction. A corrupt/incomplete source fails without replacing prior split artifacts.

## Feature warm-up and evaluation rules

Boundaries apply to the complete covered hour timeline **before** feature warm-up. Keep them fixed when adding lags/rolling windows. A full 168-hour lag will make the first 168 training hours ineligible, leaving 352 of the current 520 training hours if that is the only limiting condition. The 70/15/15 ratios therefore describe coverage hours, not necessarily final eligible feature rows.

Compute features by zone in UTC order using strictly earlier observations. Validation may use earlier observed training/validation counts as the clock advances, and test may use prior observed counts, never current/future pickups. Do not treat each split file as an isolated series that loses legitimate historical context: the labelled full hourly file supports shifted feature construction while preserving these boundaries. Compare methods on identical eligible forecast hours.

Use training data for the next EDA and any learned preprocessing. Use validation for model choices. Reserve test for assessment of the frozen method. Zone selection may be revisited only as an explicit training-only experiment, never because validation/test zone rankings look different.

## Verification and remaining scope

- **31 tests passed**, including 16 new split cases. Synthetic held-out demand was increased enough to dominate full-period ranking; selected zones, boundaries and the training Parquet remained identical. Modifying training demand did change selection.
- Other checks cover deterministic ties, UTC/local boundaries, zero-count preservation, partition completeness, stable reruns, invalid fractions/methods, insufficient candidates/hours, corrupt inputs, incomplete grids, wrong local labels, negative counts and gaps in monthly coverage.
- A second real run produced byte-identical hashes for all five Parquets and the selected-zone definition. Read-back verification confirms the three split files partition the modelling file exactly, without overlapping zone/hour keys.
- Source hash verification and dependency consistency checks passed; no dependencies changed and no downloads were performed.
- EDA, baselines, lag features, LightGBM, evaluation and the later FastAPI serving stage remain unimplemented. The January pilot definition is now saved; Q1 expansion will require new data and a newly documented experiment.

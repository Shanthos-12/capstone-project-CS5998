# Appendix A: reproducibility checklist

Draft for inclusion in the final annual report, 22 December 2026. [Contents](README.md) · [Evidence index](StreamCast_Evidence_Index.md)

Checked boxes below mean the stated evidence is prepared or locally verified, as explicitly described. They do not certify unperformed fresh-machine installation or assessor access. Complete the release/report items and retain explicit verification limits in the final-report appendix. Another-host testing is a disclosed unverified extension, not an added university submission requirement.

## A1. Code and environment

- [x] Dependencies are pinned in the repository's `requirements-dev.txt`, `requirements-eda.txt`, `requirements-models.txt`, `requirements-api.txt` and `pyproject.toml`. The [version snapshot](evidence/dependency-versions.json) records the Step 7D environment.
- [x] Reference platform/hardware is recorded: Linux x86-64, Python 3.12.3, Intel Core Ultra 7 155H, 22 logical CPUs, 33,077,321,728 bytes host RAM; see [hardware](evidence/benchmark-hardware.json). GPU training was not used for the recorded LightGBM protocol.
- [x] Random seed 42, deterministic LightGBM settings and two training threads are configured and saved in the model freeze.
- [x] Code/input/configuration/dependency identities are recorded for the original experiments, benchmarks, workflow and reproduction. The asset manifest also records compatible code for restoration.
- [x] A separate local Git checkout and venv with copied installed packages reproduced the declared outputs. See [Step 7D](../technical-checkpoint/Step_7D_Reproduction.md).
- [ ] Independent package resolution/installation and another host/OS have been tested. **Not performed; preserve this limitation.**
- [ ] The final submission revision and new documents are visible on the public `main` branch. **Push and recheck required.**

## A2. Data and preparation

- [x] Official public sources and acquisition timestamps, sizes and SHA-256 identities are recorded. See [source inventory](evidence/source-manifests.json), [coverage](evidence/coverage-report.json), and the asset manifest for geometry/sidecar identities. Raw files remain unchanged.
- [x] Scope is explicit: 2025 Yellow Taxi, 20 Manhattan zones selected by January–August training pickup volume, with zone-ID ties ascending. No citywide or unmet-demand claim is made.
- [x] The [preparation audit](evidence/preprocessing-report.json) reports validation/geographic exclusions. Visually identical trips are not blindly deduplicated.
- [x] New York source timestamp and DST handling are documented; UTC chronology is maintained. Ambiguous autumn folds are unknown/quarantined. Zero-fill applies only to successfully ingested confirmed coverage.
- [x] Exact half-open split boundaries are recorded in [the split report](evidence/split-report.json): train starts `2025-01-01T05:00Z`, validation starts `2025-09-01T04:00Z`, test starts `2025-11-01T04:00Z`, and test ends `2026-01-01T05:00Z`.
- [x] All zones share chronological boundaries. Learned choices and EDA use training data; validation determines selection; final-test results are now exposed and excluded from further tuning claims.
- [x] Lags and shifted means are per-zone and strictly before H, with past neighbour observations. Earlier observed validation/test history is allowed as the one-hour evaluation clock advances. Missing/unknown history causes documented eligibility exclusions.
- [ ] The separate archive has an assessor-accessible, checksum-verified distribution link. **Local archive ready; sharing/access still pending.**

## A3. Model, training and evaluation

- [x] Four baselines and seven improved-model variants were compared on identical eligible validation/test timestamps. Baselines include previous hour/day/week and a training-fitted historical average.
- [x] The selected method is `spatial_holiday_trend`, frozen by minimum validation MAE. Model structure: gradient-boosted trees with a Poisson objective; 17 input features; 31 leaves maximum per tree; minimum 40 data points per leaf; learning rate 0.05; up to 500 rounds, with 500 selected. Validation used early stopping patience 40. Tree boosting rounds are reported rather than neural-network epochs; a minibatch size does not apply to this LightGBM fit.
- [x] All model parameters, ordered feature names, selected iterations, adjacency, native gain importance and dependency versions are retained in `validation-ablation/freeze.json` and the archived model bundle.
- [x] Nonnegative fractional Poisson outputs use no clipping. Missing-history eligibility, WAPE's null zero-denominator policy and stable ranking ties are described in [the evidence index](StreamCast_Evidence_Index.md#3-scientific-results-to-cite-consistently).
- [x] The final assessment is saved: 25,900 eligible zone-hours, MAE 19.4335, RMSE 29.7222 and WAPE approximately 12.40%. All methods share those keys. The selected model remains fixed despite the spatial-only model's slightly lower observed test MAE.
- [x] Error slices, coverage exclusions, largest errors and native gain importance are retained. Causal interpretations and statistical-significance claims are not inferred from those descriptive outputs.

## A4. System verification and limitations

- [x] Shared-clock raw replay → prediction API → dashboard was verified, including forecast-before-observation behavior, completed-hour publication, count reconciliation and actual server restart. The recorded sample matched all 40 zone-hour counts.
- [x] Local timings/memory/API latency and 3/6/12-month preparation/fixed training costs are reported with protocol/cache/workload limits.
- [x] Actual process interruption/recovery reproduced 45 Parquet outputs and 40 forecasts; independent local checkout/venv reproduction added twelve real HTTP checks.
- [x] A checksummed 148-file archive was restored to another local directory, with original freeze/model/assessment preserved and owned HTTP delivery checked. Synthetic tests exercise corruption and unsafe restoration failures.
- [x] Current architecture diagrams, run commands and evidence index are prepared. Historical Q1 results remain identified as historical.
- [ ] The final report contains the short reflection on limitations/trade-offs, this completed appendix, readable figures and verified submission links. **Final report remains to be completed.**

Limitations to retain in that reflection: retrospective monthly sources, pickups as a proxy, a single year's busy-zone cohort, DST/history exclusions, test exposure, modest differences between model variants, local-only recovery/performance protocols, same-host copied dependencies, single-broker Kafka historical replay with no live feed or broker-loss verification, and no verified public deployment. None of these should be described as completed future work.

# Milestone 4 handoff: historical-replay prediction API

Completed November 22, 2026, Asia/Colombo. Verdict: **COMPLETE** for the requested Q1 replay service; ready to plan Milestone 5. Dashboard, Kafka, weather, new models and production deployment were not implemented.

## Prerequisites and plan

| Milestone | Status | Fresh verification evidence | Missing work |
|---|---|---|---|
| 1: setup/ingestion | COMPLETE | Existing CLI/environment, offline wheel build, all raw manifests/checksums and independently repeated source inspections | None for this local scope |
| 2: preparation/features | COMPLETE | Accepted/rejected/hourly reconciliation, exact splits/training-only zone selection, all 43,180 temporal feature rows, isolated January rebuild with identical Parquets | None |
| 3: models/evaluation | COMPLETE | Independent validation/test metrics/rankings and model prediction replay, verified spatial experiment, validation selection and test-access chronology | None |

The starting code revision was `d37c1be`. All 75 prerequisite tests passed. Fresh independent audit: `/tmp/streamcast-m4-prerequisites-998aoain/audit-results.json`. No prerequisite application fix was necessary. The implementation plan is `docs/milestone-4-plan.md`, including the requested four-working-day estimate. Implementation completed early after actual acceptance checks.

## Implemented architecture

- `src/streamcast/prediction.py`: reusable artifact loader, immutable-history access, target-only features, prediction/ranking and structured domain errors.
- `src/streamcast/api.py`: explicit Pydantic requests/responses, FastAPI lifespan and six endpoint handlers.
- `src/streamcast/features.py`: shared temporal SQL kernel for offline generation and serving; saved offline semantics/values retained. Spatial SQL and frozen category matrix conversion are reused.
- `src/streamcast/cli.py`: `serve`, configurable config/host/port.

The selected `q1-poisson-v2/lightgbm_spatial` Booster loads once at startup with its exact feature schema/category mapping/adjacency and Poisson nonnegative fractional policy. Checksums, model/schema/iteration/version/configuration compatibility and the complete hourly source contract are checked. Only required serving artifacts and the aggregated Parquet are needed; raw trips and cached target-row features are never queried for prediction. File changes/deletion cause readiness/prediction errors until restore/restart.

For H, DuckDB reads necessary zones in `[H−168h,H)`. Spatial dependencies include neighbours outside output subsets. Target rows contain only known identifiers/calendar times. The shared kernel computes 1/2/24/168-hour lags and prior 3/6/24-hour means; spatial joins use H−1. Missing required history is an error, not zero. Each request has its own query context; model prediction access is serialized.

Endpoints: GET `/health`, GET `/ready`, GET `/zones`, GET `/model`, POST `/predict`, POST `/hotspots`. Input uses explicit UTC whole hours. Prediction responses include start/end, UTC, model ID, replay mode, last observation-hour start, names/IDs and fractional counts. Hotspots rank all 20 supported zones, with deterministic zone-ID ties. No actual forecast-hour count is returned.

## Supported hours and error semantics

Source coverage: `[2025-01-01T05:00:00Z,2025-04-01T04:00:00Z)`. Complete-history forecast starts: **2025-01-08T05:00:00Z through 2025-04-01T03:00:00Z**, inclusive. The first 168 hours lack weekly-lag warm-up. `/model` training boundaries describe the saved split before warm-up; actual fitting uses its complete-history subset.

Only UTC `Z`/`+00:00` ISO strings are accepted. Naive timestamps, other offsets, ambiguous local representations, non-hour alignment and numeric epochs receive 422. Calendar features use New York time; daily/weekly lags use elapsed UTC hours. Autumn ambiguity remains unsupported by the original source policy.

`latest_observation_hour_used=H−1h` refers to the start of `[H−1h,H)`. This retrospective replay assumes previous completed counts are timely. Monthly TLC source files are not a live feed. Errors use a consistent code/message/details envelope: 422 invalid request/unsupported coverage; 409 insufficient warm-up or lag/spatial history; 503 unavailable/incompatible/changed artifacts/history or model failure. Failed initialization leaves `/health` at 200 and `/ready` at 503.

## Verification actually executed

```bash
MPLCONFIGDIR=artifacts/.matplotlib .venv/bin/python -m pytest -q
.venv/bin/python -m pip check
```

**130 tests passed, zero skips**. The suite contains 121 synthetic/source/HTTP cases and nine optional real-artifact checks. A third-party Starlette/AnyIO deprecation warning did not affect results. In-sandbox ASGI tests stalled in their event-loop portal; the complete suite passed outside the restricted sandbox. The stalled test process was stopped. Tests remained local-only.

Synthetic checks cover bounded target-free history, H-or-later perturbation invariance of features and forecasts, zone/category isolation, neighbour dependencies, observed zero versus missing history, spring-forward, fractional output, deterministic ties, artifact/schema/runtime incompatibility, HTTP input validation, health/readiness separation and source removal/model failure.

Real parity checked seven hours: first complete-history hour, validation start, 2025-03-09 06Z and 07Z around spring-forward, test start, 2025-03-19 12Z, and final eligible source hour. It compared **140 feature vectors / 1,960 feature values**, plus **120 saved validation/test forecasts**. Maximum observed feature and forecast differences were **0.0**, within documented absolute prediction tolerance **1e-10**. A full comparison also found zero differences across all **43,180** original offline feature rows after extracting the shared kernel. Subset forecasts and full-cohort hotspot ranking matched.

No production model was trained or selected again. All **153 original canonical data/report/experiment files** matched their pre-implementation SHA-256 values. Freeze/model hashes and actual parity details are recorded in `artifacts/q1-2025/service/verification-report.json`.

## Actual localhost demonstration

The real CLI service was started on a free 127.0.0.1 port, queried over HTTP and stopped afterward. Actual request/response records, command, port and dependency versions: `artifacts/q1-2025/service/demo-results.json`; server log is adjacent.

| Request | Actual outcome |
|---|---|
| GET health | 200, status ok |
| GET ready | 200, ready true |
| GET zones | 200, all 20 IDs/names |
| GET model | 200, selected spatial model and correct range/schema |
| POST predict, zones 161/237 at 2025-03-19T12:00Z | 200, 157.77389819428973 / 247.75722199320026 pickups |
| POST predict, all zones | 200, 20 forecasts |
| POST hotspots, K=5 | 200, zones 236/186/237/239/162 in that order; matches full forecasts |
| POST predict, unsupported zone 9999 | 422, structured invalid-zones error |
| POST predict, ambiguous naive 2025-11-02T01:00 | 422, structured request-validation error |

All forecast responses identified observation hour 2025-03-19T11:00Z and the interval ending at 13:00Z. Historical counts from the forecast hour were not included.

## Run and reproduce

User installation from the official PyPI packages, into `.venv`:

```bash
.venv/bin/python -m pip install -r requirements-api.txt
MPLCONFIGDIR=artifacts/.matplotlib .venv/bin/python -m streamcast serve \
  --config configs/q1-2025.toml --host 127.0.0.1 --port 8000
```

Existing model-compatible dependencies and the frozen bundle/hourly data listed in README must be present. Startup performs no download or installation. Use README's curl examples, or `/docs` while running. Real local parity alone: `.venv/bin/python -m pytest -q -m real_artifacts`; absent real inputs cause explicit skips.

## Limits and next milestone

This is a local historical-replay service for the Q1, 20-zone experiment. The short history, fixed selected cohort, exact-touch spatial rule, imperfect observation coverage and timely-history assumption remain model limitations. API input deliberately supports only explicit UTC hours. Data/model files are immutable during a process lifetime; restore/restart after changes.

The original experimental freeze remains unchanged and describes the original code snapshot. Its strict `evaluate` guard rejects later application-code changes; service compatibility is proved by minimal-bundle integrity/schema checks and the explicit real parity suite, not by rewriting the old freeze. Test outcomes are exposed and may not guide tuning under an untouched-test claim. Any later model refit is a separate experiment.

There are no remaining blockers for the requested Milestone 4 scope. Milestone 5 may build on this API after its own requirements are supplied; annual data expansion, proposal-wide missing analyses, dashboard, Kafka and deployment are separately scoped work. Existing `.idea/` files were left untouched. No commit, staging or push was performed for this milestone.

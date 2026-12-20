# StreamCast Step 6: annual serving and dashboard integration

Original delivery, 19 December 2026: annual-model serving, historical context and saved-evaluation views were implemented using prepared hourly observations. The initial 20 December [trip event replay runner](Step_6_Trip_Event_Replay.md) added a separate transactional consumer. At that point the dashboard did not yet read the runner's SQLite state.

**Subsequent update, 20 December 2026: Step 6 is complete for controlled local replay.** `serve --replay-run` now connects the runner's committed observations, saved forecasts and clock through the API to the dashboard. The [integrated handoff](Step_6_Replay_API_Dashboard.md) records the full browser/API path, real count agreement and actual server restart. The exploration behavior below remains available when serving without an attached run.

## Run the annual dashboard

From the repository root, with the existing local data and frozen model/evaluation artifacts present:

```bash
.venv/bin/python -m streamcast serve --config configs/year2025-ablation-v1.toml --port 8765
```

Open `http://127.0.0.1:8765/dashboard`. If the local server is already running on this port, open the page directly. `serve` now defaults to the annual configuration; the explicit command above makes the choice reviewable. No installation, download, model fitting or score recomputation is involved.

The Q1 adapter remains available with an explicit configuration and a different port:

```bash
.venv/bin/python -m streamcast serve --config configs/q1-2025.toml --port 8766
```

Missing annual artifacts produce a structured readiness error rather than silently substituting Q1. The Q1 forecast map/rankings remain supported; annual history/evaluation views are disabled for that bundle.

## Three dashboard views

| View | Behavior | Data boundary |
| --- | --- | --- |
| Next-hour forecast | Annual frozen model, map, rankings, zone inspection, preceding-history chart, one-hour replay advance and completed-hour comparison | Forecast inputs and displayed context are strictly before H; target-hour actual remains hidden |
| Historical demand | Zone-level observations for a selected exclusive UTC cutoff, with 24/72/168/744 prior-hour windows | January–December history; each response excludes its cutoff hour and later observations |
| Final evaluation | Eleven saved method comparisons, selected model highlighted, monthly MAE, exclusions and a selected-zone actual-versus-forecast chart | Previously exposed November–December saved results; no new assessment or selection |

Annual model: `year2025-ablation-v1/spatial_holiday_trend`. It retains its training-fitted parameters and the validation-based selection even though spatial-only had slightly lower final-test MAE. Display labels use readable method names; the exact run ID remains visible for traceability.

The model was fitted through the end of August. Forecast selection therefore begins at **1 September 2025 04:00 UTC**, so replay forecasts are after the model's training cutoff. The last supported forecast starts at **1 January 2026 04:00 UTC**, corresponding to December 31 at 23:00 in New York. Historical context can include earlier training observations; fitted-model predictions are not presented as out-of-sample forecasts for January–August.

![Annual forecast, prior history, map and rankings](assets/year2025-dashboard-forecast.jpg)

## Walkthrough

1. Open **Next-hour forecast**, choose **December 1, 2025**, **12:00 UTC**, and load the forecast.
2. Select **Midtown Center**, using the map, ranking controls or zone selector. Its forecast is approximately **90.08 pickups**. The context chart ends at **11:00 UTC**, with the 12:00 actual hidden.
3. Click **Advance replay 1 hour**. The clock becomes 13:00 UTC; the completed 12:00 outcome is now available. The browser verification showed **90.08 forecast / 78 observed** for Midtown Center. The new 13:00 target actual remains hidden.
4. Switch to **Historical demand**. Select June 1, 2025 at 04:00 UTC, Midtown Center, and 168 prior hours to inspect an earlier training-period week independently of the forecast clock.
5. Switch to **Final evaluation**. Read the saved comparison and exclusions, then select December 1 at 05:00 UTC, Midtown Center and 72 hours. The chart overlays recorded outcomes and the unchanged frozen forecasts.
6. To demonstrate unavailable coverage, choose November 2 at 05:00 UTC in the forecast view. Results clear and the interface offers **Continue after DST gap**, resuming at November 9 at 07:00 UTC.

The replay clock is saved locally in the browser under the exact model ID and validated against current coverage when restored. This restores the last successful forecast hour; it is not a raw-event consumer checkpoint. Each user action advances one elapsed hour, with no wall-clock streaming or live taxi feed implied.

![Saved final evaluation and actual-versus-predicted chart](assets/year2025-dashboard-evaluation.jpg)

## Feature and coverage behavior

Serving uses the unchanged temporal/spatial kernels, the same New York holiday calendar and the same past-only trend definitions as Step 4. Six sampled hours across validation/test, holidays, DST boundaries and the year boundary matched saved selected-model predictions across all 20 zones within absolute tolerance **1e-10**. Output subsets still include required neighbouring zones when constructing history.

Every required zone must have all 168 preceding hourly counts. A hole outside the individually requested lags or rolling windows still makes the annual forecast unavailable. The two ambiguous autumn target hours and the following affected history window form the half-open unavailable interval `[2025-11-02T05:00:00Z, 2025-11-09T07:00:00Z)`. The interface shows this policy explicitly and never converts unknown counts to zero.

Historical charts break their lines for unknown counts. Evaluation charts likewise show excluded hours as gaps. Genuine observed zero counts remain zero. Stale responses cannot replace newer date/zone selections; changing the selection clears the old chart. Map and ranking selections update the prior-history chart as well as the selected forecast.

## API additions

Existing `/health`, `/ready`, `/model`, `/zones`, `/predict`, `/hotspots` and `/zone-boundaries` routes continue to work. Annual `/model` metadata adds experiment identity, history end and unavailable forecast intervals.

| Route | Request | Response |
| --- | --- | --- |
| `POST /history` | `forecast_hour` as an exclusive UTC cutoff, `zone_id`, `hours` from 1–744 | Ordered prior observations with coverage status; nullable counts remain unknown |
| `GET /evaluation` | None | Saved comparison metrics, validation-selected method, monthly summary and exclusions |
| `POST /evaluation/series` | `forecast_hour` as window start, `zone_id`, `hours` from 1–168 | Recorded selected-model forecasts and outcomes within final-test coverage; excluded points are null |

Timestamps must be explicit, hour-aligned UTC. Zone IDs and window sizes are strict integers. Source, model, configuration, graph and selected feature-order checks run at initialization; file identities are checked during service use. Forecast readiness is independent of the optional evaluation view: missing/incompatible saved evaluation produces a view-specific error and does not disable valid forecasts.

The annual adapter uses only the selected saved model and verified hourly observations for prediction. It checks frozen versions and the unchanged feature/spatial/forecast candidate kernels. Evaluation metrics and comparison-series access use saved results with their recorded identities; they never train, evaluate a new candidate or update the selected method.

## Preserving Step 5 reproducibility

The Step 5 evaluator deliberately requires its complete recorded runtime. Adding API modules changes that runtime, so its strict guards remain in place. Before these additions, the exact source/assets were preserved at `artifacts/year2025-ablation-v1/step5-runtime/`, with a manifest containing source hashes and the validation-freeze/final-report identities.

To verify and reuse the saved Step 5 assessment after serving development:

```bash
PYTHONPATH=artifacts/year2025-ablation-v1/step5-runtime .venv/bin/python -m streamcast evaluate-ablation --config configs/year2025-ablation-v1.toml
```

This was verified to return `Reused saved results: True`. The validation freeze, selected model and final assessment report remain unchanged. The runtime copy is a local recovery artifact, not a replacement for preserving dependency versions, model/data artifacts and a compatible code revision during a clean handoff.

## Verification evidence and limits

- 74 targeted Python API/dashboard/prediction tests passed with one existing Starlette/AnyIO deprecation warning. This includes synthetic cutoff, entire-lookback, nullable-history and HTTP validation cases, annual prediction parity across six real hours, DST rejection/recovery, optional evaluation failure, and existing Q1 parity/geometry checks.
- Eight JavaScript contract tests passed with `node tests/dashboard.test.mjs`, including annual gap boundaries, target-hour history refusal and line breaks for null/missing hours.
- Browser checks verified all three views, replay reveal timing, training-period history, 11 comparison rows, actual-versus-forecast chart paths, DST recovery and restored clock after reload. Desktop content width was within the viewport. No mobile-specific browser verification is claimed.
- Q1 checkpoint verification passed all 311 comparisons. The preserved Step 5 runtime verified saved-result reuse. No models or scores were recomputed.
- Local screenshots and `verification.json` are under `artifacts/year2025-ablation-v1/dashboard/`. Curated screenshots are included with this document; data/models/logs remain excluded from Git.

Historical replay forecasts the next hour relative to the selected simulation clock. Current-day forecasting requires timely recent observations, which monthly historical TLC releases do not supply. Pickups remain a demand proxy; the dashboard does not measure unmet requests or optimize vehicle repositioning. Raw-trip event replay is available through the CLI and the subsequent attached API/dashboard mode documented in the [integrated handoff](Step_6_Replay_API_Dashboard.md). Kafka and operational performance benchmarks remain outside this delivery.

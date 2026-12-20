# Step 6: shared trip replay, API and dashboard

Delivery date: 20 December 2026. **Step 6 is complete for the controlled local historical-replay scope.** The shared runner → API → dashboard path passed the synthetic, real API, browser and actual server-restart checks below. Step 7 benchmarking and broader reproduction remain open.

## What is connected

One identified replay run now supplies both the API and the map. The SQLite checkpoint holds the simulation clock, batch cursor, pending counts, reconciled hourly publications and forecasts. The service reads that state; the browser cannot choose another forecast clock in replay mode.

```mermaid
flowchart TD
    A[Verified historical trip files] --> B[Deterministic bounded batches]
    B --> C[SQLite pending counts and cursor]
    C --> D{Completed hour equals offline reference?}
    E[Verified offline hourly reference] --> D
    D -->|Mismatch: retain progress and stop| F[Unpublished hour]
    D -->|Match| G[Atomic transaction: publish counts, advance clock, save next forecast]
    H[Bootstrap observations strictly before run start] --> I[Past-only features and frozen annual model]
    G --> I
    I --> G
    G --> J[API reads one committed snapshot]
    J --> K[Dashboard map, rankings, history and completed outcome]
    K -->|Process batch with expected revision| B
```

The first forecast is saved before its target-hour events are consumed. Completing H publishes its replay counts, advances the clock to H+1 and saves the H+1 forecast in the same transaction. If the next forecast fails, publication and clock advancement roll back together. Readers therefore see either the previous committed clock/forecast or the new committed pair. Already committed raw-event batches remain recoverable.

Forecast history combines bootstrap observations strictly before run start with replay publications at or after that boundary. Offline target counts are consulted separately for reconciliation after an hour is exhausted. Pending counts never enter model features. Identical raw rows remain separate events; a source checksum and physical row position track replay delivery.

## Start a replay-backed dashboard

Use existing local annual inputs and the frozen model. Run from `/home/shanthosh/Learning/streamcast`. No downloads, installation, training or fresh model assessment are needed.

```bash
.venv/bin/python -m streamcast replay-trips \
  --config configs/year2025-ablation-v1.toml \
  --start 2025-12-01T12:00:00Z --end 2025-12-01T14:00:00Z \
  --run-name my-dashboard-replay-v2 --batch-size 500 --prepare-only

.venv/bin/python -m streamcast serve \
  --config configs/year2025-ablation-v1.toml \
  --replay-run my-dashboard-replay-v2 --port 8767
```

Open `http://127.0.0.1:8767/dashboard`. Preparation saves the first forecast with zero consumed target-hour events. **Process next batch** processes at most the requested batch count and stops at an hour boundary; the normal dashboard action requests one batch. Zero-event covered hours can complete without inventing events. The clock advances only after reconciliation and successful next-forecast publication.

**Refresh run** reads the latest committed snapshot, including progress from an external CLI invocation. The dashboard uses request-driven refresh, not background polling. Date/hour controls and the old browser-only advance control are disabled in this mode. The server's clock wins after browser reload and server restart; local storage does not choose a replay hour. Run ID, revision, clock, observation cutoff, event/batch counts, completed hours and pending-event count remain visible.

The map uses saved forecast values from this run, with the existing stable zone IDs and unrounded hotspot tie policy. The history chart includes only observations preceding the displayed forecast; post-start points are explicitly sourced from replay publications. The selected zone's most recently completed outcome appears separately after publication. On completion, the clock equals the exclusive run end and the map retains the last forecast, with its completed outcome shown. No out-of-coverage extra forecast is generated.

Without `--replay-run`, the established historical exploration dashboard remains available, including independent date selection, annual history and saved final evaluation. Those exploration tabs are disabled in attached replay mode. Its evaluation routes also refuse access so future final-test outcomes cannot appear through the replay view.

## API contract

| Route | Attached replay behavior |
| --- | --- |
| `GET /model` | Includes attached run ID, committed clock, interval and status |
| `GET /replay` | One committed snapshot with default zone, progress, saved forecast, rankings, prior history and latest completed comparison |
| `POST /replay/snapshot` | Same snapshot for strict `zone_id`, prior `hours` (1–744) and `k` |
| `POST /replay/advance` | Strict `expected_revision` and `max_batches` (1–10); advances the same run with the writer lock, then returns a snapshot |
| `POST /predict` | Returns the attached run's saved forecast at its current display hour; arbitrary hours return 409 |
| `POST /hotspots` | Ranks the same full saved cohort with stable zone-ID tie breaks |
| `POST /history` | Reads bootstrap plus publications, with cutoff no later than the committed clock |
| `/evaluation`, `/evaluation/series` | Refuse access while attached; available in separate exploration mode |

Snapshot forecast, history, clock and progress come from one SQLite read transaction. Responses carry run/revision/clock identity. The browser validates these together before displaying the map and clears results on invalid or failed responses. Timestamps may use either equivalent explicit UTC representation, `Z` or `+00:00`.

An expected-revision check runs inside the exclusive writer lock. Repeated stale advances return 409 without consuming another batch. A concurrent writer returns 409. Readiness fails if required sources, model, code or database identities change; it never falls back to prepared-hourly forecasting for a failed attached run. Missing/unprepared runs require explicit preparation. API errors omit local input paths.

## Restart, identities and existing evidence

Restart the server with the same configuration and `--replay-run`; it attaches to the existing database and serves saved forecasts. To resume through the CLI, use the same run name, interval and batch size without `--prepare-only`. Reload or refresh the dashboard after external CLI work.

The integrated implementation uses replay identity schema `trip-replay-v2`. It records relevant API, replay, feature and dashboard code identities as well as source/model/configuration identities and versions. Preserve earlier v1 evidence and use a new run name after the implementation change. The earlier runner source was preserved locally under `artifacts/year2025-ablation-v1/trip-replay-runtime/before-api-integration/`. Existing Q1 checkpoint and annual assessment artifacts stay preserved.

The database and reports remain under ignored `artifacts/year2025-ablation-v1/trip-replay/<run-name>/`. One local writer is supported, with SQLite `synchronous=FULL` and POSIX locking. These guarantees depend on the local OS/storage; no physical power-loss test or distributed exactly-once guarantee is claimed. Missing coverage and ambiguous DST/history windows retain the runner's existing refusal policy.

## Acceptance evidence

The combined Python command passed **100 tests**, with one existing Starlette/AnyIO deprecation warning and no skips:

```bash
.venv/bin/python -m pytest -q tests/test_replay_pipeline.py tests/test_trip_replay.py tests/test_api.py tests/test_dashboard.py tests/test_annual_dashboard.py tests/test_prediction.py tests/test_service_parity.py
node tests/dashboard.test.mjs
```

The second command passed **10 JavaScript contract checks**. The new integrated Python cases exercise the actual attach loader, strict API controls, the shared clock and cached forecasts, bootstrap/publication history boundaries, future observation/evaluation refusal, geometry/forecast zone matching, rankings, stale and concurrent advances, external CLI commits, service reattachment, final zero-count hours, terminal status publication, unavailable inputs and atomic rollback when generating the next forecast fails. An independent reader during an uncommitted publication sees the preceding clock and forecast. Browser contracts reject mixed run/revision/clock responses and post-start history falsely labelled as bootstrap.

The real run was `step6-integrated-v2`, December 1, 2025, `[12:00, 14:00)` UTC, 20 frozen zones, batch size 500:

| Acceptance check | Recorded evidence |
| --- | --- |
| First forecast before target events | Browser shows clock 12:00, cutoff 11:00, 0 events and no completed outcome |
| Batches leave the forecast clock unchanged | At 1,000 events: 2 batches, 1,000 pending, 0 published hours, clock still 12:00 |
| Actual API process restart | Stopped and relaunched the owned server; before/after API snapshots are identical, including pending counts and saved forecasts |
| Completed 12:00 publication | 2,230 events, 5 batches, all 20 zone counts match; clock becomes 13:00 |
| Replay observations feed the next forecast | API history at 12:00 is labelled `trip_replay`; Midtown Center count is 78; next forecast is 123.8732 |
| API, map and rankings share results | `/predict`, `/hotspots`, snapshot and 20 local zone polygons agree; browser displays the same saved forecast and ranked map |
| Outcome reveal timing | Browser reveals Midtown Center's 12:00 result as 90.08 forecast / 78 observed only after publication |
| Stale real API request | Repeating an old revision returns 409; event counts remain unchanged |
| Final publication and display | 5,409 events, 12 batches, 2 hours, 0 pending; clock 14:00, final 13:00 forecast retained, advance disabled |
| Final completed outcome | Midtown Center: 123.87 forecast / 143 observed at 13:00 |
| Offline reconciliation | All 40 zone-hour counts match; hourly totals 2,230 and 3,179 |
| Independent reference | Counts and saved forecasts equal the preserved uninterrupted replay exactly |
| Completed-run reuse | Repeating advance after completion produces an identical snapshot and adds no events |
| Preservation | Q1 verification passes all 311 comparisons; preserved Step 5 runtime returns `Reused saved results: True` |

The first five batches and final batch were processed with the dashboard control. Six intermediate batches were processed through one bounded API request; **Refresh run** brought that committed state into the browser before the final click. The browser was reloaded after the actual server restart. No new model fitting or accuracy assessment was performed.

![Completed replay with committed clock and counts](assets/year2025-integrated-replay-clock.png)

![Replay-backed forecast map, rankings and completed-hour comparison](assets/year2025-integrated-replay-map.png)

Detailed local evidence is under `artifacts/year2025-ablation-v1/trip-replay/step6-integrated-v2/`: the SQLite checkpoint and report, `api-before-restart.json`, `api-after-restart.json`, `api-first-publication.json`, `api-before-final-batch.json`, `api-complete.json`, `restart-verification.json`, `integration-verification.json`, browser screenshots/accessibility observations and server logs. Verification records hashes for API and browser evidence. Generated data, databases and logs are ignored by Git; the two curated screenshots above are included in the documentation.

This acceptance sample covers two real hours plus synthetic failure/coverage cases. It does not establish full-year replay throughput, distributed operation, physical power-loss recovery or clean-machine reproduction.

## Scope

This is a controlled historical replay feeding a local prediction API and dashboard. Pickups are a demand proxy; there is no unmet-request measurement or repositioning optimization. Kafka remains optional. Full-year replay throughput, stage benchmarks and an independent clean-machine reproduction remain Step 7 work.

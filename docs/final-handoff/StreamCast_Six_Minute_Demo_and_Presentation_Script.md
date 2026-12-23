# StreamCast six-minute demonstration and presentation script

23 December 2026. Start with the live dashboard walkthrough, then explain the project using slides 1–7 in their current order. Slides 8–9 remain backups for questions. The deck keeps its visual theme and slide sequence; the cover signals that the live replay comes first and the slides explain the evidence behind it.

## Screen order

| Time | Screen | Action |
| --- | --- | --- |
| 0:00–0:10 | Dashboard forecast | Introduce StreamCast and the completed replay clock |
| 0:10–0:40 | Dashboard forecast | Show tiles, map, selected zone and rankings |
| 0:40–1:00 | Historical demand | Show cutoff, zone and loaded history chart |
| 1:00–1:20 | Final evaluation | Show saved model comparison and actual-versus-predicted chart |
| 1:20–1:50 | Kafka UI | Show cluster, broker, topic and completed-hour event |
| 1:50–2:00 | Slide 1 | Transition from demo to technical evidence |
| 2:00–2:35 | Slide 2 | Explain data preparation and time split |
| 2:35–3:20 | Slide 3 | Explain baseline and LightGBM comparisons |
| 3:20–4:00 | Slide 4 | Explain final test and interpretation |
| 4:00–4:40 | Slide 5 | Trace offline training and Kafka serving architecture |
| 4:40–5:20 | Slide 6 | Explain pipeline checks and engineering measurements |
| 5:20–5:45 | Slide 7 | State limitations and next steps |
| 5:45–6:00 | Slide 7 or dashboard | Close |

## Live dashboard walkthrough — 0:00–1:20

Open the completed dashboard at <http://127.0.0.1:8770/dashboard>. Confirm run `kafka-combined-20261223-v2` is complete.

### 0:00–0:40 — Next-hour forecast

Point to the shared replay clock, summary tiles, map, selected zone and ranked hotspots.

> “This is StreamCast, an hourly taxi pickup forecasting system. The Kafka replay is complete: 5,409 events, two reconciled hours and no pending events. The clock is at 14:00 UTC. The saved forecast shown is for 13:00 to 14:00 UTC and uses observations available before that target hour. The tiles show the forecast window, expected pickups across the modelled zones and latest observation used. The map shades zones by predicted pickups, and the list ranks the busiest forecast zones. For Clinton East, the completed hour was forecast at about 105 pickups and recorded 118.”

### 0:40–1:00 — Historical demand

Click **Historical demand**. Point to cutoff date, zone and prior-hours controls, then the loaded chart.

> “This tab shows recorded pickups for one zone before a chosen UTC cutoff. I can choose the zone and how many prior hours to inspect. This annual history view has its own date range and does not advance the Kafka replay clock.”

### 1:00–1:20 — Final evaluation

Click **Final evaluation**. Point to the selected method’s metrics and actual-versus-predicted chart.

> “Here are saved November–December test results, including baseline and LightGBM comparisons. The chart compares actual and predicted pickups for a selected zone. These saved results do not retrain the model or change the selected method.”

## Slide 1 — 1:50–2:00

Show the title slide after the demo. The changed subtitle makes the transition explicit.

> “Now I’ll explain the forecasting and pipeline evidence behind the live replay.”

## Slide 2 — 2:00–2:35

Point to source size, quality controls, EDA observations and chronological split.

> “We used about 48.7 million official trip records from 2025, retaining 41.8 million Manhattan pickups after validation and geographic filtering. We checked timestamps and zone IDs, preserved source hashes and kept missing coverage unknown. Zones were selected from training data. Training EDA showed time-of-day and seasonal patterns that informed our features. The split is January to August for training, September and October for validation, and November and December for test. Pickup counts describe recorded trips, not unmet requests.”

## Slide 3 — 2:35–3:20

Point to previous-week, temporal, spatial and selected combined validation values.

> “This is supervised regression for time-series forecasting. Each example predicts a future zone-hour pickup count from information available earlier. We compared four baselines—previous hour, previous day, previous week and historical zone-hour average—with seven LightGBM variants. The 17 selected features include calendar terms, zone-specific lags at one, two, 24 and 168 hours, shifted rolling means, neighbouring-zone history, holidays and trends. On validation, previous-week MAE was 28.21. Temporal LightGBM reached 17.76, spatial LightGBM 17.68, and spatial plus holiday and trend features 17.65. Validation selected that combined model; every history feature ends before the target hour.”

## Slide 4 — 3:20–4:00

Show baseline and selected test scores, spatial-only score, peak/off-peak difference and coverage qualification.

> “On 25,900 eligible test zone-hours, the validation-selected model reached MAE 19.43, WAPE 12.40 percent and Precision at five of 81.17 percent. The previous-hour baseline had MAE 33.53, so the selected model reduced MAE by 42.05 percent. Spatial-only scored slightly better on test at 19.37, but we retain the model selected on validation. Peak-hour errors were higher than off-peak. Daylight-saving ambiguity and required history excluded 11.60 percent of test rows, so scores apply to eligible hours.”

## Slide 5 — 4:00–4:40

Trace the offline preparation lane, then producer, Kafka, consumer/SQLite, sealed hour, model, API and dashboard.

> “Offline, we validate trips, create hourly counts and features, compare methods, and save the selected model. That model is frozen for serving: its learned trees stay fixed while completed prior hours update the history used for the next forecast. In the engineering path, a producer sends ordered historical trip batches through Kafka. A consumer saves messages and progress in SQLite before committing offsets. It checks event sequence and hour completion, then reconciles counts against the offline reference before publishing the hour and forecast. The API serves results to the dashboard. Kafka transports events; it does not retrain the model.”

## Slide 6 — 4:40–5:20

Explain the top-left completed replay result separately from the recovery acceptance card. Point to the measured engineering evidence.

> “The completed replay sent 5,409 trips in 12 batches across two hours. All 40 zone-hour counts matched the offline reference, and all 40 forecasts matched the preserved direct-replay results. Separately, in the recovery acceptance, we interrupted and restarted a consumer, resent a message prefix and restarted the API. The inbox prevented duplicate counting and the replay state was restored. We also measured annual preprocessing, feature generation and local API latency. Those figures describe this machine and setup, not production capacity.”

## Slide 7 — 5:20–5:45

State the scope and next experiments without reading every line.

> “The evidence covers one year, 20 busy zones and historical replay. Pickup counts are a proxy for served demand. Kafka acceptance used one local broker and partition over two hours; broker-loss tolerance and annual stream throughput remain untested. Weather, deep learning and uncertainty intervals are not implemented. Next, we would test more development windows, broker failure and retention, bounded inbox storage and independent installation.”

## Close — 5:45–6:00

Leave slide 7 visible or return to the completed dashboard forecast.

> “The demo showed the system first; the slides explained the data, model choices, evaluation and pipeline checks behind it. StreamCast is a forecasting study with a locally verified event replay. Thank you.”

## Prepare before recording

Open the dashboard at <http://127.0.0.1:8770/dashboard> and Kafka UI at <http://127.0.0.1:8085>. In Kafka UI show cluster `StreamCast-local`, its one broker, topic `streamcast-combined-20261223-v2`, and the final `hour_end` event. The current replay is complete and its forecast controls are intentionally locked. Do not reset it or produce extra records. Rehearse the screen changes once and check recording duration. Slides 8–9 are backups only.

## Short answers for discussion

| Question | Answer |
| --- | --- |
| Where is the ML depth? | Controlled comparisons of four baselines and seven feature variants, seventeen selected features, temporal cutoffs, chronological selection, ranking and error analysis. The report retains weak candidates and the test reversal. |
| What does Kafka add? | Independent producer and consumer, retained ordered messages and offset recovery. The inbox handles duplicate delivery, while replay controls when observations become forecast history. |
| Is it exactly-once? | The test demonstrates idempotent local handling over at-least-once delivery. Distributed exactly-once processing and broker-loss tolerance were not established. |
| Is it a live taxi feed? | It replays official historical records. Current forecasting would require timely new pickup observations. |
| Does the model retrain as messages arrive? | No. Completed hours update input history. Changing the learned trees requires a new training experiment and selection decision. |
| Why not change to spatial-only after seeing the test? | That would select on the final assessment. The validation choice remains fixed, and future tuning needs a new development protocol. |
| Is 12.40% WAPE equivalent to 87.60% accuracy? | No. WAPE is total absolute error divided by total observed pickups, not classification accuracy. |
| Why no LSTM? | It was not evaluated. The project cannot claim superiority over untested methods. A later comparison must use the same cutoffs and eligible population. |
| What remains incomplete? | Peak-feature ablation, additional validation windows, uncertainty intervals, broker-failure and storage-lifecycle testing, independent installation and final access checks. |

## Evidence

The [30-page report](final-report/StreamCast_Final_Report_Kafka_Update.docx) provides methods, exact comparison tables and sources. [Kafka results](../technical-checkpoint/Kafka_Experiment_Results.md), [Kafka UI walkthrough](../technical-checkpoint/Kafka_UI_Demo.md) and the [criteria review](StreamCast_Report_Criteria_Review.md) explain the recorded engineering evidence and remaining submission work. The full local acceptance is `artifacts/year2025-ablation-v1/kafka-replay/kafka-acceptance-20261223-v2/acceptance.json`.

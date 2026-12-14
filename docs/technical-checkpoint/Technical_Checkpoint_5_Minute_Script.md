# StreamCast Five Minute Presentation Script

Target duration: 5 minutes, including a final one-minute website demonstration. Rehearse with a timer. Read only the quoted narration; the screen instructions are cues.

Presentation: https://docs.google.com/presentation/d/1xkViwFzP8z0Yfb131e-sdOzQUqzrZa1JSdt0Ewyf2ZQ/edit

## Slide and screen order

Use the existing slide numbers in this order: **1, 2, 3, 4, 5, 6, 8, 9, then the live website**. Slide 7 is the dashboard screenshot and can serve as a transition or backup if the live demonstration fails. Moving slides is optional; this script does not change the saved deck.

| Time | Screen | Main point |
| --- | --- | --- |
| 0:00–0:20 | Slide 1, StreamCast | Problem and checkpoint scope |
| 0:20–0:55 | Slide 2, Data preparation | Real data and preprocessing |
| 0:55–1:20 | Slide 3, Training-period demand patterns | EDA findings |
| 1:20–1:40 | Slide 4, Offline data and modelling pipeline | Offline processing |
| 1:40–2:00 | Slide 5, Prediction API and dashboard | Serving architecture |
| 2:00–2:50 | Slide 6, Baseline and improved model results | Fair comparison and results |
| 2:50–3:20 | Slide 8, Code and verification evidence | Implementation and testing |
| 3:20–4:00 | Slide 9, Current scope and next steps | Replay limitation and next 30 days |
| 4:00–5:00 | Live dashboard | Forecast, observation cutoff, map and selected zone |

## 0:00–0:20 Slide 1

Show the title and the historical replay scope.

> Hello, I’m [your name]. My project is StreamCast, a batch data pipeline that forecasts hourly taxi pickups for selected Manhattan zones. This checkpoint covers data preparation, exploratory analysis, baseline and improved models, and a working prediction API and dashboard.

## 0:20–0:55 Slide 2

Point to the raw row count, retained Manhattan count and hourly grid.

> I used official NYC Yellow Taxi records from January to March 2025. The source contains about 11.2 million trips. Geographic and quality checks retain about 9.83 million Manhattan pickups. Twenty zones, selected using training activity only, produce 43,180 hourly records. The pipeline preserves raw files, reports exclusions, and checks timestamps and zone identifiers. Missing coverage is not treated as zero demand.

## 0:55–1:20 Slide 3

Point to the hourly profile first, then the weekday pattern.

> The exploratory analysis uses training data only. This chart shows pickup activity varying by hour and weekday, with the average hourly profile peaking at 18:00 New York time in this sample. These patterns motivate calendar and historical features. Unusual peaks remain in the data for investigation rather than being automatically removed.

## 1:20–1:40 Slide 4

Trace the offline diagram from top to bottom.

> The offline pipeline validates source files, aggregates hourly counts, builds features and creates chronological splits. It then trains and evaluates the models and saves the selected model. Features for a target hour use only observations from completed earlier hours.

## 1:40–2:00 Slide 5

Trace dashboard request, bounded history, saved model and output.

> FastAPI loads the saved model. When the dashboard requests an hour, the API builds features from earlier counts and returns predictions. The browser joins them to local zone boundaries and displays the map and ranking. The implemented pipeline uses batch data and historical replay.

## 2:00–2:50 Slide 6

Point to previous week, temporal LightGBM and spatial LightGBM. Leave the table visible while explaining the results.

> I compared previous-hour, previous-day and previous-week baselines with temporal and spatial LightGBM models. Inputs include calendar features, lagged counts and shifted rolling means. The spatial model adds neighbouring zones’ previous-hour activity. Chronological validation selected the spatial model before final test evaluation. Every method uses the same 6,480 eligible test records. Spatial LightGBM achieved mean absolute error of 18.61 pickups per zone-hour, compared with 25.45 for the weekly baseline, about a 26.9 percent reduction. Its advantage over temporal LightGBM was small, around half a percent, without a statistical-significance claim.

## 2:50–3:20 Slide 8

Point to the code folder, configuration, recorded test counts and repository link. No separate repository browsing is needed within this time budget.

> The code lives under src/streamcast, with configurable data periods, splits and model settings. The last recorded full verification passed 137 Python tests and five JavaScript tests. Checks cover missing history, artifact compatibility and leakage: changing target-hour or later counts must not change the forecast. The GitHub link shown here provides the project code.

Before recording, verify that the repository is accessible and contains the intended files. Test counts describe previously recorded verification, not a newly executed run.

## 3:20–4:00 Slide 9

Explain the current scope, then the planned improvements before opening the website. The roadmap follows the technical assessment document. These are planned activities; do not describe them as completed results.

> The current dashboard demonstrates historical replay across three months and twenty zones. Over the next thirty days, I plan to extend the historical data coverage and train candidate models on more data. Following the technical plan, I will compare feature groups, examine errors by zone and hour, and assess performance on a later, previously uninspected test period. I will also measure pipeline and API performance and improve reproducibility. The aim is a stronger model, with improvement demonstrated through evaluation. Actual upcoming-hour forecasts still require timely observations. I will now demonstrate the working dashboard.

### Thirty-day roadmap for questions

This table is a planning reference, not additional narration within the five-minute video. Data expansion depends on official local inputs being available and the agreed project scope. Before any external download or installation, explain the official source, destination and commands to the user in accordance with the project rules.

| Period | Planned work | Evidence to produce |
| --- | --- | --- |
| Days 1–7 | Confirm additional historical months and evaluation boundaries; validate sources and coverage. | Acquisition identities, coverage/exclusion reports and a predeclared chronological evaluation plan. |
| Days 8–14 | Train separately named candidate experiments on expanded training data; compare calendar, history and spatial feature groups. | Validation comparisons on identical eligible timestamps, with training-only selection and preprocessing. |
| Days 15–21 | Freeze the selected candidate before assessing a later, previously uninspected test period; examine zone/hour failure cases. | Saved metrics, baseline comparisons and error analysis. Do not tune using the exposed Q1 test or label it untouched. |
| Days 22–30 | Benchmark processing and API performance, verify reproduction, and update the report and dashboard evidence. | Measured runtimes/latencies on stated hardware, reproduction instructions and final demonstration. |

Preserve the current frozen experiment and its results. More data does not guarantee lower error, and later historical months do not supply a live pickup feed. If an unseen period is unavailable, report that limitation rather than claiming a fresh final assessment. The plan does not promise Kafka, a live source, or production deployment within thirty days.

Reference: [Capstone Data and Engineering Assessment](StreamCast_Capstone_Depth_and_Engineering_Plan.md), Sections 5 and 6, and the checkpoint report's limitations and remaining work.

## 4:00–5:00 Final minute on the website

Open http://127.0.0.1:8765/dashboard in advance. Keep the server running and rehearse the request. Set the date and hour before recording if entering the date is slow; during the demo, point to them and click Load forecast.

| Demo time | Action | Narration |
| --- | --- | --- |
| 0–12 seconds | Show **Forecast date · UTC: 19 March 2025**, **Hour · UTC: 12:00**, **Hotspot count: Top 5**. Click **Load forecast**. | “Here I select 19 March 2025 at 12:00 UTC and load the forecast for the following hour.” |
| 12–25 seconds | Point to **Forecast window · New York** and **Latest observation hour · UTC**. | “The target is 12:00 to 13:00 UTC, or 08:00 to 09:00 New York time. The latest observed interval starts at 11:00 UTC and ends before the target hour.” |
| 25–42 seconds | Point to the map, then click **Upper East Side North** in the ranked list or choose it in **Inspect a zone**. | “The map shows predicted pickup activity. Upper East Side North ranks first in this example, with about 405.5 expected pickups. Selecting the zone highlights its prediction.” |
| 42–53 seconds | Expand **All zone forecasts**. Keep the map and ranking visible as far as the viewport permits. | “The full table lets us inspect every modelled zone. These values are predictions, rather than recorded target-hour counts.” |
| 53–60 seconds | Stop clicking and conclude. | “This demonstrates the pipeline through to the user interface. Pickup forecasts do not measure unmet requests or recommend driver repositioning. Thank you.” |

The recorded API and browser example produced Upper East Side North 405.5, Penn Station/Madison Sq West 310.9, Upper East Side South 247.8, Upper West Side South 234.9 and Midtown East 207.7 expected pickups. Read only the first result in the video. Values refer to the saved spatial model and this exact hour.

## Rehearsal reminders

- Practise once with a timer. The timestamps are planned pacing, not a measured recording.
- Keep the final minute for the website. If running late, shorten navigation and optional explanations before the live demo.
- Avoid retraining, running test suites or downloading inputs during the recording.
- Use slide 7 only as screenshot backup if the live service fails, and identify it as a saved screenshot.
- Confirm the final recording is under six minutes and that the repository and video links are accessible to the assessor.

Evidence: existing nine-slide StreamCast presentation, checkpoint report, saved model comparison and the locally verified historical dashboard example. No new model evaluation is claimed by this script.

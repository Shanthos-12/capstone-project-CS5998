# StreamCast Technical Checkpoint Demo Script

## Detailed presentation and frontend walkthrough

CS5998 Milestone 2 requires completed preprocessing, EDA, baseline and improved methods, architecture, a code or system link, and a demonstration video no longer than six minutes. Aim for 5 minutes 40 seconds. The timing below includes navigation; rehearse with a timer. Read only the quoted narration during recording. The actions and explanations are preparation notes.

### Open these screens before recording

| Order | Screen | What it proves |
| --- | --- | --- |
| 1 | http://127.0.0.1:8765/dashboard | Working application and historical replay |
| 2 | Checkpoint report Section 2 | Data scope, counts and quality controls |
| 3 | `assets/training-calendar.png` | Exploratory analysis |
| 4 | `assets/offline-pipeline.png` and `assets/inference-pipeline.png` | System architecture |
| 5 | Checkpoint report Section 6 | Baseline and improved-model comparison |
| 6 | GitHub repository, with code folders and README visible | Accessible code and run instructions |

The dashboard currently contains forecast, map and ranking controls. It does not contain EDA or evaluation screens; show the report and saved charts for those parts. Open all screens in advance. The [Word report](StreamCast_Technical_Checkpoint_Guide.docx) and [Markdown report](StreamCast_Technical_Checkpoint_Guide.md) sit beside this script.

If the application is stopped, run the following from the StreamCast project directory and keep the terminal running:

```bash
MPLCONFIGDIR=artifacts/.matplotlib .venv/bin/python -m streamcast serve \
  --config configs/q1-2025.toml --host 127.0.0.1 --port 8765
```

The localhost URL is for your demonstration on this computer. Submit the repository link rather than presenting localhost as a public deployment. Hide credentials and unrelated tabs; use readable browser zoom and test microphone audio.

### 0:00–0:25 Introduce the project

**Show:** Dashboard. Point to the Historical replay badge, without clicking yet.

> Hello, I’m [your name]. My project is StreamCast, an end-to-end batch pipeline for forecasting hourly taxi pickups in Manhattan. For this technical checkpoint, I will show the data preparation, exploratory analysis, model comparison, architecture and working dashboard. The current demonstration uses historical replay to evaluate one-hour-ahead predictions.

### 0:25–1:10 Explain the data preparation

**Show:** Report Section 2. Point to the data period, raw record count and modelled grid.

> I used official NYC Yellow Taxi records from January to March 2025. The raw inputs contain about 11.2 million trips. After geographic and quality checks, about 9.83 million Manhattan pickups remain. Twenty zones were selected using training-period activity, giving 43,180 hourly zone records. The pipeline preserves raw files and records source identities and exclusions. It checks timestamps and zone identifiers, and fills zero counts only within confirmed coverage. UTC orders the hours, while calendar features use New York time to handle daylight-saving changes.

**Understand before presenting:** Exclusions include trips outside geographic scope; do not describe all excluded trips as corrupt. The selected 20 zones contain 6,375,525 pickups. Aggregation means millions of trips become thousands of hourly model rows.

### 1:10–1:45 Present the EDA

**Show:** `assets/training-calendar.png`. Point to the hourly profile and weekday patterns; leave the chart visible long enough to read.

> This analysis uses the training period only. The hourly profile shows a peak at 18:00 New York time in this sample. Activity also differs across locations: Midtown Center has the largest training total. These patterns motivate calendar variables and recent pickup-history features. Unusual peaks were flagged for inspection rather than automatically removed. Since the sample covers one quarter and selected zones, these findings do not establish annual or citywide patterns.

### 1:45–2:25 Explain the architecture

**Show:** Offline diagram first, then inference diagram. Move the cursor along the flow rather than reading every box.

> The offline pipeline validates local source files, aggregates hourly counts, creates chronological splits and features, and trains and evaluates the models. The selected model and experiment metadata are saved. In the serving workflow, FastAPI loads the saved model. A dashboard request supplies a forecast hour, and the API constructs features from earlier observations and returns zone predictions. The browser joins those predictions to local zone boundaries and displays the map and ranking. This implementation uses batch data and historical replay; it does not use Kafka or a live taxi feed.

### 2:25–3:15 Explain the models and results

**Show:** Report Section 6 comparison table. Point to previous week, temporal LightGBM and spatial LightGBM while keeping the other baselines visible.

> I compared previous-hour, previous-day and previous-week baselines with temporal and spatial LightGBM models. Features use calendar information, lagged counts and shifted rolling means. The spatial model also uses neighbours’ previous-hour activity. All methods use the same eligible timestamps, with chronological training, validation and test periods. Validation selected the spatial model. On the saved test set, its mean absolute error was 18.61 pickups per zone-hour, compared with 25.45 for the weekly baseline, a reduction of about 26.9 percent. Its advantage over temporal LightGBM was only about half a percent, so I do not claim statistical significance.

**Understand:** MAE 18.61 is an average absolute error in pickups per zone-hour, not 18.61 percent error. Precision at 5 measures agreement between predicted and observed top-five zones, not overall model accuracy.

### 3:15–4:50 Demonstrate the frontend

Return to the dashboard. Perform each action while explaining it. The demo example was checked against the local hotspot API during script preparation; rehearse the browser before recording.

| Step | Exact action | Explain or point to |
| --- | --- | --- |
| 1 | Set **Forecast date · UTC** to **19 March 2025**. Set **Hour · UTC** to **12:00**. Keep **Hotspot count** at **Top 5**. | Changing the date/hour clears the previous prediction. |
| 2 | Click **Load forecast** and wait for the success status. | The browser requests predictions from the API. |
| 3 | Point to **Forecast window · New York** and the UTC window beneath it. | This target is 12:00–13:00 UTC, equivalent to 08:00–09:00 EDT. |
| 4 | Point to **Latest observation hour · UTC**. | It shows 11:00 UTC, the start of the completed interval 11:00–12:00. |
| 5 | Point to **Predicted pickups · all modelled zones**. | This is a sum of expected pickups across 20 zones, not an actual count. |
| 6 | Show **Pickup forecast by zone**, then **Hourly hotspots**. | Darker shading means higher predicted pickups in this hour; the scale adapts between forecasts. |
| 7 | Click **Upper East Side North** in the ranked list, or choose it in **Inspect a zone**. | Its forecast appears below the map and the zone is highlighted. |
| 8 | Change **Hotspot count** to **Top 10**, then expand **All zone forecasts**. | This changes the displayed ranking; it does not retrain the model or issue a new prediction. |

**Narration while completing the actions:**

> I select 19 March 2025 at 12:00 UTC and load the forecast. The target is the following hour, shown here in UTC and New York time. The latest observation starts at 11:00 UTC and ends before the target interval. This matters because the model must not see pickups from the hour it is predicting.
>
> Although this date has already passed, the model treats that hour as future relative to its input. Historical replay lets us compare the prediction with the recorded outcome. The dashboard itself displays predictions, not target-hour actual counts.
>
> The map shows predicted pickup activity across the twenty zones. Upper East Side North is the highest-ranked zone in this example, with about 405.5 expected pickups. Selecting it highlights its forecast. I can also display ten ranked zones and expand the full table.
>
> These are expected counts, so decimals are valid. Hotspots mean the highest predicted pickup activity; they do not measure unmet requests or recommend where drivers should move. Forecasting the actual upcoming hour would require timely recent observations, which monthly historical files do not provide.

**Expected Top 5 for this specific example:** These are predictions, not recorded outcomes. The verified API model ID was `q1-poisson-v2/lightgbm_spatial`, with mode `historical_replay` and latest observation `2025-03-19T11:00:00Z`.

| Rank | Zone | Predicted pickups rounded to one decimal |
| --- | --- | ---: |
| 1 | Upper East Side North | 405.5 |
| 2 | Penn Station/Madison Sq West | 310.9 |
| 3 | Upper East Side South | 247.8 |
| 4 | Upper West Side South | 234.9 |
| 5 | Midtown East | 207.7 |

### 4:50–5:20 Show code and verification

**Show:** GitHub repository or local repository structure. Point to `src/streamcast`, `tests`, configuration and README. Do not scroll through large amounts of source.

> Reusable pipeline and application code live under src/streamcast. The configuration defines the data period, splits and modelling settings. Tests cover transformations, chronological features, missing history and serving behaviour. The last recorded full verification passed 137 Python tests and five JavaScript tests. Leakage checks verify that changing target-hour or later observations does not affect a forecast. The repository link is included with my submission.

Use the final sentence only once the link is included. Describe test counts as previously recorded verification unless you have rerun them. Staged local files are not visible on GitHub until committed and pushed.

### 5:20–5:40 Close the presentation

**Show:** Dashboard or report introduction. Stop clicking.

> This checkpoint demonstrates a complete historical batch forecasting pipeline, with preprocessing, exploratory analysis, baseline and improved models, and an API and dashboard. The present scope is three months and twenty zones. Broader seasonal evaluation and timely data ingestion remain future work. Thank you.

## Reference sheet for preparation and questions

Do not read every number in the video. Keep this table available for rehearsal and the viva.

| Item | Recorded value |
| --- | ---: |
| Raw trip rows | 11,198,026 |
| Retained geographic Manhattan pickups | 9,827,037 |
| Unique scope or quality exclusions | 1,370,989 |
| Pickups in selected 20 zones | 6,375,525 |
| Full modelled grid | 43,180 zone-hours |
| History warm-up | 168 hours |
| Eligible training rows | 26,860 |
| Eligible validation rows | 6,480 |
| Eligible test rows | 6,480 |
| Test forecast hours | 324 |

The full training split has 30,220 rows before warm-up. All zones at one timestamp stay in the same chronological split. UTC half-open split boundaries are training `[2025-01-01 05:00, 2025-03-05 04:00)`, validation `[2025-03-05 04:00, 2025-03-18 16:00)` and test `[2025-03-18 16:00, 2025-04-01 04:00)`. Training EDA includes 4,375,229 pickups, 118 zero-count zone-hours and 579 upper-IQR flags. Flags were not automatically removed.

| Method | Test MAE | Test RMSE | Test WAPE | Precision at 5 |
| --- | ---: | ---: | ---: | ---: |
| Previous hour | 35.831 | 54.320 | 23.17% | 0.7512 |
| Previous day | 43.580 | 77.646 | 28.18% | 0.7321 |
| Previous week | 25.452 | 40.619 | 16.46% | 0.7765 |
| Temporal LightGBM | 18.709 | 29.117 | 12.10% | 0.8272 |
| Spatial LightGBM | 18.609 | 28.891 | 12.04% | 0.8278 |

These are preserved final-test results, not newly generated measurements. Model selection used validation before test access. Later experiments must acknowledge that Q1 test results are now exposed.

### Likely supervisor questions

**Why only 2025?** The saved experiment covers Q1 2025. Supported target hours are 8 January 2025 at 05:00 UTC through 1 April 2025 at 03:00 UTC inclusive. The first week supplies historical features. Other dates need corresponding observations and validated model compatibility.

**Are these finished trips on the map?** Inputs are historical, but displayed counts are forecasts generated from observations before the selected target hour. Recorded outcomes are used separately for evaluation.

**Can it forecast June today?** The current model expects recent pickup counts immediately before its target hour. Forecasting months ahead would need a separately designed and evaluated approach. A future date picker alone would not solve that.

**Is this an end-to-end pipeline?** Yes, within its historical batch scope: source validation, processing, features, model comparison and serving. Live ingestion remains unimplemented.

**Why LightGBM?** It is a tree-based method suited to the engineered tabular features and was evaluated against simple forecasting baselines. We cannot claim superiority to methods that were not tested.

**What does the spatial comparison prove?** It measures the observed contribution of neighbouring zones’ prior-hour activity. The spatial model won on validation, but its test advantage over temporal LightGBM was small, without a significance claim.

### Recording and submission checks

- Rehearse one complete successful request before recording.
- Verify the microphone, readable text, map geometry and zone selection.
- Rehearse with a timer; keep the final video at most six minutes. Shorten navigation pauses and optional clicks if needed.
- Do not run training, downloads or installations during the recording.
- Verify repository and video access. The student guide requests a public GitHub repository.
- Include architecture diagrams, code link and the required technical evidence in the submission.

Sources: supplied CS5998 student guide; local checkpoint report; numbered data-preparation and modelling documents; dashboard `index.html` and `app.mjs`; verified local `/ready` and `/hotspots` responses for the example above.

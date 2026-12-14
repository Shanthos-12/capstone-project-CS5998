# StreamCast Technical Checkpoint Summary

CS5998 Capstone Project  
Shanthos P  
Student ID 268494L  
November 2026

StreamCast predicts hourly taxi pickups for 20 selected Manhattan zones. This summary presents the completed data preparation, exploratory analysis, model comparison and working dashboard.

The current demonstration uses **historical replay**: it predicts a selected hour using only observations from earlier hours. It does not yet forecast the actual upcoming hour from a live taxi feed.

## 1 Data preparation

The project uses official NYC Yellow Taxi trip records from January to March 2025. The pipeline checks the data and groups accepted trips into hourly counts for each zone.

| Data summary | Recorded value |
| --- | ---: |
| Source period | January–March 2025 |
| Raw trip records | 11,198,026 |
| Retained Manhattan pickups | 9,827,037 |
| Scope or quality exclusions | 1,370,989 |
| Pickups in the selected 20 zones | 6,375,525 |
| Final hourly dataset | 43,180 zone-hour records |

Checks include timestamps, zone identifiers and source coverage. Raw files remain unchanged. Exclusions include trips outside the chosen geographic area, as well as quality issues. Missing input data is not treated as zero pickups.

The zones were selected using training data only. Earlier periods train the model; later periods support validation and testing.

Source: supplied checkpoint report and saved Q1 data-preparation results. Counts cover different stages and should not be added together.

## 2 Exploratory Data Analysis

The charts below use the training period only. They show how pickup activity varies by time and location.

![Average training pickup activity by hour, weekday and day type](assets/training-calendar.png)

*Figure 1 Average pickup activity by hour, weekday and day type.*

The average hourly profile peaks at 18:00 New York time in this sample. This supports using time-of-day and recent-history features.

![Training pickup totals in the 20 selected zones](assets/training-zone-volumes.png)

*Figure 2 Total training-period pickups in the 20 selected zones.*

Midtown Center has the largest training total at 352,539 pickups. These results describe selected zones in the training period, not the whole city or all seasons.

## 3 Baseline and improved model results

Three simple baselines reuse the previous hour, day or week. The improved models use LightGBM, which combines decision trees. The temporal model uses time and past pickup counts; the spatial model also uses nearby zones’ earlier activity.

![Saved test MAE comparison for baselines and LightGBM models](assets/test-comparison.png)

*Figure 3 Saved test comparison; lower mean absolute error is better.*

| Method | MAE | RMSE | WAPE |
| --- | ---: | ---: | ---: |
| Previous hour | 35.831 | 54.320 | 23.17% |
| Previous day | 43.580 | 77.646 | 28.18% |
| Previous week | 25.452 | 40.619 | 16.46% |
| Temporal LightGBM | 18.709 | 29.117 | 12.10% |
| Spatial LightGBM | 18.609 | 28.891 | 12.04% |

All methods use the same 6,480 test zone-hours. MAE measures average absolute error in pickups per zone-hour. Validation selected the spatial model before final testing.

The spatial model reduces test MAE by about 26.9% compared with the weekly baseline. Its advantage over temporal LightGBM is small, about 0.53%; no statistical-significance claim is made.

Source: preserved q1-poisson-v2 test results. The figure and table report the same experiment.

## 4 System architecture

The offline workflow turns historical source files into a validated dataset, features, trained models and evaluation results.

![StreamCast offline data preparation, training and evaluation workflow](assets/offline-pipeline.png)

*Figure 4 Data preparation, training and evaluation workflow.*

The pipeline keeps time order throughout evaluation. To forecast an hour, it uses only completed earlier hours. This prevents the answer from entering the model’s inputs.

This is an end-to-end batch pipeline. A live streaming feed or Kafka pipeline is not part of the current implementation.

## 5 API and dashboard workflow

The API loads the saved model. The dashboard sends a selected forecast hour and displays the returned predictions on a map and in a ranked list.

![StreamCast forecast request and dashboard workflow](assets/inference-pipeline.png)

*Figure 5 Forecast request and dashboard workflow.*

The API checks model readiness and available historical coverage. Missing history or incompatible model files produce an error rather than a fabricated forecast.

The map uses local taxi-zone boundaries. Hotspots indicate the highest predicted pickup activity; they do not measure unmet requests or recommend driver repositioning.

## 6 Working dashboard and submission links

Example: **19 March 2025, 12:00–13:00 UTC**. The latest observed hour starts at 11:00 UTC and ends before the prediction target.

![Dashboard forecast with Upper East Side North selected](assets/dashboard-demo.png)

*Figure 6 Dashboard forecast with Upper East Side North selected.*

Upper East Side North has about **405.5 expected pickups** in this example. The displayed values are predictions; actual target-hour counts are evaluated separately.

Verification: the last recorded full run passed 137 Python tests and 5 JavaScript tests on 26 November 2026.

Code: [StreamCast GitHub repository](https://github.com/Shanthos-12/capstone-project-CS5998).

**Demo video:** add the accessible recording link before submission; maximum six minutes.

Next steps: extend historical coverage, evaluate candidate models on a later uninspected period, analyse errors and improve reproducibility. More data does not guarantee improvement. Operational upcoming-hour forecasts still require timely recent observations.

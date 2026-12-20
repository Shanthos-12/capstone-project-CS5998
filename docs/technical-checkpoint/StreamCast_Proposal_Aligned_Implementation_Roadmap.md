# StreamCast: proposal alignment and implementation roadmap

Planning revision: 2 December 2026. Status: proposed work, not completed implementation.

Implementation update, 2 December 2026: the Step 1–2 foundation is implemented; see the [preservation, experiment and timestamp/coverage handoff](Step_1_2_Experiment_Foundation.md). Q1 evidence is preserved and the new contracts pass synthetic and regression checks. The annual experiment is defined but not run: April–December inputs are missing. Steps 3–7 remain planned.

Implementation update, 17 December 2026: Step 3 is complete. All twelve months are verified, annual preparation and training EDA have run, and monthly/neighbour analysis is saved. See the [Step 3 handoff](Step_3_Expanded_Data_and_EDA.md). Steps 4–7 remain planned; new model selection and final-test scoring have not run.

Implementation update, 18 December 2026: Step 4 is complete; see the [validation comparison handoff](Step_4_Validation_Comparison.md). Seven candidate fits and four baselines were compared on common validation keys. The selected method and artifacts are frozen; Steps 5–7 remain planned.

Implementation update, 19 December 2026: Step 5 is complete; see the [frozen-model final assessment](Step_5_Frozen_Model_Assessment.md). The preselected method was assessed on November–December; test results and exclusions are saved without changing model selection. Steps 6–7 remain planned.

Implementation update, 19 December 2026: the annual-serving and dashboard portion of Step 6 is implemented, with historical context, hourly replay and saved-evaluation views. See the [Step 6 integration handoff](Step_6_Annual_Dashboard_Integration.md). The separate raw-trip event replay runner/checkpoint remains planned; Step 7 remains planned.

## 1. Purpose and scope

Build on the working checkpoint system to deliver the original proposal: an end-to-end system that forecasts observed taxi pickups for the next hour in selected zones and ranks predicted hotspots. Its primary engineering contribution is a reproducible data-to-forecast pipeline; time-series modelling provides the analytics component.

Sources:

- Original three-page **StreamCast – Milestone 1 Project Definition**, supplied at `/home/shanthosh/Downloads/StreamCast – Milestone 1 Project Definition.pdf`.
- [Existing depth and engineering assessment](StreamCast_Capstone_Depth_and_Engineering_Plan.md).
- Current Q1 configuration and source code, plus the [checkpoint report](StreamCast_Technical_Checkpoint_Guide.md) and its supporting evidence.

The original proposal targets approximately 12 months of Yellow Taxi data and permits a controlled geographic subset. Keep 20 training-selected Manhattan zones initially so the larger time range remains practical. More zones are a separate experiment, not a prerequisite.

Pickups are a demand proxy. We do not observe unmet requests or driver availability and do not claim to optimize repositioning. The forecast horizon remains one hour. Training on more months does not turn this into a reliable months-ahead forecaster.

The proposal explicitly allows historical replay. A replay clock makes a past hour the simulated present: use observations before hour H to predict H, then reveal H's observed counts after that hour completes. Monthly TLC releases do not provide a real-time feed. Kafka would transport replay events; it would not change their historical origin.

## 2. Alignment with the proposal

| Proposal item | Current position | Next action |
| --- | --- | --- |
| Approximately 12 months of data | January–March 2025 experiment | Expand toward January–December 2025 in stages, subject to verified source coverage and DST feasibility. Document any agreed scope reduction. |
| Controlled zones and geographic inputs | 20 training-selected Manhattan zones and official polygons | Retain the approach; select zones using the new training period only and version the selection. |
| Reproducible ingestion and preprocessing | Implemented for Q1, including validation and coverage-aware aggregation | Extend manifests, failure recovery and reproduction evidence to the larger run. |
| Temporal, geographic and seasonal EDA | Q1 temporal/geographic evidence exists | Add month-level patterns and neighbouring-zone relationships using development data. Avoid causal explanations unsupported by evidence. |
| Previous hour/day/week and historical-average baselines | First three implemented | Add a training-fitted zone/hour historical-average baseline with documented fallback. |
| Calendar, lags, rolling means, trends and holidays | Calendar, lags and rolling features exist | Add explicit past-only trend features and a documented public-holiday calendar. |
| Temporal and spatial tree-based models | Temporal and spatial LightGBM implemented | Evaluate feature additions fairly. Another model family is optional. |
| Chronological evaluation and ablation | Frozen Q1 comparison and temporal/spatial comparison exist | Add calendar/history/holiday/trend ablations and a later untouched final assessment. |
| Error and hotspot metrics, interpretation | Aggregate metrics, ranking metrics and model artifacts exist | Explain zone/hour/peak errors, feature importance and the size and consistency of spatial benefit. |
| Historical demand and predicted-hotspot dashboard | Forecast map/rankings exist | Add historical context, forecast-versus-observed evaluation and clear forecast cutoff labels. |
| Demo of historical events processed into next-period forecasts | Historical forecast selection exists | Add a chronological replay demonstration with visible processing progress and next-hour output. |
| Reproducibility and meaningful repository history | Configurations, code and checkpoint documents exist | Verify a clean handoff, document performance, and make final evidence accessible. |
| Kafka, weather, deep learning/graph models | Not core requirements | Consider only after the required outputs are verified. |

This is an alignment review, not a fresh execution certificate. Existing results and test reports describe their recorded runs; this planning update does not rerun the application or tests.

## 3. Step-by-step implementation

### Step 1 — Preserve the checkpoint and define the new experiment

Inventory source checksums, configurations, saved outputs, model metadata, dependency versions and the existing checkpoint evidence. Keep the Q1 experiment unchanged and use separate run identifiers and output directories for future work.

Write down the final scope, feature candidates, model-selection metric, compute budget and split policy before inspecting new test outcomes. The Q1 test has already been examined and must not be described as an untouched final test again.

**Completion evidence:** a versioned experiment specification, input/output inventory and commands to reproduce the checkpoint with its compatible code/environment. Preserve the existing code-identity guard; do not rewrite frozen metadata to bypass it after code changes.

### Step 2 — Resolve time and coverage contracts before expanding data

The current configuration rejects ambiguous local times by failing the month. A full-year dataset includes the autumn clock change, so merely adding November will not solve year-round coverage.

Inspect source timestamp semantics and implement an explicit `America/New_York` policy while preserving UTC chronology. If source timestamps cannot distinguish the repeated autumn hour, do not guess event order. Report affected records and quarantine uncertain intervals; exclude target/history windows affected by uncertain coverage under a documented policy. Such intervals must never become zero demand. Test spring and autumn transitions with clearly labelled synthetic fixtures.

Define stage contracts for source identity, schema, zone IDs, coverage, exclusions and output lineage. Preserve raw records; do not deduplicate visually identical trips without a reliable unique identifier.

**Completion evidence:** timestamp policy, coverage manifest, DST tests, and demonstrations that missing/corrupt sources stop or explicitly restrict processing rather than silently producing zeros. Full-year ingestion remains conditional on this gate.

### Step 3 — Expand coverage and refresh development EDA

Use 2025 as the proposed target year. Expand first to six months to check memory, runtime and coverage, then toward twelve months. Inspect local inputs first. Before external acquisition, provide the official source, destination and exact commands for the user to run, as required by project rules. Do not install dependencies or fetch files automatically.

Capture URLs, acquisition times, file sizes and checksums. Process months incrementally into validated hourly data. Select zones from training data only, then keep them fixed across validation/test. Verify counts, exclusions and coverage reconciliation.

Use training/development data for hourly, weekday/weekend, monthly, geographic and neighbour-correlation charts. Show sample sizes and coverage alongside comparisons. One year supports within-year pattern analysis, not claims of multi-year seasonal stability.

**Completion evidence:** a new data-quality report, source manifest, reproducible processed outputs and explanatory EDA figures. Six months is an intermediate milestone, not fulfillment of the approximately twelve-month target.

### Step 4 — Complete baselines and test feature value

Add the missing historical-average baseline: mean count per zone and local hour, fitted on training data only. Document a training-only fallback for unseen groups. A zone/weekday/hour variant can be a separately named candidate.

Add public-holiday indicators with a documented calendar source and jurisdiction. Calendar information must be knowable at forecast time. Define a small number of explicit trend features, such as differences between prior-hour counts or shifted rolling averages. Test that every historical input precedes H and is computed independently per zone.

Compare these candidates on identical eligible timestamps after common warm-up:

1. Previous-hour, previous-day, previous-week and historical-average baselines.
2. Calendar-and-zone LightGBM without observed demand history.
3. Temporal LightGBM with lag and rolling history.
4. Temporal model with holiday/trend additions, including separate ablations where feasible.
5. Spatial model with neighbouring-zone history on the same temporal feature set.

Use validation for feature and hyperparameter decisions. Keep tuning small and record unsuccessful candidates. Select a model based on evidence; do not promise that extra features or a larger model will win.

**Completion evidence:** validation comparison and ablation tables, feature definitions, cutoff tests and a reasoned model choice. Keep clipping, missing-history rules, ranking ties and zero-denominator metric handling explicit.

### Step 5 — Freeze and assess the new model

A provisional full-year partition is January–August for training, September–October for validation and November–December for final test. Finalize exact UTC boundaries and eligibility rules before model experiments; the DST/coverage gate must be resolved first. All zones for a timestamp stay in one split.

The candidate final-test outcomes must remain uninspected during model selection. Source validation is necessary, but do not use held-out target distributions or performance to redesign the model. Earlier exposed Q1 data can be part of development with that history disclosed. Optional rolling validation stays within development periods and does not repeatedly evaluate the final test.

Freeze the selected configuration, then assess all comparison methods on identical final-test keys. Report MAE, RMSE, WAPE, Precision@K and Recall@K, plus zone/hour/peak slices and important failure cases. Compare the same number of predicted and actual top-K zones and explain why precision and recall coincide in that setup.

**Completion evidence:** immutable experiment metadata, final metrics, comparison plots and an honest error-analysis narrative. A small spatial gain must not be called statistically significant without an appropriate time-dependent uncertainty analysis.

### Step 6 — Make historical context and forecasting visible in the dashboard

Add three clear views: historical demand, next-hour forecasts, and held-out evaluation. Show the selected zone's historical counts and an actual-versus-predicted chart where observed outcomes are available. Keep model evaluation separate from the live replay view.

For each forecast display the simulated current time, latest available observation, forecast interval, timezone, model/run identifier and coverage state. During replay, hide the current target's actual count until the simulated hour ends. Label unavailable history and out-of-range requests clearly.

Demonstrate the end-to-end flow by processing historical trips in chronological replay and publishing completed hourly counts to the forecasting step. Begin with a local replay runner; Kafka is not necessary for this acceptance test. Use bounded batches, a defined ordering policy and checkpointed progress. A file/row replay identifier can prevent processing the same replay record twice, but is not a real-world unique trip identifier.

**Completion evidence:** a reproducible walkthrough showing events processed, a completed hour, a forecast for the next hour, its map/rankings, and the later observed outcome. Verify replay/offline count agreement on a covered sample, restart behavior and no target leakage.

### Step 7 — Prove engineering quality and prepare the final handoff

Provide one documented local workflow with explicit stage dependencies and validated outputs. Resume only when upstream identities/configuration match; use atomic publication so partial files are not treated as complete. Test missing sources, incomplete history, interrupted processing and incompatible model artifacts.

Benchmark ingestion, aggregation, features, fitting and serving separately. Record machine specifications, input bytes/rows, wall time, peak memory where measurable, output size and repetitions. Compare increasing covered workloads, such as one, three, six and twelve months where available. For the API, separate startup/cold requests from warm requests and record request count, concurrency and p50/p95 latency. Choose any latency target before measuring and explain its user need.

Keep Parquet and the existing local processing approach unless measurements justify a change. The proposal permits DuckDB or PostgreSQL; it does not require both. Discuss observed laptop limits rather than asserting distributed scalability.

**Completion evidence:** a benchmark report, failure/recovery checklist, architecture diagrams matching implemented behavior, reproducibility instructions and an independently repeated run if resources permit. Update final-report and demonstration evidence using actual outputs, with planned components explicitly marked.

## 4. Suggested 30-day sequence

This is a relative planning window, not a confirmed university deadline or a guarantee of completion.

| Window | Work | Exit condition |
| --- | --- | --- |
| Days 1–3 | Steps 1–2: preserve evidence, define experiment, resolve coverage/DST design | New experiment specification and tested time policy |
| Days 4–9 | Step 3: staged data expansion and development EDA | Validated coverage and new EDA; otherwise record the blocker and revise scope explicitly |
| Days 10–16 | Step 4: missing baseline, feature candidates and validation comparisons | Selected candidate and reproducible ablation results |
| Days 17–20 | Step 5: freeze and final assessment | Untouched-test results and error analysis |
| Days 21–26 | Step 6: dashboard context and chronological replay | Demonstrable prediction-before-observation flow |
| Days 27–30 | Step 7: benchmark, recovery/reproduction verification and reporting | Reviewable engineering evidence and final handoff |

Record runtime and memory during development rather than waiting until the final days. Begin interface design using existing Q1 artifacts while expanded-data work progresses, without presenting Q1 outputs as new results.

## 5. Optional work and scope limits

Only consider Kafka after the local replay and core evaluation work. A Kafka extension should answer a specific question about decoupling ingestion from consumers or replay/recovery. It requires event-time, ordering, late-event, duplicate-processing, consumer restart and coverage policies, plus a measured demonstration. It is simulated streaming, not access to current taxi trips.

Weather requires historical availability aligned to the forecast cutoff; contemporaneous observed weather can leak information unavailable before H. Deep learning, graph networks, new infrastructure and citywide expansion are optional experiments. Do not add all of them to the delivery plan.

If time is constrained, retain the required data/evaluation/reproducibility work and reduce optional infrastructure. If approximately twelve months cannot be processed defensibly, document the reason and obtain academic agreement on the reduced scope rather than claiming full proposal completion.

## 6. What completion means

- [ ] Approximately twelve months processed, or an explicitly agreed reduced scope; all coverage limitations reported.
- [ ] Time-aware data validation, source provenance and training-only selection verified.
- [ ] Proposal baselines and a justified improved model compared without leakage.
- [ ] Feature ablations, held-out assessment, error analysis and importance evidence saved.
- [ ] Historical demand, next-hour forecast maps and rankings understandable in the dashboard.
- [ ] Historical processing/replay visibly produces next-period forecasts before revealing outcomes.
- [ ] Performance and recovery behavior measured on documented hardware.
- [ ] Reproduction instructions, architecture, repository access and assessment artifacts checked.

The recommended first implementation task is Steps 1–2: preserve the checkpoint and establish the larger experiment's time, coverage and evaluation contracts. This protects the validity of every later improvement.

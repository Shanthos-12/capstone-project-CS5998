# StreamCast: proposal alignment and implementation roadmap

Planning revision: 2 December 2026. Current status reviewed: 22 December 2026. **Steps 1–6 and Steps 7A–7D are complete for their recorded local scope. Step 7E's run guide, architecture, evidence package, restoration and access audit are implemented and locally verified; publication and final assessment deliverables remain open.** See the [Step 7E handoff](Step_7E_Final_Handoff.md) and [final package](../final-handoff/README.md). Step 7 overall remains open until the new code/documents are published, asset access is verified and final-report/submission items are completed. Independent package installation and a different host/OS are not certified.

Implementation update, 2 December 2026: the Step 1–2 foundation is implemented; see the [preservation, experiment and timestamp/coverage handoff](Step_1_2_Experiment_Foundation.md). Q1 evidence is preserved and the new contracts pass synthetic and regression checks. The annual experiment is defined but not run: April–December inputs are missing. Steps 3–7 remain planned.

Implementation update, 17 December 2026: Step 3 is complete. All twelve months are verified, annual preparation and training EDA have run, and monthly/neighbour analysis is saved. See the [Step 3 handoff](Step_3_Expanded_Data_and_EDA.md). Steps 4–7 remain planned; new model selection and final-test scoring have not run.

Implementation update, 18 December 2026: Step 4 is complete; see the [validation comparison handoff](Step_4_Validation_Comparison.md). Seven candidate fits and four baselines were compared on common validation keys. The selected method and artifacts are frozen; Steps 5–7 remain planned.

Implementation update, 19 December 2026: Step 5 is complete; see the [frozen-model final assessment](Step_5_Frozen_Model_Assessment.md). The preselected method was assessed on November–December; test results and exclusions are saved without changing model selection. Steps 6–7 remain planned.

Implementation update, 19 December 2026: the annual-serving and dashboard portion of Step 6 is implemented, with historical context, hourly replay and saved-evaluation views. See the [Step 6 integration handoff](Step_6_Annual_Dashboard_Integration.md). The separate raw-trip event replay runner/checkpoint remains planned; Step 7 remains planned.

Initial runner delivery, 20 December 2026, before API/dashboard integration: the local runner added deterministic batches, atomic SQLite progress, completed-hour publication and offline count reconciliation. Its real two-hour sample processed 5,409 events; all 40 zone-hour counts matched, resumed/uninterrupted forecasts were identical, and the existing annual predictor matched exactly. See the [trip replay handoff](Step_6_Trip_Event_Replay.md). At that point the CLI and dashboard had separate observation paths, so Step 6 was still partial. The subsequent integration delivery below closed that gap.

Subsequent integration update, 20 December 2026: that remaining connection is implemented and verified. `serve --replay-run` attaches the API and dashboard to one run; atomic publication includes the next forecast, and the server owns the clock. The 100-case Python subset, 10 JavaScript contracts, actual process restart and real browser walkthrough passed. All 40 zone-hour counts matched, with 5,409 events in 12 batches. The [integrated handoff](Step_6_Replay_API_Dashboard.md) closes Step 6; Step 7 remains open.

Implementation update, 21 December 2026: Step 7A is implemented and verified. Three repetitions of January preparation and two-hour replay, plus nine owned API-server profiles, recorded wall/CPU timings, peak worker/server RSS and first/warm HTTP latency. All 17 benchmark tests and 567 real response checks passed; all 476 protected files were unchanged. No real model fitting, selection or accuracy scoring was run. One-month preparation and two-hour replay do not establish multi-prefix or full-year performance. See the [protocol](Step_7A_Benchmark_Runner.md) and [results](Step_7A_Benchmark_Results.md).

Implementation update, 22 December 2026: Step 7B is complete for its declared local protocol. Three repetitions each for three/six/twelve months, three reconciled two-hour replays and three fixed train-only fits passed. All seventeen new tests passed; all 666 protected files, including earlier benchmark outputs, were unchanged. Median preprocessing was 6.710/13.519/27.449 seconds; temporal features were 14.351/39.122/120.670 seconds. Fitting the fixed selected method on 113,260 original training rows took a median 4.484 seconds, with every disposable model byte-identical to the frozen selected model. No accuracy scoring or selection change occurred. See the [Step 7B protocol](Step_7B_Scaling_and_Training_Benchmarks.md) and [measured report](Step_7B_Benchmark_Results.md).

Implementation update, 22 December 2026: Step 7C is complete for the declared local preparation/forecast workflow. All 31 synthetic tests passed. The final annual-data run `step7c-2026-12-22-v2` survived actual owned-process-group SIGKILL, reused three upstream stages and retried the interrupted feature stage once. Resumed and uninterrupted runs matched all 45 generated Parquet outputs byte-for-byte and all 40 sample zone forecasts. Repeating the completed CLI reused all five stages without new attempts. All 1,410 original source/model/result/artifact files were unchanged, and the Q1 checkpoint passed 311 comparisons. See the [workflow guide](Step_7C_Workflow_Recovery.md) and [recovery results](Step_7C_Workflow_Recovery_Results.md). This is the same machine/environment; independent environment reproduction, training/EDA/deployment recovery and final handoff are not certified.

Implementation update, 22 December 2026: Step 7D is complete for the declared same-host, copied-dependency-image mode. Preflight verified 26 dependency pins and 38 installed distributions. The separate local Git checkout/venv reproduced all 45 generated Parquet files byte-for-byte and all 40 sample forecasts; all five workflow stages completed on attempt 1. All twelve owned loopback API/dashboard checks passed. The checked metadata copy relocates only absolute frozen-input keys; original weights/configuration/metrics and the saved assessment chain remain preserved. All 1,844 original files, the original dependency image and computational code/configuration were unchanged; Q1 preservation passed 311 comparisons. All 20 new synthetic tests passed. See the [reproduction guide](Step_7D_Reproduction.md) and [results](Step_7D_Reproduction_Results.md). A fresh package resolver/install, another host/OS and a new browser walkthrough remain unverified.

## Next delivery priorities — 22 December 2026

The remaining proposal work takes priority over introducing another model family. Reinforcement learning is excluded from the current scope, as agreed in chat.

1. **Retain the integrated Step 6 acceptance record.** The same replay run now feeds the prediction API and dashboard. Keep its tested forecast-before-observation, publication, map/ranking, outcome and actual restart evidence as the reference while moving to Step 7. Historical exploration remains a separate mode. Kafka remains optional.
2. **Retain the measured cost evidence before optimizing.** Steps 7A–7B now record source verification, composite preparation/aggregation, split/feature generation, fixed train-only fitting, short replay, API startup, warmed latency and peak RSS under declared protocols. Three/six/twelve-month preparation and fitting-cost reports are complete. Feature generation dominates measured preparation time; profile it before proposing an optimization. Full-year event-replay throughput and distributed scaling remain unverified. Earlier validation-fitting times include validation evaluation/early stopping and are not a controlled speedup baseline for the fixed-round benchmark.
3. **Retain the recovery/reproduction evidence and its limits.** Step 7C covers local preparation/forecast interruption recovery. Step 7D adds a separate Git checkout and copied-dependency venv, matching annual data/forecasts and successful real API/dashboard HTTP checks. These share the host/OS/base interpreter; they are not independent package-install or clean-machine proof. Existing integrated replay/API restart evidence remains separate. Training, EDA, assessment publication and deployment recovery remain outside the Step 7C orchestration scope.
4. **Publish and complete final assessment materials.** Step 7E now supplies reviewed run/restoration commands, current annual/replay/workflow/reproduction diagrams, a numbered evidence index, an exact local asset archive, an access audit and a reproducibility appendix draft. Anonymous GitHub checks found public `main` but an older `code-only` default; new Step 7D/7E files still need pushing. Provide/check an assessor-accessible archive link and finalize the approximately 25–30-page report with reflection and Appendix A. The checkpoint's six-minute video rule is not assumed to be a final-submission requirement.

Model tuning is a subsequent optional experiment, not a missing baseline/improved-model requirement: that comparison is already complete. If pursued, define a new ID and chronological validation protocol before fitting; November–December has been exposed and cannot become an untouched assessment again. A fresh final assessment requires a later, previously unexamined period. Keep the existing model and reported results as the preserved reference.

The dated updates below are historical. The alignment table and completion checklist describe the current state; the detailed numbered steps retain the original implementation instructions.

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
| Approximately 12 months of data | All twelve 2025 months verified and prepared; DST exclusions reported | Preserve provenance and explain coverage limits in final evidence. |
| Controlled zones and geographic inputs | 20 training-selected Manhattan zones and verified official polygons | Retain the frozen cohort and version any future experiment separately. |
| Reproducible ingestion and preprocessing | Annual preparation/recovery verified; Step 7D separate-checkout/copied-environment data and forecasts match | Retain restoration instructions and explicit platform/install limits in the final handoff. |
| Temporal, geographic and seasonal EDA | Training-only temporal/geographic charts, January–August monthly profiles and neighbour analysis saved | Present findings with exposure/sample counts and one-year limitations. |
| Previous hour/day/week and historical-average baselines | All four implemented and evaluated on common validation/test keys | Retain original comparisons; no further baseline is required for this item. |
| Calendar, lags, rolling means, trends and holidays | All implemented with past-only history and documented holiday scope | Preserve feature definitions and cutoff checks. |
| Temporal and spatial tree-based models | Seven LightGBM variants compared on validation; selected method frozen | Another family or further tuning is optional and needs a new protocol. |
| Chronological evaluation and ablation | Annual splits, feature ablations and November–December assessment completed | Preserve fixed selection and disclose that the final test is now exposed. |
| Error/hotspot metrics and interpretation | MAE/RMSE/WAPE, ranking metrics, month/zone/hour/peak slices and gain importance saved | Integrate existing evidence and limitations into final reporting. |
| Historical demand and predicted-hotspot dashboard | Exploration views retained; attached replay mode shares the runner's saved forecasts and committed clock | Preserve both modes and use the integrated walkthrough in final evidence. |
| Demo of historical events processed into next-period forecasts | Complete for a verified local sample: replay → prediction API → dashboard, including real restart and all 40 zone-hour count checks | Retain the recorded evidence; measure broader workloads in Step 7. |
| Reproducibility and meaningful repository history | Code, frozen experiments, benchmarks, recovery and separate-checkout/venv reproduction evidence exist | Finish handoff/access checks and annual architecture diagrams. |
| Kafka, weather, deep learning/graph models | Optional enhancements in original proposal | Leave out unless core work is complete and a justified scope decision is made. |

Each dated handoff records its own execution evidence and limitations. The December 20 runner delivery passed 63 targeted tests and a two-hour real-data replay; it does not certify full-year replay, overall throughput or independent reproduction.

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

**Current status: complete for controlled local historical replay.** The runner, API and dashboard share a verified run and clock. The [acceptance record](Step_6_Replay_API_Dashboard.md) includes the real browser path, actual process restart, strict observation cutoffs and count reconciliation. The original implementation instructions and acceptance criteria follow.

Add three clear views: historical demand, next-hour forecasts, and held-out evaluation. Show the selected zone's historical counts and an actual-versus-predicted chart where observed outcomes are available. Keep model evaluation separate from the live replay view.

For each forecast display the simulated current time, latest available observation, forecast interval, timezone, model/run identifier and coverage state. During replay, hide the current target's actual count until the simulated hour ends. Label unavailable history and out-of-range requests clearly.

Demonstrate the end-to-end flow by processing historical trips in chronological replay and publishing completed hourly counts to the forecasting step. Begin with a local replay runner; Kafka is not necessary for this acceptance test. Use bounded batches, a defined ordering policy and checkpointed progress. A file/row replay identifier can prevent processing the same replay record twice, but is not a real-world unique trip identifier.

**Completion evidence:** a reproducible walkthrough from one identified replay run showing events processed, a completed hour, a forecast for the next hour, its API response and dashboard map/rankings, and the later observed outcome. The service and display must follow that run's committed simulation clock and publications, including after restart. Verify replay/offline count agreement on a covered sample, restart behavior and no target leakage. Keep this step open until the full path is tested.

### Step 7 — Prove engineering quality and prepare the final handoff

**Current status: engineering evidence and local handoff prepared; release/submission open.** Steps 7A–7D verify API/pipeline benchmarks, fixed fitting cost, interruption recovery and separate-checkout/venv reproduction under the recorded local modes. [Step 7E](Step_7E_Final_Handoff.md) adds final run/restoration instructions, current diagrams, evidence organization and actual access findings. Publication, remote artifact access and final-report completion remain open. These runs preserve existing model/results and do not establish another host/OS, independent package installation, distributed scaling, physical power-loss behavior or full-year event-replay throughput.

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

Checked items record verified component deliverables. Overall completion also requires every remaining integration and handoff item below; a working component alone does not close the end-to-end commitment.

- [x] Approximately twelve months processed; all coverage limitations reported.
- [x] Time-aware data validation, source provenance and training-only selection verified.
- [x] Proposal baselines and a justified improved model compared without leakage.
- [x] Feature ablations, held-out assessment, error analysis and importance evidence saved.
- [x] Dashboard displays historical demand, next-hour forecast maps and rankings from prepared hourly data.
- [x] Local raw-trip runner produces next-period forecasts, with restart and count-reconciliation evidence.
- [x] **Core Step 6 integration:** one replay run feeds completed observations and forecasts through the prediction API to the dashboard, using the same run identity and committed simulation clock.
- [x] **Integrated acceptance demonstration:** verified batch progress, forecast-before-observation timing, all 40 zone-hour counts, map/rankings, later observed outcomes and an actual server process restart across that complete path. See the [acceptance evidence](Step_6_Replay_API_Dashboard.md).
- [x] **Step 7A:** isolated benchmark command and reports verified; initial one-month preparation, two-hour replay and API profiles measured on documented hardware, with 476 protected files unchanged.
- [x] **Step 7B:** three/six/twelve-month preparation measured over three repetitions each; fixed training-only fitting costs recorded, disposable models match the frozen model and all 666 protected files remain unchanged.
- [x] **Step 7C:** source/preparation/split/feature/frozen-forecast workflow uses validated stage publications and safe reuse; actual interrupted and uninterrupted annual runs match all 45 Parquet outputs and 40 forecasts, with 1,410 protected files unchanged.
- [x] **Step 7D:** separate local Git checkout and venv with copied installed dependencies reproduce 45 Parquet files and 40 forecasts; all twelve API/dashboard HTTP checks pass, with 1,844 original files unchanged. Same host/OS/base interpreter; fresh package-install and different-host verification are not claimed.
- [x] **Step 7E local handoff:** final run/restoration instructions, four current architecture diagrams, numbered evidence and reproducibility appendix draft prepared; 148-file archive restored locally, twelve real HTTP checks and 40 forecast comparisons passed; all 1,844 earlier inventory files and 148 original archive sources unchanged.
- [x] Repository/artifact access audit performed: public `main` verified; older default branch and unpublished files identified; local archive verified, remote artifact/recording access not established.
- [ ] New code/documents published and assessor access to the exact asset archive verified.
- [ ] Final annual report, reflection, completed reproducibility appendix and final portal requirements satisfied.

The next work is **publication and final assessment delivery**, using the [final handoff package](../final-handoff/README.md) and its [remaining release checklist](../final-handoff/StreamCast_Access_and_Submission_Check.md#4-release-actions-remaining). The Step 7E implementation is prepared and locally verified; the overall final submission is not yet declared complete. Preserve existing forecasts and final assessment. Kafka remains optional; independent package installation, another host/OS, full-year event-replay throughput and recovery outside the declared Step 7C workflow remain unverified.

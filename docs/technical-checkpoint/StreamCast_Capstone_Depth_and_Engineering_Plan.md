# StreamCast Capstone Data and Engineering Assessment

Working discussion document | CS5998 | 30 November 2026

**Proposal review update — 2 December 2026:** Read the [proposal-aligned implementation roadmap](StreamCast_Proposal_Aligned_Implementation_Roadmap.md) for the next steps and acceptance checks. The original Milestone 1 proposal specifies approximately 12 months of data. Wider coverage is therefore a proposal alignment gap, rather than simply an optional enhancement; retaining Q1 alone would require an explicitly documented scope revision. Kafka, weather and deep learning remain optional. The roadmap refines the priorities below without changing the frozen checkpoint results.

## 1. Assessment

StreamCast has a credible dataset and working technical foundation for an applied capstone. Its strongest framing is an **end-to-end batch data engineering and analytics pipeline for hourly taxi pickup forecasting**. Time-series forecasting is the analytics component. The question is not whether the project has enough rows; it is whether the data, evaluation, engineering decisions and limitations are explained and tested convincingly.

The current evidence supports the technical checkpoint, but does not by itself guarantee final-capstone marks. Three months of one taxi service and 20 Manhattan zones provide a bounded prototype, not evidence of year-round or citywide performance. The student guide prioritises a complete, justified system over an ambitious incomplete one. Confirm any scope change against the approved project definition and course instructions.

## 2. Project definition

| Required choice in student guide | StreamCast |
| --- | --- |
| Problem | Forecast the number of observed taxi pickups in the next hour by zone. |
| Data | Public NYC TLC Yellow Taxi trip records, zone lookup and zone boundaries; historical time series and tabular/geographic data. |
| Techniques | Time-aware aggregation and feature engineering, naïve forecasting baselines and LightGBM regression with temporal and spatial features. |
| System | Local batch preparation and model evaluation, saved-model API, and dashboard with historical replay. |
| Primary category | End-to-end data engineering and analytics pipeline; also a time-series forecasting system. |

Observed pickups are a proxy for activity. The system does not observe unmet requests, measure driver supply, or prescribe repositioning. It is not currently a live streaming system and does not use Kafka.

## 3. Is the data sufficient?

| Question | Current evidence | Interpretation |
| --- | --- | --- |
| Is it real and relevant? | NYC TLC Yellow Taxi data, January–March 2025. | Appropriate public operational records for the stated pickup forecasting task. |
| Is there enough to build and compare methods? | 11,198,026 raw rows; 9,827,037 retained geographic Manhattan pickups; 6,375,525 pickups in the 20 selected zones. | Sufficient for the implemented Q1 experiment; raw row count alone does not establish generalisation. |
| What reaches the model? | 43,180 zone-hours; 39,820 eligible rows after 168-hour history warm-up. | Hourly aggregation means the number of independent time periods is much smaller than the raw trip count. |
| Is quality addressed? | Sources and coverage are checked, exclusions are reported, and raw files are preserved. Exclusions include geographic scope, not just bad data. | Strong foundation; report the source-month policy and overlapping exclusion reasons accurately. |
| Is evaluation time-aware? | Zones selected on training data; chronological validation and test; lagged features use only earlier observations. | Appropriate for the historical replay experiment. The existing test period has already been examined. |
| Is the sample representative? | One quarter, Yellow Taxi only, 20 training-selected Manhattan zones. | Cannot establish year-round performance, represent all taxi services or infer citywide unmet demand. |
| Can it support live forecasts? | Source files are monthly historical releases. Replay assumes prior-hour counts arrive on time. | Supports retrospective experiments; a live feed and its availability would need separate design and verification. |

The current frozen comparison gives spatial LightGBM test MAE 18.61 against 25.45 for the previous-week baseline, on the same 6,480 eligible test rows. The temporal LightGBM MAE is 18.71. The spatial advantage is small and should not be described as statistically significant without additional evidence. Details: [model experiments](supporting-documents/04_Model_Experiments.md), [data preparation](supporting-documents/02_Data_Preparation.md).

## 4. Current end-to-end architecture

`TLC files and geographic inputs → source checks → validated hourly counts → chronological splits and features → baseline and LightGBM experiments → saved model → FastAPI → historical replay dashboard`

Completed work includes coverage-aware zero filling, train-only zone selection, temporal and spatial lag features, validation selection, frozen evaluation, API readiness checks and a dashboard. The diagrams are in the [checkpoint report](StreamCast_Technical_Checkpoint_Guide.md). The API reads past observations rather than receiving a live event feed. Local data and models are excluded from Git, so a repository link alone does not prove that a new user can reproduce or run the demonstration.

## 5. Recommended engineering improvements

The following are **proposals**, not completed work. Start with items that strengthen evidence and reproducibility without changing the current experiment.

| Priority | Improvement | Why it matters | Concrete completion evidence |
| --- | --- | --- | --- |
| 1 | Reproduction and handoff | A working local machine is not proof of a repeatable setup. | Document exact inputs, checksums, versions, hardware, commands and expected outputs; perform and record a clean-environment run if local resources permit. Explain the existing freeze/code-identity guard and preserve the original freeze. |
| 2 | Error and failure analysis | An aggregate MAE hides zones and hours where the model fails. | Use existing saved per-zone, hour and peak slices to show strongest and weakest cases, high-demand errors and operational implications; investigate missing files, missing history and incompatible artifacts using documented behaviour. |
| 3 | Measure pipeline performance | Category 8 asks for a performance or scalability discussion. | On a stated machine, record input sizes, stage duration, peak memory where measurable, output sizes and API latency for a defined workload. Repeat runs and describe method and limits; do not call it scalable without evidence. Existing model fit times alone are not pipeline benchmarks. |
| 4 | Availability and data contracts | Reliable pipelines must distinguish valid zero demand from missing input. | Document source coverage, timestamp/zone validation, input/output schema, failure responses and recovery steps; demonstrate existing checks and add tests only for meaningful uncovered failure cases. |
| 5 | Feature comparison | Show whether features add value and justify modelling choices. | Design a calendar-only versus history comparison using identical eligible keys and chronological splits, in a separately named experiment. Temporal versus spatial is already available as an existing comparison. |
| 6 | Wider temporal coverage | Three months cannot demonstrate seasonal robustness; the original proposal targets approximately 12 months. | Follow the linked roadmap to expand official TLC coverage with provenance, DST handling and a new evaluation plan. Retaining Q1 alone needs an explicit scope revision. |

### Evaluation discipline for future experiments

The current test has already been observed. Do not tune against it and later describe it as untouched. Define new questions and a new time-ordered validation/test plan before running new experiments; use a genuinely later, previously uninspected period for a new final assessment if available. Keep the existing freeze and results intact. Compare methods on identical eligible zone-hours after warm-up, with training-only selection and preprocessing, and report any earlier test exposure.

### Optional system extensions

Container packaging, a workflow orchestrator, a database, distributed processing or Kafka could demonstrate specific engineering trade-offs, but none is automatically required by the student guide. Add one only if it solves a demonstrated problem and can be implemented, measured and defended. A Kafka replay of historical records would be **simulated streaming**, not a live taxi feed; it would need explicit event-time, ordering, duplicate, late-event and recovery policies. Do not add infrastructure merely to make the architecture look more complex.

## 6. Proposed next steps for discussion

1. Confirm the final project framing and compare the original approved scope with the Q1 implementation; identify any required academic clarification.
2. Inventory existing run artifacts and environment information, then write a reproducible handoff without modifying frozen evidence.
3. Produce an error-analysis narrative from already saved results and demonstrate pipeline failure handling.
4. Agree on a small benchmark protocol and run it on the available machine; record the actual measurements, not estimates.
5. Decide whether one additional feature experiment or more months of data adds enough value within the remaining time. Plan evaluation before accessing new test targets.

Before any external data download or dependency installation, the project rules require explaining the official source, destination and commands to the user. Existing local files and dependencies should be used first; preprocessing must not download missing inputs.

## 7. Submission and viva

The student guide lists preprocessing, EDA, a baseline and improved method, architecture, a code or system link, and a demo video of at most six minutes for the technical checkpoint. It says the GitHub repository should be public and contain meaningful commits; public access has not been verified here. Final submission includes a report of approximately 25–30 pages and a reproducibility checklist. The supplied guide contains an inconsistent final-milestone weighting (25% in one section and 50% in its assessment summary); confirm the authoritative weighting with the course materials.

Be ready to explain where records were excluded, why chronological splitting matters, how the H−1 cutoff prevents leakage, why pickups are not unmet demand, what the results mean, and why replay is not a live feed. The student must understand and justify the work and disclose tool use according to course rules.

## 8. Decisions to revisit

- [ ] Confirm category and approved scope.
- [ ] Decide which high-priority engineering improvements fit the schedule.
- [ ] Choose benchmark workloads and success criteria before measuring.
- [ ] Decide whether to acquire further months or retain Q1 as a clearly bounded study.
- [ ] Verify repository visibility, reproduction instructions and video access before submission.

Sources: supplied CS5998 Student Guide; local StreamCast checkpoint guide and numbered data, modelling and API handoff documents. Historical milestone handoffs describe their state at completion, not necessarily the current whole application.

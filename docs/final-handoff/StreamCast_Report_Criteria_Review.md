# StreamCast report review against the supplied criteria

23 December 2026. Reviewed version: `final-report/StreamCast_Final_Report_Kafka_Update.docx`, 30 rendered pages. This is a preparation note, separate from the submitted report. The report keeps a research and system narrative rather than using the rubric as its chapter structure.

The report addresses all eight supplied criteria. Coverage alone cannot establish an Excellent rating: the assessor must judge the work, evidence and explanation. No grade is predicted here. The new Kafka extension adds engineering evidence without changing the model experiment or its accuracy results.

| Supplied criterion | Weight | Where the report demonstrates it | What to emphasise when presenting |
| --- | ---: | --- | --- |
| Problem Execution & Technical Depth | 20 | Pages 4–5 define the target and scope. Pages 9, 12–16 explain chronological modelling, seventeen features, four baselines, seven variants, selection and error analysis. Pages 17–24 explain implementation and engineering checks. | Explain one design decision and its consequence: all historical inputs end before H, including neighbour counts. Boosted trees are an established method applied with a controlled experimental design. |
| End-to-End Pipeline / System Completeness | 15 | Pages 17–21 connect preparation/training to direct or Kafka replay, completed hourly observations, frozen-model inference, API and dashboard. Page 19 gives real-broker acceptance. | Trace one hour through the system. Distinguish broker receipt, inbox staging and publication to model history. Describe the running demo as historical replay. |
| Data Preparation & Engineering Quality | 10 | Pages 6–11 cover provenance, exclusions, coverage, New York/UTC handling, DST, training-only zone selection and EDA. Pages 18–19 describe sequence checks and completed-hour validation. | Missing coverage is unknown, not zero. Identical-valued trip rows remain valid. Duplicate message delivery is handled using stream/sequence identity. |
| Baseline, Improvements & Comparative Analysis | 15 | Pages 12–15 define all four baselines and seven feature variants and show validation and test comparisons on identical eligible keys. | The largest gain comes from temporal history. The combined variant wins validation narrowly. Spatial-only slightly wins test, so the original validation choice remains fixed. |
| Evaluation, Analysis & Interpretation | 15 | Pages 8, 14–16 report eligibility, MAE/RMSE/WAPE, top-five ranking, peak/hour/zone errors and feature importance. | Show the 42.05% MAE reduction with its comparator and population. Explain 11.60% omitted test hours. WAPE is an aggregate error ratio. Gain importance does not establish causation. |
| Reflection on Limitations, Trade-offs & Professional Judgment | 10 | Pages 25–26 discuss the model reversal, missingness policy, limits of pickups, local architecture, profiling and future experiments. Pages 28–30 retain unverified release items. | Explain a trade-off: conservative DST handling loses coverage but avoids inventing counts. One broker and a two-hour sample do not establish production resilience. |
| Reproducibility & Technical Transparency | 10 | Pages 13, 17, 22–24 and 28–30 describe seeds, configuration, source/model identities, benchmark conditions, workflow recovery, separate checkout and artifact handoff. | Separate local reproduction uses copied dependencies on the same host. Assessor access and an independent installation remain to be verified. |
| Report Quality, Communication & Professionalism | 5 | Cover/abstract, linked contents on page 3, nine numbered figures, native footnotes, references and appendices. Every page was visually checked after the Kafka update. | Replace cover placeholders. Keep distinctions between annual ML assessment, older engineering benchmarks and new Kafka acceptance clear. |

## Evidence checks performed for this review

The report's validation and final-test tables match the preceding report exactly. The selected model remains `spatial_holiday_trend`. Its final MAE is 19.4335, compared with 33.5347 for previous hour on the same 25,900 eligible zone-hours. Spatial-only MAE is 19.3699. The report discloses this reversal and the 170 excluded test clock hours.

Kafka evidence comes from the separate `kafka-acceptance-20261223-v2` run: 5,409 trips, twelve batches and two hour-end envelopes. Three prefix resends make seventeen broker records. All forty zone-hour counts and forty forecasts match the direct reference. Actual consumer interruption/resume and API restart passed. The targeted 65-test regression result is a recorded earlier run, not a new test execution during report review.

The report has 27 internal contents links, nine figures and 31 native footnotes. All thirty rendered pages were inspected. The source report and annual model result tables remain preserved. Presentation charts use the saved comparison values. No training, data processing or new accuracy evaluation was needed to prepare these materials.

## Remaining work before submission

1. Replace the mock student, institution and supervisor fields. Review the wording in your own voice and confirm that you can explain each main result.
2. Publish the intended report and code version. The report's access audit is explicitly dated 22 December and is not a current access guarantee.
3. Arrange and test assessor access to the separate data/model archive or supply the exact permitted reproduction route. The existing archive predates Kafka and does not package the complete new Kafka acceptance directory. Do not imply that the annual archive reproduces the Kafka experiment without its additional prerequisites and instructions.
4. Record the presentation and working pages, then check duration and link permissions. The five-minute timing is a rehearsal plan, not a measured recording.
5. Confirm the final-submission instructions on the course portal. The supplied screenshot describes grading dimensions, not every submission-format requirement.

## Improvements to keep separate from this submission claim

Additional chronological validation, uncertainty intervals and the proposed explicit peak-feature ablation would strengthen the ML evidence. Broker-failure testing, a bounded inbox/retention policy, multi-partition ordering and fresh cross-host installation would strengthen engineering assurance. These have not been completed and are already identified as limits or future work in the report. Adding them now would require a separate experiment; documentation cannot substitute for that evidence.

## Presentation use

Use seven main slides for the prepared explanation, followed by Kafka UI and the dashboard. Two backup slides contain an actual recorded Kafka UI view and short defence explanations. Keep backups outside the timed sequence unless a live screen fails. The matching script specifies screen actions and spoken narration without reading the rubric aloud.

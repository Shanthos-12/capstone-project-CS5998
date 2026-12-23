# StreamCast: final handoff

Prepared 22 December 2026; report and video updated 23 December 2026. Annual experiment: `year2025-ablation-v1`.

StreamCast forecasts observed taxi pickups for the next hour in 20 training-selected Manhattan zones. It includes an offline data/model pipeline, historical event replay, a prediction API and a dashboard. An optional local Kafka transport and read-only Kafka UI were verified on 23 December; see the updated report and evidence entries E19–E20. Pickups are a demand proxy; unmet requests and optimal driver repositioning are outside the measured scope.

## Contents and appendices

| No. | Document | Use |
| --- | --- | --- |
| Report | [Kafka-updated final report, Word document](final-report/StreamCast_Final_Report_Kafka_Update.docx) | Updated 23 December 2026. 30 pages with editable cover fields, linked contents, nine figures, Kafka architecture/UI evidence, unchanged annual model results and reproducibility appendix. Earlier report versions are preserved. |
| 1 | [Final run guide](StreamCast_Final_Run_Guide.md) | Start the preserved application, demonstrate replay, restore assets and repeat verification. |
| 2 | [Architecture](StreamCast_Final_Architecture.md) | Four current diagrams with printable SVG/PNG and editable Mermaid sources. |
| 3 | [Evidence index](StreamCast_Evidence_Index.md) | Find numbered evidence for data, models, pipeline behavior and engineering verification. |
| 4 | [Access and submission check](StreamCast_Access_and_Submission_Check.md) | Actual repository/artifact checks and remaining publication/submission work. |
| 5 | [Six-minute demo and presentation script](StreamCast_Six_Minute_Demo_and_Presentation_Script.md) | Dashboard and Kafka UI walkthrough followed by seven main slides, with timed narration, startup commands and defence answers. Two further slides are backups. Rehearse the recording duration. |
| 6 | [Report review against the supplied criteria](StreamCast_Report_Criteria_Review.md) | Preparation note mapping all eight grading areas to report pages, evidence and remaining submission work. Keep separate from the submitted report. |
| Appendix A | [Reproducibility checklist](Appendix_A_Reproducibility_Checklist.md) | Evidence-backed draft to include in the final report after the remaining items are resolved. |
| Appendix B | [Asset manifest](evidence/annual-assets.manifest.json) | Exact file identities and compatible code for the separate local asset archive. |
| Appendix C | [Access audit](evidence/access-audit.json) | Dated machine-readable access findings. |
| Appendix D | [Handoff verification](evidence/handoff-verification.json) | Checks performed for this delivery, separate from earlier recorded experiments. |

The evidence index links the original guides, saved comparisons, figures and benchmark/recovery/reproduction results. The earlier [technical checkpoint package](../technical-checkpoint/StreamCast_Technical_Checkpoint_Guide.md) is historical Q1 evidence; it has not been relabelled as the annual final report.

## Current readiness

The annual model, shared-clock replay and recorded engineering verification are implemented. The current [Google Docs report](https://docs.google.com/document/d/1RQ_L1Bg1vPQdfH-wuyeN5sRPaCJb_QpoWY1Ce7mSAdU/edit) was exported at 29 pages and includes the local Kafka extension and its test evidence. Before submission, replace cover placeholders, review the report, publish the intended files, provide an accessible asset-archive link and record the video. The run guide and access audit retain their dated Step 7E scope; the architecture now includes Kafka. Use the [Kafka UI guide](../technical-checkpoint/Kafka_UI_Demo.md) for transport inspection. The Word report linked above is an earlier snapshot; use the Google Doc for the latest layout.

The public [main branch](https://github.com/Shanthos-12/capstone-project-CS5998/tree/main) is the intended code line. At the 22 December audit, GitHub opened an older `code-only` default branch. The [access check](StreamCast_Access_and_Submission_Check.md) records what was actually public at that inspection; publication has not been reverified for this document update. A localhost dashboard URL is only usable on the machine running it.

No new model fitting, selection or held-out scoring was performed for Step 7E. Existing raw files, model weights and experiment results remain the reference.

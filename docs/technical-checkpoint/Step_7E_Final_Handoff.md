# Step 7E: final run and evidence handoff

Prepared and locally verified: 22 December 2026. **The documentation, asset-restoration tooling and access audit are implemented. Publication and final assessment deliverables remain open.** Existing model selection, test metrics and prior experiment outputs are preserved.

Start at the [final handoff index](../final-handoff/README.md). It links:

1. [Final run guide](../final-handoff/StreamCast_Final_Run_Guide.md), including ordinary serving, shared-clock replay, dependency/source setup, archive restoration and troubleshooting.
2. [Four current architecture diagrams](../final-handoff/StreamCast_Final_Architecture.md), supplied as PNG, vector SVG and Mermaid with a renderer.
3. [Numbered evidence index](../final-handoff/StreamCast_Evidence_Index.md), connecting annual data/EDA/models/application to benchmark, recovery and reproduction records.
4. [Dated access/submission audit](../final-handoff/StreamCast_Access_and_Submission_Check.md), with actual public-branch findings and the final course deliverables.
5. [Reproducibility appendix draft](../final-handoff/Appendix_A_Reproducibility_Checklist.md), with unresolved items explicitly open.

The standalone `streamcast.submission` module prepares/verifies a separate annual asset archive, refuses unsafe/corrupt/incompatible restoration, maps only frozen input path keys in a checked copy and serves the unchanged saved assessment against its original-freeze identity. No existing forecasting kernel, API or replay implementation was changed. The archive excludes environments/caches and stays in ignored `artifacts/handoff/`.

## Verification

- Twenty new synthetic archive/relocation tests passed. These are labelled fixtures, not evidence of taxi-model accuracy.
- The exact 148-file archive was verified and restored to another local directory. Its preserved annual model and unchanged saved assessment loaded successfully.
- Twelve owned loopback HTTP checks passed; all 40 forecasts over the two-hour sample matched the original predictor. This used the existing dependency environment, not a new host/install or a new browser walkthrough.
- The 1,844-file inventory recorded after Step 7D still matched, as did all 148 original archive sources. Earlier raw/model/result artifacts remain unchanged.

The [machine-readable verification record](../final-handoff/evidence/handoff-verification.json) carries execution details. The [asset manifest](../final-handoff/evidence/annual-assets.manifest.json) identifies every payload and compatible code file.

## Access findings and remaining release work

Anonymous access confirmed that GitHub is public. Its default branch remains the older `code-only`; use the explicit `main` link. The checked `main` contains replay/workflow code, but Step 7D and the final handoff were not published at inspection time. No archive download URL or recording access was verified. Drive discovery returned historical checkpoint documents/slides with `shared: false`; that owner-connected discovery does not establish assessor access.

Commit/push the reviewed files, distribute the exact archive through approved storage and recheck assessor access. Finalize the approximately 25–30-page annual report with limitations/trade-offs and its completed reproducibility appendix. The supplied guide's six-minute video limit belongs to the earlier technical checkpoint; check the final portal for any additional video requirement. These outstanding items prevent an overall final-submission-complete claim. Further model tuning and Kafka remain optional.

# Technical Checkpoint Submission Content Guide

Use this as a preparation checklist. Submit the separate summary as your readable evidence document. This guide is not an additional required university document.

## What belongs in the short summary

| Include | What to show | Why |
| --- | --- | --- |
| Project identity | Project title, student name/ID, module and checkpoint | Identifies the submission. Keep the student ID in the assessor-facing report; omit it from public repository copies if unnecessary. |
| Short purpose and current scope | Hourly observed pickups; Q1 2025; 20 Manhattan zones | Defines what the implemented project actually covers. |
| Data source and preparation | Official sources, record counts, scope/quality exclusions, hourly aggregation and brief validation explanation | Demonstrates completed preprocessing. Distinguish geographic exclusions from corrupt records. |
| Time-based evaluation | State that training precedes validation and testing; select zones on training data only | Shows the comparison respects forecasting chronology. Exact boundaries remain in the detailed supporting files. |
| EDA | The training calendar chart and zone-volume chart, with a short finding and caption for each | Demonstrates exploration using measured results. |
| Baseline and improved method | Name the three baselines and two LightGBM variants; show the test chart and comparison table | Provides the required method comparison. |
| Metric meaning | Explain MAE in pickups per zone-hour and say lower is better | Prevents confusing count error with percentage accuracy. |
| Architecture | Offline and serving diagrams, with one brief explanation each | Shows how inputs reach model output and the interface. |
| Working output | A readable dashboard screenshot with its target hour and example forecast | Connects the model to the user-facing system. Label counts as predictions. |
| Important limitations | Historical replay, monthly source availability, three-month/20-zone scope and pickup-as-demand proxy | Makes clear what has and has not been demonstrated. |
| Links | Accessible repository and recorded video of at most six minutes | Completes the listed submission evidence. Verify access separately. |
| Next steps | One short paragraph describing planned work | Gives context without presenting future work as completed. |

## What should stay in supporting files

Keep these available in the repository or reproducibility materials when appropriate. They do not need lengthy treatment in the short summary:

- Detailed hyperparameters, feature definitions and exact split boundaries.
- Dependency versions, source URLs/checksums and acquisition records.
- Full test descriptions, error logs and experiment metadata.
- Per-zone/hour error tables, feature importance and additional diagnostic charts.
- Setup commands and API endpoint details in the README.

The summary should be readable without opening every supporting file. Do not make it the only place where reproducibility details exist.

## What to leave out of the submission package or claims

| Leave out | Reason |
| --- | --- |
| Raw trip files, full processed datasets, environments, caches and large model files in Git | Project rules keep these outside Git. Supply source access instructions and provenance instead. |
| Tokens, passwords, `.env` files or credentials visible in screenshots | They are not assessment evidence. |
| Long code listings, every test log and repeated results | They obscure the required evidence; link the code and retain detailed logs locally as needed. |
| Implementation commit hashes on the report cover | Unnecessary for the simple summary; retain code identity in experiment metadata. |
| Claims of live forecasts, live ingestion or a Kafka pipeline | The implemented dashboard is historical replay. |
| Claims that forecasts measure unmet requests or optimise driver positioning | Observed pickup records do not support those conclusions. |
| Claims that spatial LightGBM is statistically significantly better | The observed advantage is small and significance has not been established. |
| Claims that more data guarantees a better model | This must be tested in a separately identified experiment. |
| Explanations that rain, events or commuting caused particular errors without evidence | Describe measured patterns without inventing causes. |
| Citywide or annual generalisation claims | The current experiment covers selected Manhattan zones and one quarter. |
| A localhost URL as the assessor-accessible public system link | Localhost works only on the machine running the app. Provide the repository URL unless a hosted system has been verified. |
| An unfinished video-link placeholder in the final submitted report | Replace it with the actual accessible recording link. |

## Image files to keep with the Markdown summary

Keep this folder structure when sharing the Markdown, otherwise its figures will not display:

```text
StreamCast_Technical_Checkpoint_Summary.md
assets/
  training-calendar.png
  training-zone-volumes.png
  test-comparison.png
  offline-pipeline.png
  inference-pipeline.png
  dashboard-demo.png
```

The Word and Google Docs editions embed their images and can be shared independently of this assets folder. Do not treat all documents in the wider checkpoint folder as mandatory uploads.

## Before submission

- Replace the video placeholder and confirm the final recording is no longer than six minutes.
- Check that the report, video and GitHub links can be opened by the assessor. The supplied student guide requests a public repository and meaningful commits.
- Verify the current report changes have been committed and pushed if they are meant to be visible in GitHub.
- Check charts, tables, captions and screenshot dates against the saved experiment.
- Distinguish previously recorded tests from a new verification run.
- Follow any additional format and upload-field instructions in the university submission portal. The supplied checklist does not explicitly mandate a separate Word report.

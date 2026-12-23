# Kafka experiment: local acceptance results

23 December 2026. This extends the preserved direct replay with an optional Kafka transport. It does not replace the annual forecasting study or its final results.

| Check | Recorded result |
| --- | --- |
| Broker/client | Apache Kafka 4.4.0, confluent-kafka 2.16.2 |
| Isolation | Compose project `streamcast-kafka-experiment`; separate volume, topic and artifact directory |
| Sample | 1 December 2025, [12:00, 14:00) UTC; twenty selected zones |
| Raw trip events | 5,409; hourly totals 2,230 and 3,179 |
| Logical transport envelopes | 14: twelve event batches and two explicit hour-completion markers |
| Kafka records consumed | 17, including three producer-prefix resends |
| Counts | All forty zone-hour counts exactly match offline/reference counts |
| Forecasts | All forty zone-hour forecasts exactly match the preserved direct replay |
| Incomplete hour | API advance refuses publication with `kafka_hour_pending` |
| Consumer recovery | Actual consumer process SIGKILL after three persisted envelopes; resumed successfully |
| Producer retry | New producer instance resends the prefix; no additional trip counting |
| API clock | Predictions stay fixed within an hour, apart from response revision metadata |
| API restart | Actual process restart restores an identical completed snapshot |
| Input preservation | Every input hash checked by the acceptance helper matches its original identity |
| Regression subset | 65 passed in 46.55 seconds: Kafka, direct trip replay, submission and reproduction tests |
| Compose | Configuration validation passed; no image pulls during startup |

Full local evidence: `artifacts/year2025-ablation-v1/kafka-replay/kafka-acceptance-20261223-v2/acceptance.json`. The directory also contains inbox/replay SQLite state, the replay report, initial/completed API snapshots and owned-process logs. These are ignored experiment outputs, not downloadable repository assets.

The comparator is the preserved `artifacts/year2025-ablation-v1/trip-replay/step6-integrated-v2/report.json`. Input identities, stream contract, reference hash and check results appear in the acceptance record. No new model fitting, selection or accuracy evaluation occurred.

The first acceptance directory/topic, ending in `v1`, is retained. It stopped because a verification assertion compared changing `replay_revision` response metadata as if it were prediction content. The helper was corrected to exclude only that metadata field for within-hour prediction comparisons. The fresh `v2` run passed; the original replay, API and feature kernels were not changed.

This is a two-hour, single-node, single-partition historical replay acceptance. It demonstrates decoupled transport, durable inbox progress and local recovery. It does not establish distributed exactly-once processing, broker-loss tolerance, arbitrary late-event correction, throughput at annual scale or a live taxi feed. Inbox storage has not been bounded with a cleanup policy. Dashboard HTML and geometry were checked through actual HTTP; no new visual browser acceptance was performed.

The helper stops its own test API/consumer processes after verification. The isolated broker remains running. To inspect the completed run, use the module's `serve` action with the same config, interval, run name and topic; see [setup and commands](Kafka_Experiment.md).

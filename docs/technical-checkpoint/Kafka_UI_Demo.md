# Inspect StreamCast messages with a local Kafka UI

23 December 2026. Kafbat UI is an optional, read-only companion to the existing Kafka experiment. It does not replace StreamCast's forecasting dashboard or run its producer/consumer. **Verified locally:** health UP, cluster ONLINE/read-only, topic/message browsing and an expanded hour-completion payload. The UI is running on localhost port 8085.

## Setup

Official source: <https://github.com/kafbat/kafka-ui/pkgs/container/kafka-ui>. Destination: Docker's local image store. Run the download explicitly; Compose startup below refuses to pull automatically.

```bash
docker pull ghcr.io/kafbat/kafka-ui:v1.5.0
cd /home/shanthosh/Learning/streamcast
docker compose -f infra/kafka/compose.yaml --profile ui up -d --pull never
```

Open <http://127.0.0.1:8085>. The cluster name is **StreamCast-local**. The UI port is bound only to localhost. Cluster read-only mode prevents normal UI write operations; this is not Kafka broker ACL enforcement. Dynamic cluster configuration is disabled. The normal service configuration does not enable the UI profile unless explicitly requested.

The broker retains its existing named volume and host listener at `localhost:9092`. A second listener at `kafka:29092` is advertised inside the Compose network so the UI can discover the broker. Using `localhost:9092` from the UI container would point back to the UI itself. The first startup after this configuration change recreates the broker container while retaining its volume; start it between experiment runs. Producer, consumer, model and API code are unchanged.

Do not run `down -v`, delete topics, reset offsets or send manual messages into an acceptance topic. To stop only the UI:

```bash
docker compose -f infra/kafka/compose.yaml --profile ui stop kafka-ui
```

## What to show in the presentation

1. Open **StreamCast-local → Topics** and choose `streamcast-acceptance-20261223-v2`.
2. Show partition 0. Explain that one partition preserves the replay order in this local experiment.
3. Open **Messages**. Select the earliest/from-beginning position (offset 0 on partition 0), string decoding and search/start consumption. Exact labels depend on the UI version. Reading these records does not rewind StreamCast's consumer.
4. Expand a JSON value. A `batch` envelope contains `stream`, `seq`, `hour`, `kind` and `rows`. Each row contains the source-local pickup timestamp, physical row position and zone ID. The stream contract records the underlying source identities.
5. Find an `hour_end` envelope. Its `count` and digest establish that the complete ordered set for that hour arrived. StreamCast still reconciles the resulting zone counts against the offline reference before publishing.
6. Explain why the topic contains **17 Kafka records**, but only **14 logical envelopes** carrying **5,409 trip events**: the recovery test resent three envelopes, and the inbox recognised their sequence identities without counting trips again. Message count is not trip count.
7. Switch to the StreamCast dashboard to show the forecast, simulation clock and published outcome. Kafka UI shows transport; StreamCast shows forecasting. Do not claim that viewing historical retained messages constitutes a new live acceptance test.

Consumer-group views may show committed offsets even when the test consumer has exited. StreamCast uses manual partition assignment, so an inactive group is not by itself a failure. The durable SQLite inbox is the authoritative restart offset, and the consumer only commits Kafka progress after the inbox transaction succeeds.

Suggested narration: “This is the Kafka transport behind StreamCast. Here are the actual published batches and completion messages. The recovery test deliberately resent three batches. StreamCast processed 5,409 trips once, and its forty zone-hour counts and forecasts matched the direct pipeline. I will now switch to the forecasting dashboard to show the user-facing result.”

## Troubleshooting

- Browser cannot connect: check `docker compose -f infra/kafka/compose.yaml --profile ui ps` and `logs --tail 50 kafka-ui`.
- UI opens but cluster is offline: check the internal listener and broker startup logs. The UI must use `kafka:29092`; host Python clients continue using `localhost:9092`.
- Messages appear empty: choose partition 0 and the beginning/earliest offset rather than waiting for new messages at the end.
- Port 8085 is occupied: change only the host side of the UI mapping, then open that port.
- UI pull fails: resolve registry DNS/proxy access; do not reset Kafka volumes to fix a network download problem.

Configuration reference: <https://ui.docs.kafbat.io/configuration/configuration-file>. Evidence for the underlying Kafka pipeline: [acceptance results](Kafka_Experiment_Results.md).

## Verification record

The user supplied `ghcr.io/kafbat/kafka-ui:v1.5.0`; local image ID `sha256:7cda86a33344160309fdb65146332e4da65db81a945614f2fe32e210803f6fd1`. Startup used `--pull never`. The broker container was recreated with its existing volume and the additional internal listener; existing acceptance topics remained available.

Actual browser checks showed partition 0, seventeen messages, disabled Produce Message and a decoded `hour_end` value with count 3,179, UTC hour `2025-12-01T13:00:00+00:00` and sequence 13. A separate host-client readback, without committing offsets, confirmed all seventeen retained message payloads match their sequence fingerprints in the original acceptance inbox. This also checks the original host listener after restart. No new trip production, training or accuracy assessment was performed.

Local evidence: `artifacts/kafka-ui-20261223/ui-verification.json`, `messages.png` and `hour-completion.png`. The message page initially used **Newest**, which still displayed all seventeen retained records because they fit within the page limit; earliest/beginning remains useful for larger topics. Read-only status and disabled controls were checked; attempted destructive writes were not used as a test.

## Combined dashboard views (23 December 2026)

The attached replay dashboard now also enables Historical demand and Final evaluation. Next-hour forecast continues to use the committed replay clock. Historical demand reads annual observations through `/annual/history` with an independent cutoff; saved final evaluation reads existing results. Browsing either view does not advance replay or retrain/reselect the model. The existing `/history` endpoint remains bounded by the replay clock for forecast context. Annual exploration bounds are retained separately in `/model` metadata.

### Combined replay verification

The new topic `streamcast-combined-20261223-v2` had not been created; broker automatic topic creation is disabled. Creating it with one partition and replication factor one allowed the existing deterministic producer/consumer to finish. Run `kafka-combined-20261223-v2` completed with 5,409 events, 12 batches, two reconciled hours, zero pending events and all 40 forecasts exactly matching the preserved direct replay reference. Browser checks confirmed all three tabs on port 8770, a 72-hour historical chart, saved evaluation table/chart and completed replay map. Annual API calls left the replay snapshot unchanged. Evidence: ignored run directory `combined-verification.json` and `dashboard-complete.png`. The acceptance helper now checks topic existence before preparing a run.

## Repository screenshots

![Kafka UI retained messages](../final-handoff/assets/kafka-ui-messages.png)

![Decoded hour-completion envelope](../final-handoff/assets/kafka-ui-hour-completion.png)

[Recorded UI verification](../final-handoff/assets/kafka-ui-ui-verification.json). These screenshots show the recovery acceptance topic, not the later combined-dashboard run.

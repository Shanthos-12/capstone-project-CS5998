# Optional Kafka experiment

23 December 2026. **The two-hour real-broker local acceptance passed.** Kafka 4.4.0 and Python client 2.16.2 were supplied through user-run installation. Earlier DNS/TLS download problems were resolved. Existing report metrics and core implementation remain unchanged. See [measured acceptance results](Kafka_Experiment_Results.md).

An optional [read-only Kafka UI](Kafka_UI_Demo.md) now exposes topics and retained payloads at <http://127.0.0.1:8085>. Its container uses the added internal listener; host clients retain `localhost:9092`. All seventeen acceptance records were checked against the original inbox after that broker restart.

## Scope

`src/streamcast/kafka_replay.py` adds a separate module entry point. Deterministic historical event batches travel through a dedicated single-partition topic into a persistent SQLite inbox. Envelopes identify stream, sequence and UTC hour. Explicit completion records verify count and ordered payload digest. Unknown/incomplete hours never become zeros. Source SHA plus physical row position identifies replay deliveries; equal-valued trips remain separate.

SQLite commits inbox payload and progress before the consumer commits Kafka offsets. On restart, SQLite's next offset is authoritative; matching redelivery is harmless and changed payloads, offset gaps, missing sequences and late hours fail closed. This is local idempotent processing over at-least-once delivery, not distributed exactly-once processing. One partition preserves ordering; multi-partition watermarks and arbitrary late-arrival correction are outside this experiment.

`KafkaReplay` reads only sealed inbox hours, then reuses the existing transactional replay, offline count reconciliation and frozen-model forecasting. Broker receipt/staging may run ahead of the simulation; staged future observations cannot enter model history. Completed replay publications alone advance the forecasting clock. No original replay/model/API/feature module has been edited. Outputs use `artifacts/year2025-ablation-v1/kafka-replay/<run-name>/`.

## Explicit user-run setup

Official broker source: <https://kafka.apache.org/quickstart.html>, image `apache/kafka:4.4.0` in Docker's image store. Client: <https://pypi.org/project/confluent-kafka/>, pinned to 2.16.2 in the project's existing `.venv`. No automatic downloads or installation.

```bash
cd /home/shanthosh/Learning/streamcast
docker pull apache/kafka:4.4.0
.venv/bin/python -m pip install -r requirements-kafka.txt
docker compose -f infra/kafka/compose.yaml up -d --pull never
docker compose -f infra/kafka/compose.yaml exec kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 --create --topic streamcast-kafka-demo-v1 \
  --partitions 1 --replication-factor 1
```

The compose file explicitly names its project `streamcast-kafka-experiment`, binds only localhost and uses its own persistent named volume. An initial default-project collision was corrected with user authorization: the previous Kafka service was stopped, its volume retained, and ZooKeeper left untouched. It is a single-node local broker, without production security or fault-tolerance claims. Do not delete volumes to troubleshoot DNS. Use a dedicated new topic/run for a new stream identity; do not reuse an old topic after changing code, source, model or configuration. Do not mix different streams on the topic.

All module actions require the same arguments:

```bash
.venv/bin/python -m streamcast.kafka_replay prepare \
  --config configs/year2025-ablation-v1.toml \
  --start 2025-12-01T12:00:00Z --end 2025-12-01T14:00:00Z \
  --run-name kafka-demo-v1 --topic streamcast-kafka-demo-v1
```

Run `consume` in a second terminal and `produce` in a third by substituting only the action in that command. Producer restart deterministically resends the source prefix; the inbox checks sequence fingerprints. `serve` with the same arguments starts the experimental dashboard on port 8768, using the existing replay-service injection hook. The browser's batch advance reads completed inbox hours. While an hour is incomplete, advancing returns an explicit pending error. Alternatively use `advance` to finish available replay work from the CLI. Serving requires the prepared run. Missing broker/client never falls back to the direct source reader.

## Verification and remaining scope

Synthetic tests are in `tests/test_kafka_replay.py`: restart/redelivery, raw-vs-inbox forecast parity, identical-valued trips, covered zero hours, incomplete hours, bad ordering/zone/time/kind, missing offsets and changed redelivery. These are synthetic evidence, not Kafka network tests.

The real acceptance helper starts owned API/consumer processes, kills the consumer after three persisted envelopes, restarts it, resends a producer prefix, advances the API clock through both hours, compares with the preserved Step 6 reference and restarts the API. It requires a caller-created **fresh** topic and run name, verified local artifacts and a free port. It never pulls images, installs dependencies, fits a model or rescores test accuracy.

```bash
.venv/bin/python -m streamcast.kafka_verification \
  --run-name my-new-kafka-acceptance --topic my-new-kafka-acceptance
```

The passing run used `kafka-acceptance-20261223-v2` and topic `streamcast-acceptance-20261223-v2`. It checked all forty counts and forecasts, actual consumer SIGKILL/resume, producer-prefix resend, incomplete-hour refusal and actual API restart. Receipt/staging can lead the simulation; this does not claim a forecast was generated before every broker receipt. The forecast uses only prior committed replay observations.

Broker outage, retention/recreation, cross-host transport, bounded inbox storage, delivery failure and exhaustive crash points around offset commits remain unverified. The acceptance fetches the dashboard and geometry through real HTTP; no new browser automation or visual screenshot acceptance was performed. No new training or final-test scoring is part of this experiment.

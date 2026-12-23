# StreamCast invigilator quick start

This guide starts the completed local Kafka replay and combined dashboard used in the demonstration. It does not train a model. Run commands from the repository root.

## What must be available first

Git contains the code and instructions, but not the annual raw/prepared data, frozen model, saved test assessment or Kafka replay checkpoint. The existing 148-file annual asset archive is about 1.08 GiB and must be supplied separately; its recorded SHA-256 is `2be5fa0b346182740f9b51810d59d75c2572bb0583a68c8abd48f6cd40f8f9bf`. The complete Kafka demo run is also outside Git and is not included in that older annual archive. Arrange access to the current replay checkpoint and matching local Kafka topic/broker state, or prepare a fresh demo run from the supplied annual assets using the Kafka experiment instructions. Do not expect a Git clone alone to start the dashboard.

The reference demo uses Python 3.12 with the project virtual environment and Docker Compose. Setup for a separate checkout, including archived asset restoration, is in the [full run guide](StreamCast_Final_Run_Guide.md). Kafka source and client setup are described in the [Kafka experiment guide](../technical-checkpoint/Kafka_Experiment.md).

If Docker does not already have the images, retrieve them from their official registries and store them in the local Docker image cache:

```bash
docker pull apache/kafka:4.4.0
docker pull ghcr.io/kafbat/kafka-ui:v1.5.0
```

The Python Kafka client is pinned in `requirements-kafka.txt`; install it into the project environment if absent:

```bash
.venv/bin/python -m pip install -r requirements-kafka.txt
```

## Start the services

Start the local broker and read-only Kafka UI. `--pull never` reuses the images already present on the machine.

```bash
docker compose -f infra/kafka/compose.yaml --profile ui up -d --pull never
```

In a terminal from the repository root, start the preserved completed replay:

```bash
.venv/bin/python -m streamcast.kafka_replay serve \
  --config configs/year2025-ablation-v1.toml \
  --start 2025-12-01T12:00:00Z \
  --end 2025-12-01T14:00:00Z \
  --run-name kafka-combined-20261223-v2 \
  --topic streamcast-combined-20261223-v2 \
  --port 8770
```

Keep this terminal running. In another terminal, check readiness:

```bash
curl --fail http://127.0.0.1:8770/ready
```

Open the two local interfaces:

- Dashboard: <http://127.0.0.1:8770/dashboard>
- Kafka UI: <http://127.0.0.1:8085>

The Kafka UI cluster is `StreamCast-local`; open topic `streamcast-combined-20261223-v2`. The dashboard replay is complete and its batch-advance control is disabled by design. Its three tabs are Next-hour forecast, Historical demand and Final evaluation. Historical demand and saved evaluation do not advance the Kafka replay clock.

## Demonstration facts

The completed run processed 5,409 trip events in 12 batches across two hours. It reconciled 40 zone-hour counts against the offline reference, matched all 40 saved forecasts, and ended with zero pending events. Forecasts use the frozen annual model. No model training occurs when starting the demo.

The forecast displayed is for 2025-12-01 13:00–14:00 UTC, with latest observation hour 12:00 UTC. For Clinton East, the completed hour had about 105.41 predicted pickups and 118 recorded pickups. These are recorded pickups, a proxy for served demand.

The combined replay checkpoint and screenshot are local artifacts under `artifacts/year2025-ablation-v1/kafka-replay/kafka-combined-20261223-v2/`. They are not Git-tracked. To run on another machine, supply matching project assets and replay state or create a fresh isolated Kafka topic/run according to the Kafka experiment guide.

## If a page does not load

- Check `/ready` first. A non-200 result means the API did not load the model or attached replay successfully.
- If the dashboard port is occupied, use another free port in the `serve` command and open that port’s `/dashboard` URL.
- If Kafka UI shows no topic, confirm the `streamcast-kafka-experiment` broker is running and the matching topic exists. Broker automatic topic creation is disabled.
- Do not delete Docker volumes or overwrite replay state to troubleshoot. Preserve the existing completed run and investigate the startup log.

To stop the API, press Ctrl+C in the terminal that runs it. The Docker containers can remain running for follow-up questions; stop only the project’s Compose services when finished:

```bash
docker compose -f infra/kafka/compose.yaml --profile ui stop
```

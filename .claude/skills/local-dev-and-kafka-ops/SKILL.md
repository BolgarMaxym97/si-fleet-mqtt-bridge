---
name: local-dev-and-kafka-ops
description: Use when running the bridge/emulator locally, wiring a new MQTT or Kafka client, or troubleshooting "connection refused" / wrong bootstrap-servers / nothing arriving in Kafka. Covers the dual Kafka listener trap (kafka:9092 vs localhost:29092), the two dev modes, make targets, and topic/partition setup.
---

# Local dev & Kafka ops

## The dual-listener rule (the #1 trap)

Kafka advertises **two** listeners. Connect to the right one or you get connection
errors / hangs:

| Where your code runs | Kafka | MQTT |
|---|---|---|
| **Inside a compose container** (bridge, emulator services) | `kafka:9092` | `mosquitto:1883` |
| **On the host** (host-side dev) | `localhost:29092` | `localhost:1883` |

`.env.example` already points host dev at `localhost:29092` / `localhost:1883`. **Mirror
this when adding any new client** — the in-network name won't resolve from the host, and
`localhost:29092` won't resolve from inside a container.

## Two dev modes

**A. Everything in Docker** (closest to prod):
```bash
make up      # build + start mosquitto, kafka, kafka-ui, bridge, emulator, prometheus, grafana
make logs    # tail bridge + emulator
make down
```

**B. Infra in Docker, code on host** (fast iteration — edit, re-run, no rebuild):
```bash
docker compose up -d mosquitto kafka kafka-ui
cp .env.example .env        # already targets localhost:29092 + localhost:1883
make dev-sync               # uv sync
make dev-bridge             # terminal 1
make dev-emulator           # terminal 2
```

## make target reference

| Target | Does |
|---|---|
| `up` / `down` | build+start / stop everything |
| `logs` | tail bridge + emulator |
| `topics` | create `vehicle.pings` (6 partitions) + `vehicle.pings.dlq` (1) |
| `consume` / `consume-dlq` | console-consume the main / dead-letter topic (prints keys) |
| `metrics` | curl bridge `/metrics`, filter `mqtt_` / `bridge_` |
| `dev-sync` / `dev-bridge` / `dev-emulator` | host-side: uv sync / run bridge / run emulator |
| `test` | `uv run pytest -q` |

## Topics & ordering

`make topics` creates `vehicle.pings` with **6 partitions**. Combined with Kafka
**key = `vehicle_id`** (set in the pipeline), every vehicle's pings hash to one partition
→ per-vehicle ordering holds while still parallelising across vehicles. Don't drop the
key — see [[extending-the-pipeline]]. DLQ is 1 partition (order doesn't matter there).

Note: `make topics` runs `kafka-topics.sh --bootstrap-server localhost:9092` **inside the
kafka container** (`docker compose exec kafka ...`), so `localhost:9092` is correct *there* —
that's the container's own loopback, not your host.

## Troubleshooting

| Symptom | Check |
|---|---|
| `connection refused` / `NoBrokersAvailable` from host | Using `localhost:29092`? (not `kafka:9092`) |
| Same error from inside a container | Using `kafka:9092`? (not `localhost:29092`) |
| Nothing in `vehicle.pings` | `make logs` (bridge connected? subscribed?) + `make consume-dlq` (landing in DLQ instead?) |
| `/metrics` empty / 404 | `make metrics`; is `METRICS_PORT` 9100 and the bridge up? |
| Grafana panel blank | metric exists? see [[adding-an-observability-metric]] |

## Verification

`make up` → `make topics` → `make consume` shows keyed pings within seconds; `make metrics`
shows climbing `mqtt_messages_received_total` / `bridge_messages_produced_total`.

# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## What this is

Python async service: ingests vehicle geo telemetry over **MQTT**, validates it,
and produces it to a **Kafka** topic (`vehicle.pings`), with a companion
**emulator** that simulates a fleet of MQTT senders. Stack: `aiomqtt` + `aiokafka`
on a single asyncio event loop; pydantic v2 for the payload contract;
prometheus-client + structlog for observability. Python >= 3.11, managed with `uv`.

## Commands

```bash
# Everything in Docker
make up            # build + start mosquitto, kafka, kafka-ui, bridge, emulator, prometheus, grafana
make down
make logs          # tail bridge + emulator
make topics        # create vehicle.pings (6 partitions) + vehicle.pings.dlq
make consume       # console-consume vehicle.pings
make consume-dlq   # console-consume the dead-letter topic
make metrics       # curl bridge /metrics, filter mqtt_/bridge_

# Host-side dev (infra in Docker, code on host)
docker compose up -d mosquitto kafka kafka-ui
cp .env.example .env   # points at localhost:1883 + localhost:29092
make dev-sync          # uv sync
make dev-bridge        # uv run python -m fleet_bridge
make dev-emulator      # uv run python -m emulator

# Tests
make test                              # uv run pytest -q
uv run pytest tests/test_models.py     # single file
uv run pytest -k roundtrip             # single test by name
```

Both apps run as modules from the repo root (`python -m fleet_bridge`,
`python -m emulator`) — `pyproject.toml` sets `package = false`, so there is no
installable package; the repo root must be on `sys.path` (it is, when run from root).

## Architecture

Pipeline (one event loop, see `fleet_bridge/bridge.py::run`):

```
MQTT subscribe_loop ──► asyncio.Queue(maxsize) ──► N produce_loop workers ──► Kafka
       │ validate (Ping.from_bytes)                                            (key=vehicle_id)
       └ invalid / vehicle_id mismatch ──► DLQ topic
```

Load-bearing design decisions (preserve these when editing):

- **Bounded `asyncio.Queue` IS the backpressure.** `bridge.py::_handle` does
  `await queue.put(...)`; when Kafka slows the queue fills, `put` blocks, the
  subscriber stops reading, and the broker buffers QoS1. The system slows down,
  it does not drop. Do not swap to `put_nowait` / unbounded queue.
- **Kafka key = `vehicle_id`** on every record → per-vehicle ordering on the
  partitioned topic. Don't drop the key.
- **Idempotent producer** (`producer.py`: `enable_idempotence=True` + `acks=all`)
  stops producer-side dupes. QoS1 still allows end-to-end dupes — dedup is the
  *downstream consumer's* job (Redis SET NX), NOT the bridge's.
- **Validation at the boundary**: `models.py::Ping` (pydantic) is the single shared
  contract used by BOTH emulator and bridge. It's the seam you'd later replace with
  Avro/Protobuf behind a Schema Registry. Change it in one place.
- **DLQ**: malformed payloads or topic-vs-payload `vehicle_id` mismatch go to
  `kafka_dlq_topic` via `_dead_letter`.
- **Graceful shutdown** (`run`): on SIGINT/SIGTERM → cancel subscriber → `queue.join()`
  drains in-flight → cancel workers → `sink.stop()` flushes producer. No data lost
  on deploy. Keep this drain order.

MQTT topic shape: `fleet/{tenant}/{vehicle_id}/telemetry` — built by
`models.py::telemetry_topic`, parsed by `vehicle_id_from_topic`.

## Configuration

All config is env-driven via `fleet_bridge/config.py` (pydantic-settings `Settings`,
reads `.env`). Field name maps to UPPER_SNAKE env var (`mqtt_host` ← `MQTT_HOST`).
The same `Settings` class is shared by bridge and emulator (emulator uses the
`emu_*` fields). See `.env.example` for the full list.

**Dual Kafka listener gotcha** (the #1 Kafka-in-Docker trap, configured correctly):
in-container clients use `kafka:9092` (PLAINTEXT listener); host-side dev uses
`localhost:29092` (EXTERNAL listener). `.env.example` already points host dev at
`29092`. Mirror this if you add new clients.

## Layout

- `fleet_bridge/` — bridge: `bridge.py` (pipeline), `producer.py` (KafkaSink),
  `models.py` (Ping + topic helpers), `config.py`, `metrics.py`, `logging_setup.py`
- `emulator/` — virtual fleet; reuses `fleet_bridge.config` and `fleet_bridge.models`
- `tests/` — pytest, `asyncio_mode = "auto"`
- `docker/` — mosquitto, prometheus, grafana (datasource + dashboard auto-provisioned)

## Conventions

- Async-first: new I/O goes through asyncio; don't introduce blocking calls in the loops.
- Metrics: add counters/gauges in `metrics.py` (names prefixed `mqtt_` / `bridge_`),
  increment at the relevant pipeline step.
- Logging: structlog JSON via `get_logger()`; log as `log.event("name", key=val)`.

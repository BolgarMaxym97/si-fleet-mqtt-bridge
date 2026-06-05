# Fleet MQTT -> Kafka Bridge (+ emulator)

A Python service that ingests vehicle geo telemetry over **MQTT** and produces it
to a **Kafka** topic, plus an **emulator** that simulates a fleet of MQTT senders.

Async stack: `aiomqtt` + `aiokafka` on one event loop. Payload contract is a
shared pydantic model. Produces to `vehicle.pings` — the same topic the Laravel
consumer scaffold reads, so this can sit in front of it.

```
emulator ──MQTT(QoS1)──► Mosquitto ──► bridge ──Kafka(key=vehicle_id)──► vehicle.pings
                                          │ validate (pydantic)
                                          │ bounded queue = backpressure
                                          └ malformed ──► vehicle.pings.dlq
   bridge /metrics ──► Prometheus (scrape) ──► Grafana dashboard
```

## Pipeline design (the parts that matter)
- **Bounded `asyncio.Queue` = backpressure.** When Kafka slows, the queue fills,
  the subscriber stops reading, and the broker buffers QoS1 — we slow down, not drop.
- **Key = `vehicle_id`** on every Kafka record, so per-vehicle ordering holds on
  the partitioned topic.
- **Idempotent producer** (`acks=all` + `enable_idempotence`) avoids producer-side
  dupes. QoS1 still means end-to-end dupes are possible, so the *downstream
  consumer* dedupes — not the bridge.
- **Validation at the boundary**; malformed payloads or topic/payload vehicle
  mismatches go to a dead-letter topic.
- **Graceful shutdown**: on SIGTERM, stop intake -> drain the queue -> flush the
  producer. No data lost on deploy.

## Run everything in Docker
```bash
make up          # build images, start mosquitto + kafka + kafka-ui + bridge + emulator + prometheus + grafana
make topics      # vehicle.pings (6 partitions) + vehicle.pings.dlq
make logs        # watch the bridge + emulator
make consume     # see pings arriving in Kafka
make metrics     # mqtt_* and bridge_* counters
```

| Service | URL | Notes |
|---|---|---|
| Kafka UI | http://localhost:8080 | browse topics, partitions, messages |
| Bridge metrics | http://localhost:9100/metrics | raw Prometheus exposition |
| Prometheus | http://localhost:9090 | scrapes `bridge:9100` every 5s |
| Grafana | http://localhost:3000 | login `admin` / `admin` (override via env) |

## Observability (Prometheus + Grafana)
Both ship in the compose file and need no manual setup — datasource and dashboard
are **auto-provisioned**.
- **Prometheus** scrapes the bridge's `/metrics` endpoint (`bridge:9100`,
  `scrape_interval: 5s`) — config at `docker/prometheus/prometheus.yml`.
- **Grafana** boots with the Prometheus datasource pre-wired and the
  **Fleet MQTT Bridge** dashboard loaded (message rate, produced/s, drop ratio,
  internal queue depth, Kafka produce errors). Provisioning lives under
  `docker/grafana/provisioning/`; the dashboard JSON is
  `docker/grafana/dashboards/fleet-bridge.json`.
- Change the admin credentials by setting `GF_ADMIN_USER` / `GF_ADMIN_PASSWORD`
  in `.env` before `make up` (defaults `admin` / `admin`).

## Develop on the host (faster iteration), infra in Docker
Run only the infra in containers; run your code on your machine against the
published ports.
```bash
docker compose up -d mosquitto kafka kafka-ui
cp .env.example .env          # points at localhost:1883 and localhost:29092
make dev-sync                 # uv sync
make dev-emulator             # terminal 1
make dev-bridge               # terminal 2
make test                     # pytest
```
The `.env` uses `localhost:29092` (Kafka's EXTERNAL listener) and `localhost:1883`.
In-container services use `kafka:9092` / `mosquitto:1883`. That dual-listener
split is the #1 Kafka-in-Docker gotcha — it's set up correctly in the compose.

## Known rough edges (authored without network; not booted here)
1. **`aiomqtt` / `aiokafka` API drift.** `client.messages`, `client.subscribe`,
   `client.publish`, and `enable_idempotence` are correct for current major
   versions; if your installed version differs, adjust `bridge.py` / `producer.py`.
2. If `enable_idempotence=True` errors on your aiokafka version, drop it
   (`acks="all"` alone still gives durable writes).
3. One shared MQTT client publishes all emulated vehicles — fine for dozens/low
   hundreds. For thousands, shard across multiple clients/processes.

## Stretch exercises (the senior signals)
- Make the bridge fall behind (sleep in the produce path, crank `EMU_RATE_HZ`)
  and watch `bridge_queue_depth` climb. Discuss backpressure vs drop.
- Send malformed payloads and confirm they land in `vehicle.pings.dlq`.
- Run two bridge replicas with an MQTT5 **shared subscription** and show the load
  splits without duplicate consumption.
- Add a retry-with-backoff + DLQ-after-N-failures policy to `produce_loop`.

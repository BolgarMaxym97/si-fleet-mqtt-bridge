---
name: adding-an-observability-metric
description: Use when adding or changing a Prometheus metric in the bridge — a new Counter/Gauge, instrumenting a pipeline step, tracking a rate or depth, or surfacing it on the Grafana dashboard. Covers the full 3-file path (metrics.py → bridge.py → dashboard JSON), incl. the easy-to-miss hand-written Grafana panel.
---

# Adding an observability metric

## Overview

A new metric is a **3-file change**. Skipping the Grafana step is the usual miss — the
dashboard JSON is hand-written and auto-provisioned, so a panel only appears if you add
it. Prometheus needs **no** change (it scrapes `bridge:9100` already).

## Step 1 — declare it in `fleet_bridge/metrics.py`

Module-level global, `prometheus_client` `Counter` or `Gauge`. Naming rules:
- `mqtt_*` → ingress / MQTT-side facts (e.g. `mqtt_messages_received_total`).
- `bridge_*` → pipeline / Kafka-side facts (e.g. `bridge_messages_produced_total`).
- `Counter` (monotonic, suffix `_total`) for counts; `Gauge` for a current level.

```python
dropped = Counter("bridge_messages_dropped_total", "Messages dropped after max retries")
```

## Step 2 — increment at the matching pipeline step in `fleet_bridge/bridge.py`

`Counter.inc()` / `Gauge.set(...)` exactly where the event happens — mirror the existing
sites: `metrics.received.inc()` (on receipt), `metrics.produced.inc()` (after ack),
`metrics.invalid.inc()` (in `_dead_letter`), `metrics.produce_errors.inc()` (on error),
`metrics.queue_depth.set(queue.qsize())` (after enqueue/dequeue). See [[extending-the-pipeline]]
— every new branch should increment something.

## Step 3 — Prometheus: nothing to do

`docker/prometheus/prometheus.yml` already scrapes `bridge:9100` every 5s. Confirm the
series is exposed: `make metrics` (greps `^(mqtt_|bridge_)`).

## Step 4 — add a Grafana panel in `docker/grafana/dashboards/fleet-bridge.json`

Copy an existing object from the `panels` array and edit:
- `id` → next unused integer (current max is 5).
- `gridPos` → place below existing panels; bottom row ends at `y: 17`, so start `y: 17`.
- `datasource` → keep `{"type": "prometheus", "uid": "prometheus"}` (must match the provisioned uid).
- `targets[].expr` → the PromQL:
  - **Counter** → wrap in a rate: `rate(bridge_messages_dropped_total[1m])`.
  - **Gauge** → query raw: `bridge_queue_depth`.
- `type`: `timeseries` for trends, `stat` for a single number; set `fieldConfig.defaults.unit`
  (`ops` for rates, `short`/`percentunit` otherwise).

```json
{
  "id": 6,
  "type": "timeseries",
  "title": "Dropped (msg/s)",
  "gridPos": { "h": 8, "w": 12, "x": 0, "y": 17 },
  "datasource": { "type": "prometheus", "uid": "prometheus" },
  "fieldConfig": { "defaults": { "unit": "ops", "custom": { "drawStyle": "line", "fillOpacity": 10 } }, "overrides": [] },
  "targets": [ { "refId": "A", "expr": "rate(bridge_messages_dropped_total[1m])", "legendFormat": "dropped" } ]
}
```

## Common mistakes

- Forgetting Step 4 → metric exists in `/metrics` but never shows in Grafana.
- Querying a `Counter` raw (ever-climbing line) instead of `rate(...[1m])`.
- Duplicate `id` or wrong datasource `uid` → panel silently fails to render.
- Re-declaring the same metric name in two places → `prometheus_client` raises at import.

## Verification

1. `make metrics` → new series listed.
2. `make up` (Grafana auto-loads the dashboard from the JSON; no manual import) → open
   http://localhost:3000, panel renders with data.
3. Validate the JSON before `make up`: `python -m json.tool docker/grafana/dashboards/fleet-bridge.json >/dev/null`.

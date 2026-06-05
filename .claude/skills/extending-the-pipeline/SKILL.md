---
name: extending-the-pipeline
description: Use when editing fleet_bridge/bridge.py or producer.py — adding a pipeline stage, a new produce/subscribe step, a transform, a retry/backoff policy, batching, rate limiting, a new worker, or changing the asyncio.Queue. Guards the 5 load-bearing invariants that are invisible until broken.
---

# Extending the bridge pipeline

## Overview

The pipeline is `subscribe_loop → asyncio.Queue(maxsize) → N produce_loop workers → Kafka`
(`fleet_bridge/bridge.py::run`). It carries **5 invariants that don't fail loudly** —
a naive edit silently turns "slow down under load" into "drop data" or "lose ordering".
Preserve all 5 on every edit.

## The 5 invariants (do not break)

1. **The bounded queue IS the backpressure.** `_handle` does `await queue.put(...)`.
   When Kafka slows, the queue fills, `put` blocks, the subscriber stops reading, the
   broker buffers QoS1. System slows, never drops.
   → **Never** switch to `put_nowait`, an unbounded `Queue()`, or "drop oldest". Keep `maxsize`.
2. **Kafka key = `vehicle_id`** on every record (`sink.send(..., key=ping.vehicle_id.encode())`)
   → per-vehicle ordering on the partitioned topic. **Never** drop or change the key.
3. **Idempotent producer** stays: `producer.py` `enable_idempotence=True` + `acks="all"`.
   Stops producer-side dupes. Don't remove for "speed".
4. **Dedup is the downstream consumer's job, not the bridge's.** QoS1 → end-to-end dupes
   are expected. Do **not** add a dedup cache in the bridge.
5. **Graceful drain order** in `run` (see below). Don't reorder.

## Where to add a new step

- **Per-message validation / enrichment / filtering** → in `_handle`, in the existing
  order: validate (`Ping.from_bytes`) → consistency (`vehicle_id_from_topic` match) →
  your step → `await queue.put(...)`. Reject bad input via `_dead_letter`, don't drop silently.
- **Per-produce logic (retry, transform-before-send, batching)** → in `produce_loop`,
  after `await queue.get()` and before/around `sink.send(...)`. Keep `queue.task_done()`
  in a `finally` — skipping it hangs `queue.join()` on shutdown.
- **No blocking calls in either loop.** All I/O goes through `asyncio`. A blocking call
  stalls the whole event loop.

## Graceful shutdown — keep this order (`run`)

```
stop.set() → sub.cancel() (stop intake) → await queue.join() (drain in-flight)
           → workers.cancel() → await sink.stop() (flush + close producer)
```
Reordering loses in-flight data on deploy. New tasks you spawn must be cancelled and
awaited here too.

## Checklist for any pipeline edit

- [ ] Every new branch increments a metric — see [[adding-an-observability-metric]].
- [ ] Failures go to DLQ via `_dead_letter(sink, settings, topic, raw, reason)`, not dropped.
- [ ] `await queue.put` (blocking) preserved; `maxsize` intact.
- [ ] Kafka `key` preserved; idempotence + `acks=all` intact.
- [ ] `queue.task_done()` in `finally`; new tasks wired into shutdown drain.
- [ ] No blocking calls added to the loops.

## Reference: retry-with-backoff in produce_loop (example pattern)

```python
async def produce_loop(queue, sink, settings):
    while True:
        key, value = await queue.get()
        try:
            for attempt in range(settings.producer_max_retries):
                try:
                    await sink.send(settings.kafka_topic, key=key, value=value)
                    metrics.produced.inc()
                    break
                except Exception as e:  # noqa: BLE001
                    if attempt + 1 == settings.producer_max_retries:
                        await _dead_letter(sink, settings, key.decode(), value, f"produce_failed:{e}")
                    else:
                        await asyncio.sleep(2 ** attempt)  # backoff; non-blocking
        finally:
            queue.task_done()
            metrics.queue_depth.set(queue.qsize())
```

## Verification

1. `make test` (unit). Add a test in `tests/` for new validation/transform logic.
2. `make up` then `make consume` — pings still land in `vehicle.pings` with keys.
3. Force backpressure: add a `await asyncio.sleep(...)` in the produce path or crank
   `EMU_RATE_HZ`, then `make metrics` / Grafana — `bridge_queue_depth` should **climb**,
   not drop messages.
4. Send a malformed payload → confirm it lands in `vehicle.pings.dlq` (`make consume-dlq`).
5. `Ctrl-C` the bridge under load → logs show drain (`shutdown_signal_received` → `stopped`),
   no lost in-flight records.

See [[local-dev-and-kafka-ops]] for the make targets and Kafka listener setup.

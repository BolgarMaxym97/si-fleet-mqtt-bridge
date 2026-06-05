import asyncio
import contextlib
import signal

import aiomqtt

from . import metrics
from .config import Settings
from .logging_setup import get_logger
from .models import Ping, vehicle_id_from_topic
from .producer import KafkaSink

log = get_logger()


async def _dead_letter(sink: KafkaSink, settings: Settings, topic: str, raw: bytes, reason: str) -> None:
    metrics.invalid.inc()
    try:
        await sink.send(settings.kafka_dlq_topic, key=topic.encode(), value=raw)
    except Exception:  # noqa: BLE001
        metrics.produce_errors.inc()
    log.warning("dead_letter", topic=topic, reason=reason)


async def _handle(message, queue: asyncio.Queue, sink: KafkaSink, settings: Settings) -> None:
    topic = str(message.topic)
    raw = bytes(message.payload) if message.payload is not None else b""

    # 1) validate the payload at the boundary
    try:
        ping = Ping.from_bytes(raw)
    except Exception as e:  # noqa: BLE001
        await _dead_letter(sink, settings, topic, raw, f"invalid_payload:{e}")
        return

    # 2) consistency: the vehicle in the topic must match the payload
    tid = vehicle_id_from_topic(topic)
    if tid is not None and tid != ping.vehicle_id:
        await _dead_letter(sink, settings, topic, raw, "vehicle_id_mismatch")
        return

    # 3) enqueue. await put() BLOCKS when the queue is full -> the subscriber
    #    stops reading -> the broker buffers QoS1 messages. That is our
    #    backpressure policy: slow down rather than drop.
    await queue.put((ping.vehicle_id.encode(), ping.to_bytes()))
    metrics.queue_depth.set(queue.qsize())


async def subscribe_loop(settings: Settings, queue: asyncio.Queue, sink: KafkaSink, stop: asyncio.Event) -> None:
    while not stop.is_set():
        try:
            async with aiomqtt.Client(hostname=settings.mqtt_host, port=settings.mqtt_port) as client:
                await client.subscribe(settings.mqtt_topic_filter, qos=settings.mqtt_qos)
                log.info("mqtt_subscribed", filter=settings.mqtt_topic_filter)
                async for message in client.messages:
                    metrics.received.inc()
                    await _handle(message, queue, sink, settings)
        except aiomqtt.MqttError as e:
            log.warning("mqtt_disconnected_retrying", error=str(e))
            await asyncio.sleep(2)


async def produce_loop(queue: asyncio.Queue, sink: KafkaSink, settings: Settings) -> None:
    while True:
        key, value = await queue.get()
        try:
            await sink.send(settings.kafka_topic, key=key, value=value)
            metrics.produced.inc()
        except Exception as e:  # noqa: BLE001
            # Naive policy: log + count and move on. A real system would retry
            # with backoff, then dead-letter after N attempts.
            metrics.produce_errors.inc()
            log.error("produce_failed", error=str(e))
        finally:
            queue.task_done()
            metrics.queue_depth.set(queue.qsize())


async def run(settings: Settings) -> None:
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        with contextlib.suppress(NotImplementedError):
            loop.add_signal_handler(sig, stop.set)

    sink = KafkaSink(settings.kafka_bootstrap)
    await sink.start()
    log.info("kafka_started", bootstrap=settings.kafka_bootstrap, topic=settings.kafka_topic)

    queue: asyncio.Queue = asyncio.Queue(maxsize=settings.queue_maxsize)
    sub = asyncio.create_task(subscribe_loop(settings, queue, sink, stop))
    workers = [
        asyncio.create_task(produce_loop(queue, sink, settings))
        for _ in range(settings.producer_workers)
    ]

    await stop.wait()
    log.info("shutdown_signal_received")

    # Graceful drain: stop intake, finish in-flight, flush producer.
    sub.cancel()
    with contextlib.suppress(asyncio.CancelledError):
        await sub
    await queue.join()                      # wait for every queued item to be produced
    for w in workers:
        w.cancel()
    await asyncio.gather(*workers, return_exceptions=True)
    await sink.stop()                       # flush + close
    log.info("stopped")

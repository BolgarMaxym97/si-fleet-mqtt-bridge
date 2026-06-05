from aiokafka import AIOKafkaProducer


class KafkaSink:
    """Thin async wrapper around aiokafka's producer.

    enable_idempotence + acks=all => no producer-side duplicates on retry and
    durable writes. Combined with at-least-once MQTT (QoS1), duplicates can still
    arrive end-to-end, so the DOWNSTREAM consumer must dedupe. We do not dedupe here.
    """

    def __init__(self, bootstrap: str) -> None:
        self._producer = AIOKafkaProducer(
            bootstrap_servers=bootstrap,
            enable_idempotence=True,
            acks="all",
            linger_ms=20,          # small batching window for throughput
            compression_type="gzip",
        )

    async def start(self) -> None:
        await self._producer.start()

    async def stop(self) -> None:
        # stop() flushes buffered records before closing.
        await self._producer.stop()

    async def send(self, topic: str, key: bytes, value: bytes) -> None:
        # send_and_wait blocks until the broker acks => we know it's durable.
        await self._producer.send_and_wait(topic, value=value, key=key)

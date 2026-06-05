from prometheus_client import Counter, Gauge, start_http_server

received = Counter("mqtt_messages_received_total", "MQTT messages received")
produced = Counter("bridge_messages_produced_total", "Messages produced to Kafka")
invalid = Counter("bridge_messages_invalid_total", "Messages rejected / dead-lettered")
produce_errors = Counter("bridge_produce_errors_total", "Kafka produce errors")
queue_depth = Gauge("bridge_queue_depth", "Internal bounded-queue depth")


def serve_metrics(port: int) -> None:
    # prometheus_client runs its own background HTTP thread; safe alongside asyncio.
    start_http_server(port)

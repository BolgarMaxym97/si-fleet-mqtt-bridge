from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """All configuration via env / .env. Field name MQTT_HOST <- mqtt_host, etc."""

    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    # --- MQTT ---
    mqtt_host: str = "localhost"
    mqtt_port: int = 1883
    mqtt_qos: int = 1
    mqtt_topic_filter: str = "fleet/+/+/telemetry"

    # --- Kafka ---
    kafka_bootstrap: str = "localhost:29092"
    kafka_topic: str = "vehicle.pings"
    kafka_dlq_topic: str = "vehicle.pings.dlq"

    # --- Bridge pipeline ---
    queue_maxsize: int = 10_000
    producer_workers: int = 4
    metrics_port: int = 9100
    log_level: str = "INFO"

    # --- Emulator ---
    emu_vehicles: int = 50
    emu_rate_hz: float = 1.0
    emu_tenant: str = "kyiv"
    emu_duration: int = 0  # seconds; 0 = run until killed
    emu_center_lat: float = 50.45
    emu_center_lng: float = 30.52

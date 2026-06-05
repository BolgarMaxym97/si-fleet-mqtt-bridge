from __future__ import annotations

from pydantic import BaseModel, Field


class Ping(BaseModel):
    """The shared payload contract. Used by BOTH the emulator and the bridge.

    Lock this first: it is the seam everything depends on and the thing you'd
    later swap for an Avro/Protobuf schema behind a Schema Registry.
    """

    vehicle_id: str = Field(max_length=64)
    lat: float = Field(ge=-90, le=90)
    lng: float = Field(ge=-180, le=180)
    ts: int = Field(ge=0)  # unix epoch millis, device event-time
    speed: float | None = Field(default=None, ge=0)

    def to_bytes(self) -> bytes:
        return self.model_dump_json().encode()

    @classmethod
    def from_bytes(cls, raw: bytes) -> "Ping":
        return cls.model_validate_json(raw)


def telemetry_topic(tenant: str, vehicle_id: str) -> str:
    return f"fleet/{tenant}/{vehicle_id}/telemetry"


def vehicle_id_from_topic(topic: str) -> str | None:
    """Parse vehicle_id out of fleet/{tenant}/{vehicle_id}/telemetry."""
    parts = topic.split("/")
    if len(parts) == 4 and parts[0] == "fleet" and parts[3] == "telemetry":
        return parts[2]
    return None

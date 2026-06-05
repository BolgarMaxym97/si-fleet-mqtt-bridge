import pytest
from pydantic import ValidationError

from fleet_bridge.models import Ping, telemetry_topic, vehicle_id_from_topic


def test_roundtrip_bytes():
    p = Ping(vehicle_id="veh-1", lat=50.45, lng=30.52, ts=1_700_000_000_000, speed=12.3)
    assert Ping.from_bytes(p.to_bytes()) == p


def test_rejects_out_of_range_lat():
    with pytest.raises(ValidationError):
        Ping(vehicle_id="veh-1", lat=999, lng=0, ts=1)


def test_topic_parse_roundtrip():
    t = telemetry_topic("kyiv", "veh-7")
    assert t == "fleet/kyiv/veh-7/telemetry"
    assert vehicle_id_from_topic(t) == "veh-7"


def test_topic_parse_rejects_bad_shape():
    assert vehicle_id_from_topic("fleet/kyiv/veh-7") is None

import asyncio
import contextlib
import random
import signal
import time

import aiomqtt

from fleet_bridge.config import Settings
from fleet_bridge.logging_setup import configure_logging, get_logger
from fleet_bridge.models import Ping, telemetry_topic

log = get_logger()


async def drive(client: aiomqtt.Client, settings: Settings, idx: int, stop: asyncio.Event) -> None:
    """One virtual vehicle: random-walk near the configured center, publish at rate."""
    vid = f"veh-{idx}"
    lat = settings.emu_center_lat + random.uniform(-0.05, 0.05)
    lng = settings.emu_center_lng + random.uniform(-0.05, 0.05)
    interval = 1.0 / settings.emu_rate_hz

    while not stop.is_set():
        lat += random.uniform(-0.001, 0.001)
        lng += random.uniform(-0.001, 0.001)
        ping = Ping(
            vehicle_id=vid,
            lat=round(lat, 6),
            lng=round(lng, 6),
            ts=int(time.time() * 1000),
            speed=round(random.uniform(0, 90), 1),
        )
        topic = telemetry_topic(settings.emu_tenant, vid)
        with contextlib.suppress(aiomqtt.MqttError):
            await client.publish(topic, payload=ping.to_bytes(), qos=settings.mqtt_qos)
        # small jitter so all vehicles don't publish on the exact same tick
        await asyncio.sleep(interval + random.uniform(0, interval * 0.1))


async def run(settings: Settings) -> None:
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        with contextlib.suppress(NotImplementedError):
            loop.add_signal_handler(sig, stop.set)

    async with aiomqtt.Client(hostname=settings.mqtt_host, port=settings.mqtt_port) as client:
        log.info("emulator_connected", vehicles=settings.emu_vehicles, rate_hz=settings.emu_rate_hz)
        tasks = [asyncio.create_task(drive(client, settings, i, stop)) for i in range(settings.emu_vehicles)]

        if settings.emu_duration > 0:
            with contextlib.suppress(asyncio.TimeoutError):
                await asyncio.wait_for(stop.wait(), timeout=settings.emu_duration)
            stop.set()
        else:
            await stop.wait()

        for t in tasks:
            t.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)

    log.info("emulator_stopped")


def main() -> None:
    settings = Settings()
    configure_logging(settings.log_level)
    asyncio.run(run(settings))


if __name__ == "__main__":
    main()

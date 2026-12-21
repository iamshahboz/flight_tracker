"""Feeds the hub from the flights.positions topic.

The API process reads the topic with NO consumer group and starts at the newest message:
every API instance needs every message, and a live map has no use for history, so there
are no offsets to manage."""
import asyncio
import contextlib
import json
import logging
from collections.abc import Callable

from skywatch.live.hub import LiveHub

log = logging.getLogger("skywatch.live")


def decode_position(value: bytes | None) -> dict | None:
    """Reduce a positions message to what a map needs. Returns None for anything unusable."""
    try:
        position = json.loads(value or b"")["position"]
        altitude = position.get("geo_altitude_m")
        if altitude is None:
            altitude = position.get("baro_altitude_m")
        return {
            "icao24": position["icao24"],
            "callsign": position.get("callsign"),
            "latitude": float(position["latitude"]),
            "longitude": float(position["longitude"]),
            "altitude_m": altitude,
            "heading_deg": position.get("heading_deg"),
            "velocity_ms": position.get("velocity_ms"),
            "on_ground": bool(position.get("on_ground")),
            "time": position["time"],
        }
    except (ValueError, KeyError, TypeError):
        return None


async def run_forever(
    hub: LiveHub,
    make_consumer: Callable[[], object],
    backoff_s: float = 5.0,
    sleep=asyncio.sleep,
) -> None:
    """Keep the hub fed. If Kafka is down or drops, wait and reconnect; the web app itself
    keeps working either way (the map just shows no live movement meanwhile)."""
    while True:
        consumer = make_consumer()
        try:
            await consumer.start()
            log.info("live listener connected")
            async for message in consumer:
                event = decode_position(message.value)
                if event is not None:
                    hub.publish(event)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            log.warning("live listener lost its connection (%s); retrying", type(exc).__name__)
        finally:
            with contextlib.suppress(Exception):
                await consumer.stop()
        await sleep(backoff_s)


def kafka_consumer_factory(bootstrap_servers: str, topic: str) -> Callable[[], object]:
    from aiokafka import AIOKafkaConsumer

    def make() -> AIOKafkaConsumer:
        return AIOKafkaConsumer(
            topic,
            bootstrap_servers=bootstrap_servers,
            group_id=None,
            auto_offset_reset="latest",
            enable_auto_commit=False,
        )

    return make
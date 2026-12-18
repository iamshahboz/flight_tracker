"""Publishing raw aircraft states to the Kafka-compatible log.

One message per aircraft, keyed by icao24: every update for a plane lands in the same
partition, so its updates stay in order for the consumers downstream."""
import asyncio
import json
from datetime import UTC, datetime
from typing import Protocol

from aiokafka import AIOKafkaProducer

from skywatch.opensky.client import StatesResult
from skywatch.opensky.models import StateVector

SCHEMA_VERSION = 1


class PublishError(Exception):
    """Messages could not be delivered to the broker."""


class StatesPublisher(Protocol):
    async def publish(self, region: str, result: StatesResult) -> int: ...


def build_envelope(
    region: str, result: StatesResult, state: StateVector, fetched_at: datetime
) -> dict:
    return {
        "schema_version": SCHEMA_VERSION,
        "region": region,
        "fetched_at": fetched_at.isoformat(),
        "api_time": result.api_time.isoformat() if result.api_time else None,
        "state": state.model_dump(mode="json"),
    }


class RawPublisher:
    def __init__(self, producer: AIOKafkaProducer, topic: str) -> None:
        self._producer = producer
        self._topic = topic

    async def publish(self, region: str, result: StatesResult) -> int:
        """Send every state in the result and wait for the broker to acknowledge them all."""
        if not result.states:
            return 0
        fetched_at = datetime.now(UTC)
        try:
            acknowledgements = []
            for state in result.states:
                envelope = build_envelope(region, result, state, fetched_at)
                acknowledgements.append(
                    await self._producer.send(
                        self._topic,
                        value=json.dumps(envelope).encode(),
                        key=state.icao24.encode(),
                    )
                )
            outcomes = await asyncio.gather(*acknowledgements, return_exceptions=True)
        except Exception as exc:
            raise PublishError(f"could not send to {self._topic}: {type(exc).__name__}") from exc

        failures = [o for o in outcomes if isinstance(o, BaseException)]
        if failures:
            raise PublishError(
                f"{len(failures)} of {len(outcomes)} messages failed: {type(failures[0]).__name__}"
            )
        return len(outcomes)


def create_producer(bootstrap_servers: str) -> AIOKafkaProducer:
    """Idempotent producer that waits for full acknowledgement: no losses, no broker-side dupes."""
    return AIOKafkaProducer(
        bootstrap_servers=bootstrap_servers,
        acks="all",
        enable_idempotence=True,
        linger_ms=20,  # tiny delay so one poll's messages travel in a few batches
        compression_type="gzip",
    )
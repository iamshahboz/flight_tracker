"""Step 6: flights.positions -> TimescaleDB.

Each batch becomes one database transaction (history rows + live-picture upserts), and
offsets are committed only after it succeeds. Redelivered messages are harmless: history
ignores a repeated (icao24, time) and the live row only moves forward in time."""
import asyncio
import json
import logging
from dataclasses import dataclass
from typing import Protocol

from pydantic import ValidationError

from skywatch.opensky.models import StateVector
from skywatch.storage.batch import BatchPlan, plan_batch
from skywatch.streaming.consumer import RawRecord, run

log = logging.getLogger("skywatch.writer")


class Store(Protocol):
    async def write(self, plan: BatchPlan) -> int: ...


@dataclass
class WriterStats:
    consumed: int = 0
    inserted: int = 0
    already_stored: int = 0
    unreadable: int = 0


def parse_position(record: RawRecord) -> StateVector | None:
    """The normalizer already validated this; a failure here means a bug or foreign data."""
    try:
        envelope = json.loads(record.value or b"")
        return StateVector.model_validate(envelope["position"])
    except (ValueError, KeyError, TypeError, ValidationError):
        return None


class Writer:
    def __init__(self, store: Store) -> None:
        self._store = store
        self.stats = WriterStats()

    async def process_batch(self, records: list[RawRecord]) -> None:
        states: list[StateVector] = []
        unreadable = 0
        for record in records:
            state = parse_position(record)
            if state is None:
                unreadable += 1
                log.warning(
                    "skipping unreadable message at %s[%d]@%d",
                    record.topic, record.partition, record.offset,
                )
            else:
                states.append(state)

        inserted = await self._store.write(plan_batch(states))  # raises -> batch is retried

        self.stats.consumed += len(records)
        self.stats.inserted += inserted
        self.stats.already_stored += len(states) - inserted
        self.stats.unreadable += unreadable


async def main() -> None:
    from aiokafka import AIOKafkaConsumer

    from skywatch.config import settings
    from skywatch.db import SessionLocal, engine
    from skywatch.storage.store import PostgresStore
    from skywatch.streaming.topics import ensure_topics

    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s"
    )
    await ensure_topics(
        settings.kafka_bootstrap_servers,
        {settings.kafka_positions_topic: settings.kafka_positions_partitions},
    )
    consumer = AIOKafkaConsumer(
        settings.kafka_positions_topic,
        bootstrap_servers=settings.kafka_bootstrap_servers,
        group_id=settings.writer_group,
        enable_auto_commit=False,
        auto_offset_reset="earliest",
    )
    await consumer.start()
    log.info("writer started: %s -> database", settings.kafka_positions_topic)
    writer = Writer(PostgresStore(SessionLocal))
    try:
        await run(
            consumer,
            writer,
            settings.writer_batch_size,
            report=lambda: (
                f"consumed={writer.stats.consumed} inserted={writer.stats.inserted} "
                f"already_stored={writer.stats.already_stored} "
                f"unreadable={writer.stats.unreadable}"
            ),
        )
    finally:
        await consumer.stop()
        await engine.dispose()
        log.info("writer stopped")


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
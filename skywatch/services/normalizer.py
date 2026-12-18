"""Step 5: turn raw messages into clean, unique positions.

flights.raw  ->  validate + clean + deduplicate  ->  flights.positions
                         |
                         +-- anything unusable   ->  flights.dlq (with the reason)

Delivery is at-least-once: offsets are committed only after the outputs are acknowledged,
and a message is remembered as "seen" only after its output is safely written. A crash can
therefore cause a duplicate downstream (the storage writer ignores those by primary key),
but never a lost message."""
import asyncio
import base64
import json
import logging
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from typing import Protocol

from pydantic import ValidationError

from skywatch.opensky.models import StateVector
from skywatch.streaming.producer import SCHEMA_VERSION

log = logging.getLogger("skywatch.normalizer")

MAX_FUTURE = timedelta(seconds=60)  # tolerate small clock differences
MAX_AGE = timedelta(minutes=10)  # a position this old is not "live"
MAX_SPEED_MS = 450.0  # ~Mach 1.3; nothing in civil traffic is faster
MIN_ALTITUDE_M = -500.0
MAX_ALTITUDE_M = 25_000.0


@dataclass(frozen=True)
class RawRecord:
    """The bits of a Kafka record we need, decoupled from the client library."""

    topic: str
    partition: int
    offset: int
    key: bytes | None
    value: bytes | None


@dataclass(frozen=True)
class Accepted:
    region: str
    fetched_at: datetime
    position: StateVector


@dataclass(frozen=True)
class Rejected:
    reason: str
    detail: str


def _reject(reason: str, detail: str = "") -> Rejected:
    return Rejected(reason, detail)


def normalize(record: RawRecord) -> Accepted | Rejected:
    """Validate one raw message and clean it. Pure function: no I/O, easy to test."""
    if record.value is None:
        return _reject("empty_message")
    try:
        envelope = json.loads(record.value)
    except (ValueError, UnicodeDecodeError) as exc:
        return _reject("invalid_json", str(exc)[:200])
    if not isinstance(envelope, dict):
        return _reject("bad_envelope", "top level is not an object")
    if envelope.get("schema_version") != SCHEMA_VERSION:
        return _reject("unsupported_schema", f"schema_version={envelope.get('schema_version')!r}")

    region = envelope.get("region")
    if not isinstance(region, str) or not region:
        return _reject("bad_envelope", "missing region")
    try:
        fetched_at = datetime.fromisoformat(envelope["fetched_at"])
    except (KeyError, TypeError, ValueError):
        return _reject("bad_envelope", "missing or invalid fetched_at")
    if fetched_at.tzinfo is None:
        return _reject("bad_envelope", "fetched_at has no timezone")

    try:
        position = StateVector.model_validate(envelope.get("state"))
    except ValidationError as exc:
        return _reject("invalid_state", f"{exc.error_count()} validation error(s)")

    if record.key is not None and record.key.decode(errors="replace") != position.icao24:
        return _reject("key_mismatch", f"key={record.key!r} icao24={position.icao24}")
    if position.time - fetched_at > MAX_FUTURE:
        return _reject("future_timestamp", position.time.isoformat())
    if fetched_at - position.time > MAX_AGE:
        return _reject("too_old", position.time.isoformat())
    if position.velocity_ms is not None and not 0 <= position.velocity_ms <= MAX_SPEED_MS:
        return _reject("implausible_speed", f"{position.velocity_ms} m/s")
    for altitude in (position.baro_altitude_m, position.geo_altitude_m):
        if altitude is not None and not MIN_ALTITUDE_M <= altitude <= MAX_ALTITUDE_M:
            return _reject("implausible_altitude", f"{altitude} m")

    return Accepted(region, fetched_at, _clean(position))


def _clean(position: StateVector) -> StateVector:
    callsign = position.callsign.strip().upper() if position.callsign else None
    heading = position.heading_deg
    if heading is not None:
        heading = heading % 360.0
    return position.model_copy(update={"callsign": callsign or None, "heading_deg": heading})


def dedupe_key(position: StateVector) -> str:
    """One aircraft at one reported moment is one fact."""
    return f"skywatch:seen:{position.icao24}:{int(position.time.timestamp())}"


def positions_message(accepted: Accepted) -> bytes:
    return json.dumps(
        {
            "schema_version": SCHEMA_VERSION,
            "region": accepted.region,
            "fetched_at": accepted.fetched_at.isoformat(),
            "position": accepted.position.model_dump(mode="json"),
        }
    ).encode()


def dlq_message(record: RawRecord, rejected: Rejected, failed_at: datetime) -> bytes:
    """Keep the original bytes (base64: they may not be valid text) and where they came from."""
    original = base64.b64encode(record.value or b"").decode()
    return json.dumps(
        {
            "reason": rejected.reason,
            "detail": rejected.detail,
            "failed_at": failed_at.isoformat(),
            "source": {
                "topic": record.topic,
                "partition": record.partition,
                "offset": record.offset,
            },
            "original_b64": original,
        }
    ).encode()


class Dedupe(Protocol):
    async def unseen(self, keys: list[str]) -> set[str]: ...
    async def mark(self, keys: list[str]) -> None: ...


class Sink(Protocol):
    async def send_all(self, items: list[tuple[str, bytes | None, bytes]]) -> None:
        """Send (topic, key, value) items; return only when every one is acknowledged."""


class RedisDedupe:
    """Remembers recent (icao24, time) pairs in Redis, shared by every normalizer instance."""

    def __init__(self, redis, ttl_s: int) -> None:
        self._redis = redis
        self._ttl_s = ttl_s

    async def unseen(self, keys: list[str]) -> set[str]:
        if not keys:
            return set()
        pipe = self._redis.pipeline()
        for key in keys:
            pipe.exists(key)
        found = await pipe.execute()
        return {key for key, exists in zip(keys, found, strict=True) if not exists}

    async def mark(self, keys: list[str]) -> None:
        if not keys:
            return
        pipe = self._redis.pipeline()
        for key in keys:
            pipe.set(key, 1, ex=self._ttl_s)
        await pipe.execute()


@dataclass
class NormalizerStats:
    consumed: int = 0
    published: int = 0
    duplicates: int = 0
    rejected: dict[str, int] = field(default_factory=dict)

    def count_rejection(self, reason: str) -> None:
        self.rejected[reason] = self.rejected.get(reason, 0) + 1


class Normalizer:
    def __init__(
        self, sink: Sink, dedupe: Dedupe, positions_topic: str, dlq_topic: str, clock=None
    ) -> None:
        self._sink = sink
        self._dedupe = dedupe
        self._positions_topic = positions_topic
        self._dlq_topic = dlq_topic
        self._clock = clock or (lambda: datetime.now(UTC))
        self.stats = NormalizerStats()

    async def process_batch(self, records: list[RawRecord]) -> None:
        """Handle one batch. Raises if anything could not be written: the caller must then
        NOT commit offsets, so the batch is read again."""
        outputs: list[tuple[str, bytes | None, bytes]] = []
        candidates: dict[str, Accepted] = {}
        duplicates = 0
        rejections: list[str] = []
        failed_at = self._clock()

        for record in records:
            outcome = normalize(record)
            if isinstance(outcome, Rejected):
                rejections.append(outcome.reason)
                dead = dlq_message(record, outcome, failed_at)
                outputs.append((self._dlq_topic, record.key, dead))
                continue
            key = dedupe_key(outcome.position)
            if key in candidates:  # same fact twice inside this batch
                duplicates += 1
            else:
                candidates[key] = outcome

        fresh = await self._dedupe.unseen(list(candidates))
        duplicates += len(candidates) - len(fresh)
        for key in fresh:
            accepted = candidates[key]
            outputs.append(
                (
                    self._positions_topic,
                    accepted.position.icao24.encode(),
                    positions_message(accepted),
                )
            )

        await self._sink.send_all(outputs)
        await self._dedupe.mark(list(fresh))  # only after the outputs are safely written

        self.stats.consumed += len(records)
        self.stats.published += len(fresh)
        self.stats.duplicates += duplicates
        for reason in rejections:
            self.stats.count_rejection(reason)


class KafkaSink:
    def __init__(self, producer) -> None:
        self._producer = producer

    async def send_all(self, items: list[tuple[str, bytes | None, bytes]]) -> None:
        if not items:
            return
        acknowledgements = [
            await self._producer.send(topic, value=value, key=key) for topic, key, value in items
        ]
        outcomes = await asyncio.gather(*acknowledgements, return_exceptions=True)
        failures = [o for o in outcomes if isinstance(o, BaseException)]
        if failures:
            raise ConnectionError(
                f"{len(failures)} of {len(outcomes)} sends failed: {failures[0]!r}"
            )


async def run(consumer, normalizer: Normalizer, batch_size: int, retry_wait_s: float = 5.0) -> None:
    """Read batches, process them, commit. On any failure: rewind and try the same batch again."""
    last_report = asyncio.get_running_loop().time()
    while True:
        batches = await consumer.getmany(timeout_ms=1000, max_records=batch_size)
        records = [
            RawRecord(m.topic, m.partition, m.offset, m.key, m.value)
            for messages in batches.values()
            for m in messages
        ]
        if records:
            try:
                await normalizer.process_batch(records)
                await consumer.commit()
            except Exception as exc:  # broker or Redis trouble: nothing was committed
                log.warning(
                    "batch of %d failed (%s: %s); retrying",
                    len(records), type(exc).__name__, exc,
                )
                for tp, messages in batches.items():
                    consumer.seek(tp, messages[0].offset)
                await asyncio.sleep(retry_wait_s)
                continue

        now = asyncio.get_running_loop().time()
        if now - last_report >= 30:
            s = normalizer.stats
            log.info(
                "consumed=%d published=%d duplicates=%d rejected=%s",
                s.consumed, s.published, s.duplicates, s.rejected or 0,
            )
            last_report = now


async def main() -> None:
    from aiokafka import AIOKafkaConsumer
    from redis.asyncio import Redis

    from skywatch.config import settings
    from skywatch.streaming.producer import create_producer
    from skywatch.streaming.topics import ensure_topics

    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s"
    )
    await ensure_topics(
        settings.kafka_bootstrap_servers,
        {
            settings.kafka_raw_topic: settings.kafka_raw_partitions,
            settings.kafka_positions_topic: settings.kafka_positions_partitions,
            settings.kafka_dlq_topic: 1,
        },
    )
    consumer = AIOKafkaConsumer(
        settings.kafka_raw_topic,
        bootstrap_servers=settings.kafka_bootstrap_servers,
        group_id=settings.normalizer_group,
        enable_auto_commit=False,  # we commit only after the outputs are safe
        auto_offset_reset="earliest",
    )
    producer = create_producer(settings.kafka_bootstrap_servers)
    redis = Redis.from_url(settings.redis_url)
    await producer.start()
    await consumer.start()
    log.info("normalizer started: %s -> %s (+ %s)", settings.kafka_raw_topic,
             settings.kafka_positions_topic, settings.kafka_dlq_topic)
    try:
        normalizer = Normalizer(
            KafkaSink(producer),
            RedisDedupe(redis, settings.dedupe_ttl_s),
            settings.kafka_positions_topic,
            settings.kafka_dlq_topic,
        )
        await run(consumer, normalizer, settings.normalizer_batch_size)
    finally:
        await consumer.stop()
        await producer.stop()
        await redis.aclose()
        log.info("normalizer stopped")


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
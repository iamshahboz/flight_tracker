"""The consume loop shared by every stream-processing service.

Read a batch, hand it to the processor, commit offsets only if that worked. If anything
fails, rewind to the start of the batch and try again: nothing is committed, so nothing
is lost (at-least-once delivery)."""
import asyncio
import logging
from collections.abc import Callable
from dataclasses import dataclass
from typing import Protocol

log = logging.getLogger("skywatch.consumer")


@dataclass(frozen=True)
class RawRecord:
    """The bits of a Kafka record we need, decoupled from the client library."""

    topic: str
    partition: int
    offset: int
    key: bytes | None
    value: bytes | None


class BatchProcessor(Protocol):
    async def process_batch(self, records: list[RawRecord]) -> None: ...


async def run(
    consumer,
    processor: BatchProcessor,
    batch_size: int,
    retry_wait_s: float = 5.0,
    report: Callable[[], str] | None = None,
    report_every_s: float = 30.0,
) -> None:
    loop = asyncio.get_running_loop()
    last_report = loop.time()
    while True:
        batches = await consumer.getmany(timeout_ms=1000, max_records=batch_size)
        records = [
            RawRecord(m.topic, m.partition, m.offset, m.key, m.value)
            for messages in batches.values()
            for m in messages
        ]
        if records:
            try:
                await processor.process_batch(records)
                await consumer.commit()
            except Exception as exc:  # broker, Redis or database trouble: nothing committed
                log.warning(
                    "batch of %d failed (%s: %s); retrying",
                    len(records), type(exc).__name__, exc,
                )
                for tp, messages in batches.items():
                    consumer.seek(tp, messages[0].offset)
                await asyncio.sleep(retry_wait_s)
                continue

        if report and loop.time() - last_report >= report_every_s:
            log.info(report())
            last_report = loop.time()
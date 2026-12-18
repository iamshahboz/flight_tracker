"""The poller: asks OpenSky for each region when it is due and publishes what comes back.

    uv run python -m skywatch.services.poller

It owns the credit budget. The OpenSky client reports what happened; this decides what
to do about it (wait, slow down, skip)."""
import asyncio
import logging
import time
from collections.abc import Awaitable, Callable
from dataclasses import dataclass

import httpx

from skywatch.config import settings
from skywatch.opensky.auth import TokenManager
from skywatch.opensky.client import OpenSkyClient, StatesResult
from skywatch.opensky.credits import CreditTracker
from skywatch.opensky.errors import OpenSkyError, RateLimited
from skywatch.regions import DEFAULT_REGIONS, Region
from skywatch.services.planner import (
    PollSchedule,
    compute_intervals,
    effective_daily_budget,
    slowdown_factor,
)
from skywatch.streaming.producer import (
    PublishError,
    RawPublisher,
    StatesPublisher,
    create_producer,
)
from skywatch.streaming.topics import ensure_topics

log = logging.getLogger("skywatch.poller")


@dataclass
class PollerStats:
    polls: int = 0
    aircraft_published: int = 0
    api_errors: int = 0
    rate_limited: int = 0
    publish_failures: int = 0
    skipped_unaffordable: int = 0


class Poller:
    def __init__(
        self,
        client: OpenSkyClient,
        publisher: StatesPublisher,
        schedule: PollSchedule,
        *,
        daily_budget: int,
        clock: Callable[[], float] = time.monotonic,
        sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
        publish_attempts: int = 3,
        default_rate_limit_wait_s: float = 900.0,
        unaffordable_wait_s: float = 60.0,
        max_wait_s: float = 600.0,
    ) -> None:
        self._client = client
        self._publisher = publisher
        self._schedule = schedule
        self._budget = daily_budget
        self._clock = clock
        self._sleep = sleep
        self._publish_attempts = publish_attempts
        self._default_rate_limit_wait = default_rate_limit_wait_s
        self._unaffordable_wait = unaffordable_wait_s
        self._max_wait = max_wait_s
        self.stats = PollerStats()

    async def run(self) -> None:
        while True:
            await self._sleep(await self.step())

    async def step(self) -> float:
        """Do whatever is due right now. Returns how many seconds to wait before the next step."""
        region = self._schedule.due_region(self._clock())
        if region is None:
            return self._idle()

        if not self._client.credits.can_afford(region.cost):
            self.stats.skipped_unaffordable += 1
            wait = max(self._client.credits.blocked_for(), self._unaffordable_wait)
            log.warning(
                "not enough credits for %s (remaining=%s); waiting %.0fs",
                region.name, self._client.credits.remaining, wait,
            )
            return min(wait, self._max_wait)

        try:
            result = await self._client.fetch_states(region.bbox)
        except RateLimited as exc:
            self.stats.rate_limited += 1
            wait = exc.retry_after if exc.retry_after is not None else self._default_rate_limit_wait
            log.warning("rate limited on %s; backing off %.0fs", region.name, wait)
            return min(wait, self._max_wait)
        except OpenSkyError as exc:
            self.stats.api_errors += 1
            log.warning("fetch failed for %s: %s", region.name, exc)
            self._reschedule(region)  # don't hammer a struggling API
            return self._idle()

        self.stats.polls += 1
        published = await self._publish(region, result)
        self.stats.aircraft_published += published
        self._reschedule(region)
        log.info(
            "%s: %d aircraft published (stale=%d, no_pos=%d, invalid=%d) cost=%d remaining=%s",
            region.name, published, result.skipped_stale, result.skipped_no_position,
            result.invalid_rows, result.cost, result.remaining,
        )
        return self._idle()

    async def _publish(self, region: Region, result: StatesResult) -> int:
        """Retry briefly, then give up. The credits are already spent, and the next poll
        of this region is only an interval away. Retries can duplicate messages; the
        normalizer deduplicates (Step 5)."""
        if not result.states:
            return 0
        for attempt in range(1, self._publish_attempts + 1):
            try:
                return await self._publisher.publish(region.name, result)
            except PublishError as exc:
                log.warning(
                    "publish attempt %d/%d failed: %s", attempt, self._publish_attempts, exc
                )
                if attempt < self._publish_attempts:
                    await self._sleep(0.5 * attempt)
        self.stats.publish_failures += 1
        log.error("gave up publishing %d aircraft from %s", len(result.states), region.name)
        return 0

    def _reschedule(self, region: Region) -> None:
        slowdown = slowdown_factor(self._client.credits.remaining, self._budget)
        self._schedule.mark_polled(region.name, self._clock(), slowdown)

    def _idle(self) -> float:
        return min(max(self._schedule.seconds_until_next(self._clock()), 0.5), self._max_wait)


async def main() -> None:
    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s"
    )
    async with httpx.AsyncClient(timeout=settings.opensky_timeout_s) as http:
        tokens = TokenManager(
            http, settings.opensky_client_id, settings.opensky_client_secret,
            settings.opensky_token_url,
        )
        client = OpenSkyClient(http, tokens, CreditTracker())

        budget = effective_daily_budget(
            settings.poller_daily_credit_budget, authenticated=tokens.authenticated
        )
        intervals = compute_intervals(
            DEFAULT_REGIONS, budget,
            reserve=settings.poller_reserve_fraction,
            min_interval_s=settings.poller_min_interval_s,
        )
        mode = "authenticated" if tokens.authenticated else "anonymous"
        log.info("mode=%s daily_budget=%d credits", mode, budget)
        for region in DEFAULT_REGIONS:
            log.info(
                "  %-18s every %5.0fs (cost %d)",
                region.name, intervals[region.name], region.cost,
            )

        await ensure_topics(
            settings.kafka_bootstrap_servers,
            {settings.kafka_raw_topic: settings.kafka_raw_partitions},
        )
        producer = create_producer(settings.kafka_bootstrap_servers)
        await producer.start()
        try:
            poller = Poller(
                client,
                RawPublisher(producer, settings.kafka_raw_topic),
                PollSchedule(DEFAULT_REGIONS, intervals, time.monotonic()),
                daily_budget=budget,
            )
            await poller.run()
        finally:
            await producer.stop()
            log.info("poller stopped")


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
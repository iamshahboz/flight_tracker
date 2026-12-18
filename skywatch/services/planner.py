"""Pure scheduling logic: how often to poll each region, and which one is due.

Nothing here touches the network or the clock, so it is trivial to test."""
from collections.abc import Sequence

from skywatch.regions import Region

SECONDS_PER_DAY = 86_400
ANONYMOUS_DAILY_CREDITS = 400  # OpenSky's anonymous allowance


def effective_daily_budget(configured: int, *, authenticated: bool) -> int:
    """Anonymous access is capped by OpenSky no matter what we configure."""
    return configured if authenticated else min(configured, ANONYMOUS_DAILY_CREDITS)


def compute_intervals(
    regions: Sequence[Region],
    daily_budget: int,
    *,
    reserve: float = 0.1,
    min_interval_s: float = 10.0,
) -> dict[str, float]:
    """Seconds between polls for each region.

    Spend rate = daily_budget * (1 - reserve) / 86400 credits per second, shared out so that
    each region is polled in proportion to its weight. Cheaper regions can afford to be
    polled more often; the weighted cost accounts for that."""
    if not regions:
        raise ValueError("at least one region is required")
    if daily_budget <= 0:
        raise ValueError("daily_budget must be positive")
    if not 0 <= reserve < 1:
        raise ValueError("reserve must be in [0, 1)")

    spendable_per_s = daily_budget * (1 - reserve) / SECONDS_PER_DAY
    weighted_cost = sum(r.weight * r.cost for r in regions)
    return {
        r.name: max(weighted_cost / (spendable_per_s * r.weight), min_interval_s)
        for r in regions
    }


def slowdown_factor(
    remaining: int | None,
    daily_budget: int,
    *,
    low_water: float = 0.1,
    factor: float = 3.0,
) -> float:
    """Stretch every interval when the real balance runs low (e.g. after a busy start)."""
    if remaining is not None and remaining < daily_budget * low_water:
        return factor
    return 1.0


class PollSchedule:
    """Tracks when each region is next due."""

    def __init__(
        self,
        regions: Sequence[Region],
        intervals: dict[str, float],
        now: float,
        *,
        stagger_s: float = 3.0,
    ) -> None:
        self._regions = list(regions)
        self._intervals = intervals
        # Stagger first polls so we don't fire every region in the same second
        self._due = {r.name: now + i * stagger_s for i, r in enumerate(self._regions)}

    def due_region(self, now: float) -> Region | None:
        """The most overdue region, or None if nothing is due yet."""
        due = [r for r in self._regions if self._due[r.name] <= now]
        return min(due, key=lambda r: self._due[r.name]) if due else None

    def seconds_until_next(self, now: float) -> float:
        return max(min(self._due.values()) - now, 0.0)

    def mark_polled(self, name: str, now: float, slowdown: float = 1.0) -> None:
        self._due[name] = now + self._intervals[name] * slowdown

    def interval(self, name: str) -> float:
        return self._intervals[name]
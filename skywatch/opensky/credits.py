"""Bounding boxes, what a query costs in API credits, and what we have left.

OpenSky charges by the area of the box you ask for (in square degrees):
<=25 -> 1, <=100 -> 2, <=400 -> 3, larger or worldwide -> 4. The docs' ranges share their
boundary values, so we treat each upper bound as inclusive; the real balance reported
back in the response header is the source of truth anyway."""
import time
from collections.abc import Callable, Mapping
from dataclasses import dataclass

COST_TIERS = ((25.0, 1), (100.0, 2), (400.0, 3))
WORLD_COST = 4


@dataclass(frozen=True)
class BoundingBox:
    lamin: float
    lomin: float
    lamax: float
    lomax: float

    def __post_init__(self) -> None:
        if not (-90 <= self.lamin < self.lamax <= 90):
            raise ValueError("latitudes must satisfy -90 <= lamin < lamax <= 90")
        if not (-180 <= self.lomin < self.lomax <= 180):
            raise ValueError(
                "longitudes must satisfy -180 <= lomin < lomax <= 180 "
                "(split boxes that cross the antimeridian)"
            )

    @property
    def area_sq_deg(self) -> float:
        return (self.lamax - self.lamin) * (self.lomax - self.lomin)

    def as_params(self) -> dict[str, float]:
        return {
            "lamin": self.lamin,
            "lomin": self.lomin,
            "lamax": self.lamax,
            "lomax": self.lomax,
        }


def credit_cost(bbox: BoundingBox | None) -> int:
    """Credits one /states/all call will cost. No box means the whole world."""
    if bbox is None:
        return WORLD_COST
    for limit, cost in COST_TIERS:
        if bbox.area_sq_deg <= limit:
            return cost
    return WORLD_COST


class CreditTracker:
    """What we know about our remaining budget, from the API's own headers."""

    def __init__(self, clock: Callable[[], float] = time.monotonic) -> None:
        self._clock = clock
        self.remaining: int | None = None  # unknown until the first response
        self._blocked_until = 0.0

    def update_from_headers(self, headers: Mapping[str, str]) -> None:
        raw = headers.get("X-Rate-Limit-Remaining")
        if raw is not None:
            try:
                self.remaining = int(raw)
            except ValueError:
                pass  # keep the previous value rather than guess

    def record_rate_limited(self, retry_after: float | None) -> None:
        self.remaining = 0
        if retry_after is not None:
            self._blocked_until = self._clock() + retry_after

    def can_afford(self, cost: int) -> bool:
        if self._clock() < self._blocked_until:
            return False
        return self.remaining is None or self.remaining >= cost
"""The areas the poller watches.

Each region is kept at or under 25 square degrees, the cheapest cost tier (1 credit):
many small boxes over dense traffic beat one big, expensive query. `weight` says how
often a region is polled relative to the others (2 = twice as often as 1)."""
from dataclasses import dataclass

from skywatch.opensky.credits import BoundingBox, credit_cost


@dataclass(frozen=True)
class Region:
    name: str
    bbox: BoundingBox
    weight: float = 1.0

    def __post_init__(self) -> None:
        if self.weight <= 0:
            raise ValueError(f"region {self.name!r}: weight must be positive")

    @property
    def cost(self) -> int:
        return credit_cost(self.bbox)


DEFAULT_REGIONS: tuple[Region, ...] = (
    # Home area first: polled twice as often. Coverage here may be thin.
    Region("central_asia", BoundingBox(39.5, 66.0, 43.5, 71.0), weight=2.0),
    # Dense, well-covered European airspace
    Region("switzerland_alps", BoundingBox(45.8389, 5.9962, 47.8229, 10.5226)),
    Region("rhine_benelux", BoundingBox(49.0, 4.0, 53.0, 9.0)),
    Region("london_southeast", BoundingBox(50.5, -2.0, 53.5, 2.0)),
    Region("paris_basin", BoundingBox(47.5, 0.0, 50.5, 4.0)),
)
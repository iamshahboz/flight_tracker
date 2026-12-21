"""Turn a batch of positions into the rows for each table. Pure data, no database."""
from dataclasses import dataclass, field

from skywatch.opensky.models import StateVector


@dataclass
class BatchPlan:
    aircraft: list[dict] = field(default_factory=list)
    positions: list[dict] = field(default_factory=list)
    current: list[dict] = field(default_factory=list)

    @property
    def empty(self) -> bool:
        return not self.positions


def plan_batch(states: list[StateVector]) -> BatchPlan:
    """Rows are sorted by icao24 so that two writers running at once lock rows in the same
    order and cannot deadlock each other."""
    plan = BatchPlan()
    if not states:
        return plan

    by_aircraft: dict[str, list[StateVector]] = {}
    for state in states:
        by_aircraft.setdefault(state.icao24, []).append(state)

    for icao24 in sorted(by_aircraft):
        history = sorted(by_aircraft[icao24], key=lambda s: s.time)
        latest = history[-1]
        plan.aircraft.append(
            {
                "icao24": icao24,
                # newest non-empty values win, but a missing callsign never erases a known one
                "last_callsign": next((s.callsign for s in reversed(history) if s.callsign), None),
                "origin_country": next(
                    (s.origin_country for s in reversed(history) if s.origin_country), None
                ),
                "first_seen": history[0].time,
                "last_seen": latest.time,
            }
        )
        plan.positions.extend(position_row(s) for s in history)
        plan.current.append(current_row(latest))
    return plan


def position_row(s: StateVector) -> dict:
    return {
        "time": s.time,
        "icao24": s.icao24,
        "callsign": s.callsign,
        "latitude": s.latitude,
        "longitude": s.longitude,
        "baro_altitude_m": s.baro_altitude_m,
        "geo_altitude_m": s.geo_altitude_m,
        "velocity_ms": s.velocity_ms,
        "heading_deg": s.heading_deg,
        "vertical_rate_ms": s.vertical_rate_ms,
        "on_ground": s.on_ground,
        "squawk": s.squawk,
        "position_source": s.position_source,
    }


def current_row(s: StateVector) -> dict:
    return {
        "icao24": s.icao24,
        "time": s.time,
        "callsign": s.callsign,
        "latitude": s.latitude,  # turned into a PostGIS point by the statement builder
        "longitude": s.longitude,
        "baro_altitude_m": s.baro_altitude_m,
        "geo_altitude_m": s.geo_altitude_m,
        "velocity_ms": s.velocity_ms,
        "heading_deg": s.heading_deg,
        "vertical_rate_ms": s.vertical_rate_ms,
        "on_ground": s.on_ground,
        "squawk": s.squawk,
    }
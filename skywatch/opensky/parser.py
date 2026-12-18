"""Turn OpenSky's array-of-arrays payload into typed StateVector objects.

A bad row must never poison a whole batch. Rows without a position, rows whose position
is stale (no `time_position`), and rows that fail validation are each counted and skipped.

Stale rows are skipped rather than dated with `last_contact`: that would stamp an old
position with a fresh time and corrupt both the history and the duplicate detection."""
from dataclasses import dataclass
from datetime import UTC, datetime

from pydantic import ValidationError

from skywatch.opensky.models import StateVector

# Column positions in each state vector row
ICAO24, CALLSIGN, ORIGIN_COUNTRY, TIME_POSITION, LAST_CONTACT = 0, 1, 2, 3, 4
LONGITUDE, LATITUDE, BARO_ALTITUDE, ON_GROUND, VELOCITY = 5, 6, 7, 8, 9
TRUE_TRACK, VERTICAL_RATE, SENSORS, GEO_ALTITUDE, SQUAWK = 10, 11, 12, 13, 14
SPI, POSITION_SOURCE, CATEGORY = 15, 16, 17
MIN_ROW_LENGTH = 17  # the category column (17) is only present with extended=1


@dataclass(frozen=True)
class ParseResult:
    api_time: datetime | None
    states: list[StateVector]
    skipped_no_position: int
    skipped_stale: int
    invalid_rows: int


def _ts(seconds: int | float) -> datetime:
    return datetime.fromtimestamp(seconds, tz=UTC)


def _opt(row: list, index: int):
    return row[index] if index < len(row) else None


def parse_states(payload: dict) -> ParseResult:
    raw_time = payload.get("time")
    api_time = _ts(raw_time) if isinstance(raw_time, int | float) else None
    rows = payload.get("states") or []  # the API sends null when nothing is in range

    states: list[StateVector] = []
    skipped_no_position = 0
    skipped_stale = 0
    invalid = 0

    for row in rows:
        if not isinstance(row, list) or len(row) < MIN_ROW_LENGTH:
            invalid += 1
            continue
        if row[LATITUDE] is None or row[LONGITUDE] is None:
            skipped_no_position += 1
            continue

        if row[TIME_POSITION] is None:  # no position report within the last ~15 s
            skipped_stale += 1
            continue
        callsign = (row[CALLSIGN] or "").strip() or None
        squawk = (row[SQUAWK] or "").strip() or None
        try:
            states.append(
                StateVector(
                    icao24=row[ICAO24],
                    callsign=callsign,
                    origin_country=row[ORIGIN_COUNTRY],
                    time=_ts(row[TIME_POSITION]),
                    last_contact=_ts(row[LAST_CONTACT]),
                    latitude=row[LATITUDE],
                    longitude=row[LONGITUDE],
                    baro_altitude_m=row[BARO_ALTITUDE],
                    geo_altitude_m=row[GEO_ALTITUDE],
                    velocity_ms=row[VELOCITY],
                    heading_deg=row[TRUE_TRACK],
                    vertical_rate_ms=row[VERTICAL_RATE],
                    on_ground=bool(row[ON_GROUND]),
                    squawk=squawk,
                    spi=bool(row[SPI]),
                    position_source=row[POSITION_SOURCE],
                    category=_opt(row, CATEGORY),
                )
            )
        except (ValidationError, TypeError, ValueError, OverflowError, OSError):
            invalid += 1

    return ParseResult(api_time, states, skipped_no_position, skipped_stale, invalid)
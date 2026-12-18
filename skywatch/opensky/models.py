import re
from datetime import datetime

from pydantic import BaseModel, ConfigDict, Field, field_validator

_ICAO24 = re.compile(r"^[0-9a-f]{6}$")


class StateVector(BaseModel):
    """One aircraft at one moment. Field names match the aircraft_positions columns.

    Only vectors that have a position are represented: without latitude/longitude
    there is nothing to track, so the parser drops those rows."""

    model_config = ConfigDict(frozen=True)

    icao24: str
    callsign: str | None
    origin_country: str | None
    time: datetime  # when the position was reported (UTC)
    last_contact: datetime
    latitude: float = Field(ge=-90, le=90)
    longitude: float = Field(ge=-180, le=180)
    baro_altitude_m: float | None
    geo_altitude_m: float | None
    velocity_ms: float | None
    heading_deg: float | None
    vertical_rate_ms: float | None
    on_ground: bool
    squawk: str | None
    spi: bool
    position_source: int | None
    category: int | None

    @field_validator("icao24")
    @classmethod
    def _normalise_icao24(cls, value: str) -> str:
        value = value.strip().lower()
        if not _ICAO24.match(value):
            raise ValueError(f"invalid icao24: {value!r}")
        return value
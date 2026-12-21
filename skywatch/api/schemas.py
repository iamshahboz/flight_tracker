from datetime import datetime
from typing import Any, Literal

from pydantic import BaseModel


class AircraftOut(BaseModel):
    icao24: str
    callsign: str | None
    origin_country: str | None
    time: datetime
    age_s: float
    latitude: float
    longitude: float
    baro_altitude_m: float | None
    geo_altitude_m: float | None
    velocity_ms: float | None
    heading_deg: float | None
    vertical_rate_ms: float | None
    on_ground: bool
    squawk: str | None


class NearbyOut(AircraftOut):
    distance_km: float


class NearbyList(BaseModel):
    count: int
    truncated: bool
    aircraft: list[NearbyOut]


class PositionOut(BaseModel):
    time: datetime
    callsign: str | None
    latitude: float
    longitude: float
    baro_altitude_m: float | None
    geo_altitude_m: float | None
    velocity_ms: float | None
    heading_deg: float | None
    vertical_rate_ms: float | None
    on_ground: bool
    squawk: str | None


class HistoryOut(BaseModel):
    icao24: str
    start: datetime
    end: datetime
    count: int
    truncated: bool
    positions: list[PositionOut]


class Feature(BaseModel):
    type: Literal["Feature"] = "Feature"
    geometry: dict[str, Any] | None
    properties: dict[str, Any]


class FeatureCollection(BaseModel):
    type: Literal["FeatureCollection"] = "FeatureCollection"
    count: int
    truncated: bool
    features: list[Feature]


class StatsOut(BaseModel):
    active_aircraft: int
    known_aircraft: int
    latest_position_at: datetime | None
    active_window_s: int
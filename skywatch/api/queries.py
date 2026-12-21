"""Read-side statements. Built with SQLAlchemy and kept free of I/O so they can be tested
by compiling them."""
from datetime import datetime

from sqlalchemy import func, select

from skywatch.models import SRID, Aircraft, AircraftCurrent, AircraftPosition
from skywatch.storage.statements import point

# (west, south, east, north), the same order Leaflet and GeoJSON use
BBox = tuple[float, float, float, float]


def _current_columns():
    return (
        AircraftCurrent.icao24,
        AircraftCurrent.callsign,
        Aircraft.origin_country,
        AircraftCurrent.time,
        func.ST_Y(AircraftCurrent.geom).label("latitude"),
        func.ST_X(AircraftCurrent.geom).label("longitude"),
        AircraftCurrent.baro_altitude_m,
        AircraftCurrent.geo_altitude_m,
        AircraftCurrent.velocity_ms,
        AircraftCurrent.heading_deg,
        AircraftCurrent.vertical_rate_ms,
        AircraftCurrent.on_ground,
        AircraftCurrent.squawk,
    )


def _current_base():
    return select(*_current_columns()).join(Aircraft, Aircraft.icao24 == AircraftCurrent.icao24)


def envelope(bbox: BBox):
    west, south, east, north = bbox
    return func.ST_MakeEnvelope(west, south, east, north, SRID)


def current_in_bbox(bbox: BBox | None, since: datetime, limit: int, on_ground: bool | None):
    """Live aircraft in a box. ST_Intersects uses the GiST index on the geometry column."""
    stmt = _current_base().where(AircraftCurrent.time >= since)
    if bbox is not None:
        stmt = stmt.where(func.ST_Intersects(AircraftCurrent.geom, envelope(bbox)))
    if on_ground is not None:
        stmt = stmt.where(AircraftCurrent.on_ground.is_(on_ground))
    return stmt.order_by(AircraftCurrent.time.desc()).limit(limit)


def expand_to_box(lat: float, lon: float, radius_km: float) -> BBox:
    """A box that surely contains the circle: a cheap, index-friendly first filter."""
    import math

    dlat = radius_km / 111.32
    cos_lat = max(math.cos(math.radians(lat)), 0.01)
    dlon = min(radius_km / (111.32 * cos_lat), 180.0)
    return (
        max(lon - dlon, -180.0), max(lat - dlat, -90.0),
        min(lon + dlon, 180.0), min(lat + dlat, 90.0),
    )  # fmt: skip


def current_nearby(lat: float, lon: float, radius_km: float, since: datetime, limit: int):
    """Two stages: the box uses the spatial index; the exact great-circle distance (on the
    spheroid, via geography) then trims the corners and orders the results."""
    # PostGIS's geography() converts a geometry to a geography, measured on the spheroid
    here = func.geography(point(lon, lat))
    there = func.geography(AircraftCurrent.geom)
    distance = func.ST_Distance(there, here).label("distance_m")
    return (
        select(*_current_columns(), distance)
        .join(Aircraft, Aircraft.icao24 == AircraftCurrent.icao24)
        .where(AircraftCurrent.time >= since)
        .where(AircraftCurrent.geom.ST_Intersects(envelope(expand_to_box(lat, lon, radius_km))))
        .where(func.ST_DWithin(there, here, radius_km * 1000.0))
        .order_by(distance)
        .limit(limit)
    )


def current_one(icao24: str):
    return _current_base().where(AircraftCurrent.icao24 == icao24)


def aircraft_exists(icao24: str):
    return select(Aircraft.icao24).where(Aircraft.icao24 == icao24)


_HISTORY_COLUMNS = (
    AircraftPosition.time,
    AircraftPosition.callsign,
    AircraftPosition.latitude,
    AircraftPosition.longitude,
    AircraftPosition.baro_altitude_m,
    AircraftPosition.geo_altitude_m,
    AircraftPosition.velocity_ms,
    AircraftPosition.heading_deg,
    AircraftPosition.vertical_rate_ms,
    AircraftPosition.on_ground,
    AircraftPosition.squawk,
)


def history(icao24: str, start: datetime, end: datetime, limit: int, newest_first: bool):
    """A time-range filter on the hypertable lets TimescaleDB skip every other chunk."""
    order = AircraftPosition.time.desc() if newest_first else AircraftPosition.time.asc()
    return (
        select(*_HISTORY_COLUMNS)
        .where(AircraftPosition.icao24 == icao24)
        .where(AircraftPosition.time >= start)
        .where(AircraftPosition.time <= end)
        .order_by(order)
        .limit(limit)
    )


def trail_points(icao24: str, start: datetime, limit: int):
    """The NEWEST points inside the window (newest first), so a cap keeps the recent part."""
    return (
        select(AircraftPosition.time, AircraftPosition.latitude, AircraftPosition.longitude)
        .where(AircraftPosition.icao24 == icao24)
        .where(AircraftPosition.time >= start)
        .order_by(AircraftPosition.time.desc())
        .limit(limit)
    )


def stats(since: datetime):
    return select(
        select(func.count())
        .select_from(AircraftCurrent)
        .where(AircraftCurrent.time >= since)
        .scalar_subquery()
        .label("active_aircraft"),
        select(func.count()).select_from(Aircraft).scalar_subquery().label("known_aircraft"),
        select(func.max(AircraftCurrent.time)).scalar_subquery().label("latest_position_at"),
    )
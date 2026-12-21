"""The three write statements, built with SQLAlchemy (no hand-written SQL strings)."""
from sqlalchemy import case, func
from sqlalchemy.dialects.postgresql import insert

from skywatch.models import SRID, Aircraft, AircraftCurrent, AircraftPosition


def point(longitude: float, latitude: float):
    """PostGIS wants x = longitude first, then y = latitude."""
    return func.ST_SetSRID(func.ST_MakePoint(longitude, latitude), SRID)


def upsert_aircraft(rows: list[dict]):
    """Create the aircraft or update what we know about it.

    Only data at least as new as what is stored may change the callsign or country, so
    replaying old messages cannot overwrite newer facts."""
    stmt = insert(Aircraft).values(rows)
    new = stmt.excluded
    is_newer = new.last_seen >= Aircraft.last_seen
    return stmt.on_conflict_do_update(
        index_elements=[Aircraft.icao24],
        set_={
            "last_callsign": case(
                (is_newer, func.coalesce(new.last_callsign, Aircraft.last_callsign)),
                else_=Aircraft.last_callsign,
            ),
            "origin_country": case(
                (is_newer, func.coalesce(new.origin_country, Aircraft.origin_country)),
                else_=Aircraft.origin_country,
            ),
            "first_seen": func.least(Aircraft.first_seen, new.first_seen),
            "last_seen": func.greatest(Aircraft.last_seen, new.last_seen),
        },
    )


def insert_positions(rows: list[dict]):
    """History: the same aircraft at the same instant is stored once; repeats are ignored."""
    return (
        insert(AircraftPosition)
        .values(rows)
        .on_conflict_do_nothing(index_elements=["icao24", "time"])
    )


def upsert_current(rows: list[dict]):
    """Live picture: one row per aircraft, replaced only by a strictly newer position."""
    values = [
        {
            **{k: v for k, v in row.items() if k not in ("latitude", "longitude")},
            "geom": point(row["longitude"], row["latitude"]),
        }
        for row in rows
    ]
    stmt = insert(AircraftCurrent).values(values)
    new = stmt.excluded
    return stmt.on_conflict_do_update(
        index_elements=[AircraftCurrent.icao24],
        set_={
            "time": new.time,
            "callsign": new.callsign,
            "geom": new.geom,
            "baro_altitude_m": new.baro_altitude_m,
            "geo_altitude_m": new.geo_altitude_m,
            "velocity_ms": new.velocity_ms,
            "heading_deg": new.heading_deg,
            "vertical_rate_ms": new.vertical_rate_ms,
            "on_ground": new.on_ground,
            "squawk": new.squawk,
            "updated_at": func.now(),
        },
        where=AircraftCurrent.time < new.time,
    )
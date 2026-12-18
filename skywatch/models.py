"""Database schema. The initial migration mirrors this file by hand because it also
creates extensions, the hypertable, and the compression/retention policies, none of
which autogenerate can express."""
import uuid
from datetime import datetime

from geoalchemy2 import Geometry
from sqlalchemy import (
    Boolean,
    CheckConstraint,
    DateTime,
    Double,
    ForeignKey,
    Index,
    PrimaryKeyConstraint,
    SmallInteger,
    String,
    Text,
    UniqueConstraint,
    func,
    text,
)
from sqlalchemy.dialects.postgresql import JSONB, UUID
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column

SRID = 4326  # WGS 84 longitude/latitude, the coordinate system ADS-B uses

EVENT_TYPES = (
    "geofence_enter",
    "geofence_exit",
    "holding_pattern",
    "emergency_squawk",
    "rapid_descent",
    "position_jump",
    "signal_lost",
)
SEVERITIES = ("info", "warning", "critical")
GEOFENCE_KINDS = ("watch", "restricted")


def _in_list(column: str, values: tuple[str, ...]) -> str:
    return f"{column} IN ({', '.join(repr(v) for v in values)})"


class Base(DeclarativeBase):
    pass


class Aircraft(Base):
    """One row per aircraft ever seen. Slowly changing, tiny."""

    __tablename__ = "aircraft"
    __table_args__ = (
        CheckConstraint("icao24 ~ '^[0-9a-f]{6}$'", name="ck_aircraft_icao24_hex"),
    )

    icao24: Mapped[str] = mapped_column(String(6), primary_key=True)
    last_callsign: Mapped[str | None] = mapped_column(String(8))
    origin_country: Mapped[str | None] = mapped_column(String(100))
    first_seen: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    last_seen: Mapped[datetime] = mapped_column(DateTime(timezone=True))


class AircraftPosition(Base):
    """Full history. A TimescaleDB hypertable partitioned by `time`.

    Plain lat/lon columns (no geometry): history is large and compresses far better
    as numbers; spatial work on history builds geometry on the fly.
    No foreign key to `aircraft`: it would slow the hottest insert path, so the
    storage writer upserts the aircraft row first instead.
    The primary key doubles as the idempotency key (same aircraft, same instant)."""

    __tablename__ = "aircraft_positions"
    __table_args__ = (
        PrimaryKeyConstraint("icao24", "time", name="pk_aircraft_positions"),
        CheckConstraint("latitude BETWEEN -90 AND 90", name="ck_positions_latitude"),
        CheckConstraint("longitude BETWEEN -180 AND 180", name="ck_positions_longitude"),
    )

    time: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    icao24: Mapped[str] = mapped_column(String(6))
    callsign: Mapped[str | None] = mapped_column(String(8))
    latitude: Mapped[float] = mapped_column(Double)
    longitude: Mapped[float] = mapped_column(Double)
    baro_altitude_m: Mapped[float | None] = mapped_column(Double)
    geo_altitude_m: Mapped[float | None] = mapped_column(Double)
    velocity_ms: Mapped[float | None] = mapped_column(Double)
    heading_deg: Mapped[float | None] = mapped_column(Double)
    vertical_rate_ms: Mapped[float | None] = mapped_column(Double)
    on_ground: Mapped[bool] = mapped_column(Boolean, server_default=text("false"))
    squawk: Mapped[str | None] = mapped_column(String(4))
    position_source: Mapped[int | None] = mapped_column(SmallInteger)
    ingested_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now()
    )


class AircraftCurrent(Base):
    """The live picture: one row per aircraft, upserted on every new position.
    Small enough for a GiST index to make bounding-box and proximity queries instant."""

    __tablename__ = "aircraft_current"
    __table_args__ = (
        Index("ix_aircraft_current_geom", "geom", postgresql_using="gist"),
        Index("ix_aircraft_current_time", "time"),
    )

    icao24: Mapped[str] = mapped_column(
        String(6), ForeignKey("aircraft.icao24", ondelete="CASCADE"), primary_key=True
    )
    time: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    callsign: Mapped[str | None] = mapped_column(String(8))
    geom = mapped_column(Geometry("POINT", srid=SRID, spatial_index=False))
    baro_altitude_m: Mapped[float | None] = mapped_column(Double)
    geo_altitude_m: Mapped[float | None] = mapped_column(Double)
    velocity_ms: Mapped[float | None] = mapped_column(Double)
    heading_deg: Mapped[float | None] = mapped_column(Double)
    vertical_rate_ms: Mapped[float | None] = mapped_column(Double)
    on_ground: Mapped[bool] = mapped_column(Boolean, server_default=text("false"))
    squawk: Mapped[str | None] = mapped_column(String(4))
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now()
    )


class Geofence(Base):
    """A watched or restricted area, optionally limited to an altitude band."""

    __tablename__ = "geofences"
    __table_args__ = (
        UniqueConstraint("name", name="uq_geofences_name"),
        CheckConstraint(_in_list("kind", GEOFENCE_KINDS), name="ck_geofences_kind"),
        CheckConstraint(
            "min_altitude_m IS NULL OR max_altitude_m IS NULL OR min_altitude_m <= max_altitude_m",
            name="ck_geofences_altitude_band",
        ),
        Index("ix_geofences_geom", "geom", postgresql_using="gist"),
    )

    id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), primary_key=True, server_default=text("gen_random_uuid()")
    )
    name: Mapped[str] = mapped_column(String(200))
    kind: Mapped[str] = mapped_column(String(20), server_default="watch")
    geom = mapped_column(Geometry("POLYGON", srid=SRID, spatial_index=False))
    min_altitude_m: Mapped[float | None] = mapped_column(Double)
    max_altitude_m: Mapped[float | None] = mapped_column(Double)
    is_active: Mapped[bool] = mapped_column(Boolean, server_default=text("true"))
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now()
    )


class Event(Base):
    """Something a detector noticed. `dedupe_key` makes detectors idempotent:
    replaying the same traffic can never create the same event twice."""

    __tablename__ = "events"
    __table_args__ = (
        UniqueConstraint("dedupe_key", name="uq_events_dedupe_key"),
        CheckConstraint(_in_list("type", EVENT_TYPES), name="ck_events_type"),
        CheckConstraint(_in_list("severity", SEVERITIES), name="ck_events_severity"),
        Index("ix_events_time", "time", postgresql_ops={"time": "DESC"}),
        Index("ix_events_icao24_time", "icao24", "time", postgresql_ops={"time": "DESC"}),
        Index("ix_events_type_time", "type", "time", postgresql_ops={"time": "DESC"}),
    )

    id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), primary_key=True, server_default=text("gen_random_uuid()")
    )
    time: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    icao24: Mapped[str] = mapped_column(String(6))
    type: Mapped[str] = mapped_column(String(30))
    severity: Mapped[str] = mapped_column(String(10), server_default="info")
    geofence_id: Mapped[uuid.UUID | None] = mapped_column(
        UUID(as_uuid=True), ForeignKey("geofences.id", ondelete="SET NULL")
    )
    latitude: Mapped[float | None] = mapped_column(Double)
    longitude: Mapped[float | None] = mapped_column(Double)
    details: Mapped[dict] = mapped_column(JSONB, server_default=text("'{}'::jsonb"))
    dedupe_key: Mapped[str] = mapped_column(Text)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now()
    )
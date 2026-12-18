"""initial schema: extensions, tables, hypertable, compression and retention

Revision ID: 0001
Revises:
"""
from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op
from geoalchemy2 import Geometry
from sqlalchemy.dialects import postgresql

revision: str = "0001"
down_revision: str | None = None
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

# --- Time-series tuning (change by adding a new migration, not by editing this one) ---
CHUNK_INTERVAL = "1 day"
COMPRESS_AFTER = "2 days"
RETAIN_FOR = "30 days"

TS = sa.DateTime(timezone=True)


def upgrade() -> None:
    # Extensions (the Docker image ships them; managed databases may need an admin to enable them)
    op.execute("CREATE EXTENSION IF NOT EXISTS postgis")
    op.execute("CREATE EXTENSION IF NOT EXISTS timescaledb")

    # --- aircraft ---------------------------------------------------------------------------
    op.create_table(
        "aircraft",
        sa.Column("icao24", sa.String(6), primary_key=True),
        sa.Column("last_callsign", sa.String(8)),
        sa.Column("origin_country", sa.String(100)),
        sa.Column("first_seen", TS, nullable=False),
        sa.Column("last_seen", TS, nullable=False),
        sa.CheckConstraint("icao24 ~ '^[0-9a-f]{6}$'", name="ck_aircraft_icao24_hex"),
    )

    # --- aircraft_positions (hypertable) ----------------------------------------------------
    op.create_table(
        "aircraft_positions",
        sa.Column("time", TS, nullable=False),
        sa.Column("icao24", sa.String(6), nullable=False),
        sa.Column("callsign", sa.String(8)),
        sa.Column("latitude", sa.Double, nullable=False),
        sa.Column("longitude", sa.Double, nullable=False),
        sa.Column("baro_altitude_m", sa.Double),
        sa.Column("geo_altitude_m", sa.Double),
        sa.Column("velocity_ms", sa.Double),
        sa.Column("heading_deg", sa.Double),
        sa.Column("vertical_rate_ms", sa.Double),
        sa.Column("on_ground", sa.Boolean, nullable=False, server_default=sa.text("false")),
        sa.Column("squawk", sa.String(4)),
        sa.Column("position_source", sa.SmallInteger),
        sa.Column("ingested_at", TS, nullable=False, server_default=sa.func.now()),
        sa.PrimaryKeyConstraint("icao24", "time", name="pk_aircraft_positions"),
        sa.CheckConstraint("latitude BETWEEN -90 AND 90", name="ck_positions_latitude"),
        sa.CheckConstraint("longitude BETWEEN -180 AND 180", name="ck_positions_longitude"),
    )
    op.execute(
        f"SELECT create_hypertable('aircraft_positions', by_range('time', INTERVAL '{CHUNK_INTERVAL}'))"
    )
    # Columnar compression: one segment per aircraft, ordered by time.
    # Note: TimescaleDB 2.18+ also offers a renamed "columnstore" API; these calls are the
    # older names, which are still supported. Modernise in a later migration if desired.
    op.execute(
        "ALTER TABLE aircraft_positions SET ("
        "timescaledb.compress, "
        "timescaledb.compress_segmentby = 'icao24', "
        "timescaledb.compress_orderby = 'time DESC')"
    )
    op.execute(f"SELECT add_compression_policy('aircraft_positions', INTERVAL '{COMPRESS_AFTER}')")
    op.execute(f"SELECT add_retention_policy('aircraft_positions', INTERVAL '{RETAIN_FOR}')")

    # --- aircraft_current (live picture) ----------------------------------------------------
    op.create_table(
        "aircraft_current",
        sa.Column(
            "icao24",
            sa.String(6),
            sa.ForeignKey("aircraft.icao24", ondelete="CASCADE"),
            primary_key=True,
        ),
        sa.Column("time", TS, nullable=False),
        sa.Column("callsign", sa.String(8)),
        sa.Column("geom", Geometry("POINT", srid=4326, spatial_index=False), nullable=False),
        sa.Column("baro_altitude_m", sa.Double),
        sa.Column("geo_altitude_m", sa.Double),
        sa.Column("velocity_ms", sa.Double),
        sa.Column("heading_deg", sa.Double),
        sa.Column("vertical_rate_ms", sa.Double),
        sa.Column("on_ground", sa.Boolean, nullable=False, server_default=sa.text("false")),
        sa.Column("squawk", sa.String(4)),
        sa.Column("updated_at", TS, nullable=False, server_default=sa.func.now()),
    )
    op.create_index("ix_aircraft_current_geom", "aircraft_current", ["geom"], postgresql_using="gist")
    op.create_index("ix_aircraft_current_time", "aircraft_current", ["time"])

    # --- geofences --------------------------------------------------------------------------
    op.create_table(
        "geofences",
        sa.Column("id", postgresql.UUID(as_uuid=True), primary_key=True,
                  server_default=sa.text("gen_random_uuid()")),
        sa.Column("name", sa.String(200), nullable=False),
        sa.Column("kind", sa.String(20), nullable=False, server_default="watch"),
        sa.Column("geom", Geometry("POLYGON", srid=4326, spatial_index=False), nullable=False),
        sa.Column("min_altitude_m", sa.Double),
        sa.Column("max_altitude_m", sa.Double),
        sa.Column("is_active", sa.Boolean, nullable=False, server_default=sa.text("true")),
        sa.Column("created_at", TS, nullable=False, server_default=sa.func.now()),
        sa.UniqueConstraint("name", name="uq_geofences_name"),
        sa.CheckConstraint("kind IN ('watch', 'restricted')", name="ck_geofences_kind"),
        sa.CheckConstraint(
            "min_altitude_m IS NULL OR max_altitude_m IS NULL OR min_altitude_m <= max_altitude_m",
            name="ck_geofences_altitude_band",
        ),
    )
    op.create_index("ix_geofences_geom", "geofences", ["geom"], postgresql_using="gist")

    # --- events -----------------------------------------------------------------------------
    op.create_table(
        "events",
        sa.Column("id", postgresql.UUID(as_uuid=True), primary_key=True,
                  server_default=sa.text("gen_random_uuid()")),
        sa.Column("time", TS, nullable=False),
        sa.Column("icao24", sa.String(6), nullable=False),
        sa.Column("type", sa.String(30), nullable=False),
        sa.Column("severity", sa.String(10), nullable=False, server_default="info"),
        sa.Column("geofence_id", postgresql.UUID(as_uuid=True),
                  sa.ForeignKey("geofences.id", ondelete="SET NULL")),
        sa.Column("latitude", sa.Double),
        sa.Column("longitude", sa.Double),
        sa.Column("details", postgresql.JSONB, nullable=False, server_default=sa.text("'{}'::jsonb")),
        sa.Column("dedupe_key", sa.Text, nullable=False),
        sa.Column("created_at", TS, nullable=False, server_default=sa.func.now()),
        sa.UniqueConstraint("dedupe_key", name="uq_events_dedupe_key"),
        sa.CheckConstraint(
            "type IN ('geofence_enter', 'geofence_exit', 'holding_pattern', 'emergency_squawk', "
            "'rapid_descent', 'position_jump', 'signal_lost')",
            name="ck_events_type",
        ),
        sa.CheckConstraint("severity IN ('info', 'warning', 'critical')", name="ck_events_severity"),
    )
    op.create_index("ix_events_time", "events", [sa.text("time DESC")])
    op.create_index("ix_events_icao24_time", "events", ["icao24", sa.text("time DESC")])
    op.create_index("ix_events_type_time", "events", ["type", sa.text("time DESC")])


def downgrade() -> None:
    op.drop_table("events")
    op.drop_table("geofences")
    op.drop_table("aircraft_current")
    op.drop_table("aircraft_positions")  # dropping a hypertable removes its chunks and policies
    op.drop_table("aircraft")
    # Extensions are left in place: other schemas on the server may depend on them.
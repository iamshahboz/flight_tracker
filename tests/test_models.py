"""Schema checks that need no database. The real database test is the manual
verification in the Step 2 notes (and testcontainers-based tests in a later step)."""
from io import StringIO
from pathlib import Path

from alembic import command
from alembic.config import Config
from sqlalchemy.dialects import postgresql
from sqlalchemy.schema import CreateIndex, CreateTable

from skywatch.models import EVENT_TYPES, AircraftPosition, Base

ROOT = Path(__file__).resolve().parents[1]


def test_expected_tables():
    assert set(Base.metadata.tables) == {
        "aircraft", "aircraft_positions", "aircraft_current", "geofences", "events",
    }


def test_positions_primary_key_is_the_idempotency_key():
    pk = [c.name for c in AircraftPosition.__table__.primary_key.columns]
    assert pk == ["icao24", "time"]  # a hypertable's unique keys must include the time column


def test_spatial_columns_have_gist_indexes():
    for table, column in [("aircraft_current", "geom"), ("geofences", "geom")]:
        indexes = Base.metadata.tables[table].indexes
        gist = [i for i in indexes
                if i.dialect_options["postgresql"]["using"] == "gist"
                and [c.name for c in i.columns] == [column]]
        assert gist, f"{table}.{column} needs a GiST index"


def test_every_table_compiles_for_postgres():
    dialect = postgresql.dialect()
    for table in Base.metadata.sorted_tables:
        assert str(CreateTable(table).compile(dialect=dialect))
        for index in table.indexes:
            assert str(CreateIndex(index).compile(dialect=dialect))


def test_event_types_are_enforced_in_the_database():
    sql = str(CreateTable(Base.metadata.tables["events"]).compile(dialect=postgresql.dialect()))
    for event_type in EVENT_TYPES:
        assert f"'{event_type}'" in sql


def test_migration_generates_expected_sql_offline():
    cfg = Config(str(ROOT / "alembic.ini"))
    cfg.set_main_option("script_location", str(ROOT / "migrations"))
    cfg.output_buffer = StringIO()
    command.upgrade(cfg, "head", sql=True)
    sql = cfg.output_buffer.getvalue()

    assert "CREATE EXTENSION IF NOT EXISTS postgis" in sql
    assert "CREATE EXTENSION IF NOT EXISTS timescaledb" in sql
    assert "create_hypertable('aircraft_positions'" in sql
    assert "add_compression_policy" in sql
    assert "add_retention_policy" in sql
    assert "USING gist (geom)" in sql
    # extensions must exist before any table that uses them
    postgis_at = sql.index("CREATE EXTENSION IF NOT EXISTS postgis")
    assert postgis_at < sql.index("CREATE TABLE aircraft_current")
    # the hypertable conversion must come after its table
    assert sql.index("CREATE TABLE aircraft_positions") < sql.index("create_hypertable")
# ADR 0002: History as plain columns, live state as PostGIS geometry

**Status:** accepted

## Context
Two very different access patterns share the same data:
1. **History**: append-only, very large, queried by aircraft and time range.
2. **Live picture**: one row per aircraft, queried constantly by area ("what is in this box?")
   and by proximity, and checked against geofence polygons.

## Decision
- `aircraft_positions` is a TimescaleDB hypertable with plain `latitude` / `longitude`
  columns, compressed per aircraft after 2 days and dropped after 30 days.
- `aircraft_current` is a small, regular table with a PostGIS `geometry(Point, 4326)` column
  and a GiST index, upserted on every new position.
- `geofences.geom` is a PostGIS polygon with a GiST index.
- The primary key `(icao24, time)` on history is the idempotency key: writers use
  `INSERT ... ON CONFLICT DO NOTHING`, so duplicate deliveries are harmless.
- `events.dedupe_key` is unique, so a detector can be replayed without duplicating events.

## Why
- Numeric columns compress far better than geometry and keep the hot insert path cheap.
  Spatial work on history is rare and can build geometry on the fly.
- The live table is small (roughly the number of aircraft currently flying), so a spatial
  index there is cheap and makes bounding-box queries fast.
- No foreign key from history to `aircraft`: it would slow the hottest write path. The storage
  writer upserts the aircraft row first instead.

## Consequences
- Historical spatial queries (for example "everything that crossed this polygon last week")
  scan and filter instead of using an index. Acceptable for now; a generated geometry
  column or H3 cell column can be added later with a new migration.
- Retention is a policy decision (30 days here), easy to change in a later migration.
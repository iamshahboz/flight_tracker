from datetime import datetime

from sqlalchemy.ext.asyncio import AsyncSession

from skywatch.api import queries
from skywatch.api.queries import BBox


class AircraftRepository:
    """All database reads the API needs. Routes depend on this, not on SQLAlchemy."""

    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def _rows(self, statement) -> list[dict]:
        result = await self._session.execute(statement)
        return [dict(row._mapping) for row in result]

    async def current_in_bbox(
        self, bbox: BBox | None, since: datetime, limit: int, on_ground: bool | None
    ) -> list[dict]:
        return await self._rows(queries.current_in_bbox(bbox, since, limit, on_ground))

    async def current_nearby(
        self, lat: float, lon: float, radius_km: float, since: datetime, limit: int
    ) -> list[dict]:
        return await self._rows(queries.current_nearby(lat, lon, radius_km, since, limit))

    async def current_one(self, icao24: str) -> dict | None:
        rows = await self._rows(queries.current_one(icao24))
        return rows[0] if rows else None

    async def aircraft_exists(self, icao24: str) -> bool:
        return bool(await self._rows(queries.aircraft_exists(icao24)))

    async def history(
        self, icao24: str, start: datetime, end: datetime, limit: int, newest_first: bool
    ) -> list[dict]:
        return await self._rows(queries.history(icao24, start, end, limit, newest_first))

    async def trail_points(self, icao24: str, start: datetime, limit: int) -> list[dict]:
        return await self._rows(queries.trail_points(icao24, start, limit))

    async def stats(self, since: datetime) -> dict:
        rows = await self._rows(queries.stats(since))
        return rows[0]
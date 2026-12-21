from collections.abc import Iterator

from skywatch.storage.batch import BatchPlan
from skywatch.storage.statements import insert_positions, upsert_aircraft, upsert_current

CHUNK = 500  # rows per statement: keeps each well under PostgreSQL's 32,767-parameter limit


def chunks(rows: list[dict], size: int = CHUNK) -> Iterator[list[dict]]:
    for start in range(0, len(rows), size):
        yield rows[start : start + size]


class PostgresStore:
    def __init__(self, session_factory) -> None:
        self._session_factory = session_factory

    async def write(self, plan: BatchPlan) -> int:
        """Write a whole batch in ONE transaction; returns how many history rows were new.

        Order matters: aircraft first, because aircraft_current has a foreign key to it."""
        if plan.empty:
            return 0
        inserted = 0
        async with self._session_factory() as session, session.begin():
            for part in chunks(plan.aircraft):
                await session.execute(upsert_aircraft(part))
            for part in chunks(plan.positions):
                result = await session.execute(insert_positions(part))
                inserted += result.rowcount
            for part in chunks(plan.current):
                await session.execute(upsert_current(part))
        return inserted
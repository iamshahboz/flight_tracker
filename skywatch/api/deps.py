from collections.abc import AsyncIterator
from datetime import UTC, datetime

from fastapi import Depends
from sqlalchemy.ext.asyncio import AsyncSession

from skywatch.api.repository import AircraftRepository
from skywatch.db import SessionLocal


async def get_session() -> AsyncIterator[AsyncSession]:
    async with SessionLocal() as session:  # read-only: nothing to commit
        yield session


def get_repository(session: AsyncSession = Depends(get_session)) -> AircraftRepository:
    return AircraftRepository(session)


def get_now() -> datetime:
    """A dependency so tests can freeze the clock."""
    return datetime.now(UTC)
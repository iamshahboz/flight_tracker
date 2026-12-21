from datetime import UTC, datetime, timedelta
from typing import Literal

from fastapi import APIRouter, Depends, HTTPException, Path, Query

from skywatch.api import schemas
from skywatch.api.deps import get_now, get_repository
from skywatch.api.queries import BBox
from skywatch.api.repository import AircraftRepository

router = APIRouter(prefix="/v1", tags=["aircraft"])

ICAO24 = Path(pattern=r"^[0-9a-fA-F]{6}$", description="6-digit hex aircraft address")
ACTIVE_WINDOW_S = 300
MAX_HISTORY_WINDOW = timedelta(days=7)
MAX_TRAIL_FETCH = 5000


def parse_bbox(
    bbox: str | None = Query(
        None,
        description="west,south,east,north in degrees (the order Leaflet and GeoJSON use). "
        "Omit for the whole world. Boxes crossing the antimeridian are not supported.",
        examples=["5.9,45.8,10.5,47.8"],
    ),
) -> BBox | None:
    if bbox is None:
        return None
    try:
        west, south, east, north = (float(part) for part in bbox.split(","))
    except ValueError:
        raise HTTPException(422, "bbox must be four numbers: west,south,east,north") from None
    if not (-180 <= west < east <= 180 and -90 <= south < north <= 90):
        raise HTTPException(
            422, "bbox needs -180<=west<east<=180 and -90<=south<north<=90"
        )
    return (west, south, east, north)


def as_utc(value: datetime) -> datetime:
    return value.replace(tzinfo=UTC) if value.tzinfo is None else value.astimezone(UTC)


def aircraft_out(row: dict, now: datetime) -> dict:
    age = max((now - row["time"]).total_seconds(), 0.0)
    return {**row, "age_s": round(age, 1)}


def downsample(items: list, target: int) -> list:
    """Keep `target` evenly spread items, always including the first and the last."""
    if len(items) <= target:
        return items
    step = (len(items) - 1) / (target - 1)
    return [items[round(i * step)] for i in range(target)]


@router.get("/aircraft", response_model=schemas.FeatureCollection)
async def list_aircraft(
    bbox: BBox | None = Depends(parse_bbox),
    max_age_s: int = Query(300, ge=10, le=3600, description="ignore positions older than this"),
    limit: int = Query(1000, ge=1, le=5000),
    on_ground: bool | None = Query(None),
    repo: AircraftRepository = Depends(get_repository),
    now: datetime = Depends(get_now),
):
    """Live aircraft as GeoJSON, ready for a map. Newest positions first."""
    since = now - timedelta(seconds=max_age_s)
    rows = await repo.current_in_bbox(bbox, since, limit + 1, on_ground)
    truncated = len(rows) > limit
    features = []
    for row in rows[:limit]:
        props = aircraft_out(row, now)
        lat, lon = props.pop("latitude"), props.pop("longitude")
        features.append(
            schemas.Feature(
                geometry={"type": "Point", "coordinates": [lon, lat]}, properties=props
            )
        )
    return schemas.FeatureCollection(count=len(features), truncated=truncated, features=features)


# Declared before "/aircraft/{icao24}" so that "nearby" is never read as an aircraft address.
@router.get("/aircraft/nearby", response_model=schemas.NearbyList)
async def aircraft_nearby(
    lat: float = Query(..., ge=-90, le=90),
    lon: float = Query(..., ge=-180, le=180),
    radius_km: float = Query(50, gt=0, le=500),
    max_age_s: int = Query(300, ge=10, le=3600),
    limit: int = Query(100, ge=1, le=500),
    repo: AircraftRepository = Depends(get_repository),
    now: datetime = Depends(get_now),
):
    """Aircraft within a radius of a point, nearest first."""
    rows = await repo.current_nearby(
        lat, lon, radius_km, now - timedelta(seconds=max_age_s), limit + 1
    )
    out = [
        schemas.NearbyOut(
            **aircraft_out({k: v for k, v in row.items() if k != "distance_m"}, now),
            distance_km=round(row["distance_m"] / 1000.0, 2),
        )
        for row in rows[:limit]
    ]
    return schemas.NearbyList(count=len(out), truncated=len(rows) > limit, aircraft=out)


@router.get("/aircraft/{icao24}", response_model=schemas.AircraftOut)
async def get_aircraft(
    icao24: str = ICAO24,
    repo: AircraftRepository = Depends(get_repository),
    now: datetime = Depends(get_now),
):
    """The latest known position of one aircraft (check `age_s` for how fresh it is)."""
    row = await repo.current_one(icao24.lower())
    if row is None:
        raise HTTPException(404, f"aircraft {icao24.lower()} not found")
    return aircraft_out(row, now)


async def _require_known(repo: AircraftRepository, icao24: str) -> None:
    if not await repo.aircraft_exists(icao24):
        raise HTTPException(404, f"aircraft {icao24} not found")


@router.get("/aircraft/{icao24}/history", response_model=schemas.HistoryOut)
async def aircraft_history(
    icao24: str = ICAO24,
    start: datetime | None = Query(None, description="default: one hour before `end`"),
    end: datetime | None = Query(None, description="default: now"),
    limit: int = Query(1000, ge=1, le=10_000),
    order: Literal["asc", "desc"] = Query("asc"),
    repo: AircraftRepository = Depends(get_repository),
    now: datetime = Depends(get_now),
):
    """Every stored position of one aircraft in a time window (UTC if no zone is given)."""
    icao24 = icao24.lower()
    end_at = as_utc(end) if end else now
    start_at = as_utc(start) if start else end_at - timedelta(hours=1)
    if start_at >= end_at:
        raise HTTPException(422, "start must be before end")
    if end_at - start_at > MAX_HISTORY_WINDOW:
        raise HTTPException(422, "the window may be at most 7 days")
    await _require_known(repo, icao24)

    rows = await repo.history(icao24, start_at, end_at, limit + 1, order == "desc")
    return schemas.HistoryOut(
        icao24=icao24, start=start_at, end=end_at, count=min(len(rows), limit),
        truncated=len(rows) > limit, positions=rows[:limit],
    )  # fmt: skip


@router.get("/aircraft/{icao24}/trail", response_model=schemas.Feature)
async def aircraft_trail(
    icao24: str = ICAO24,
    minutes: int = Query(30, ge=1, le=360),
    max_points: int = Query(500, ge=2, le=2000),
    repo: AircraftRepository = Depends(get_repository),
    now: datetime = Depends(get_now),
):
    """The recent path of one aircraft as a GeoJSON LineString, oldest point first."""
    icao24 = icao24.lower()
    await _require_known(repo, icao24)
    since = now - timedelta(minutes=minutes)
    newest_first = await repo.trail_points(icao24, since, MAX_TRAIL_FETCH)
    points = list(reversed(newest_first))
    kept = downsample(points, max_points)
    return schemas.Feature(
        geometry=(
            {"type": "LineString", "coordinates": [[p["longitude"], p["latitude"]] for p in kept]}
            if len(kept) >= 2
            else None  # a LineString needs two points
        ),
        properties={
            "icao24": icao24,
            "points": len(kept),
            "available_points": len(points),
            "start": points[0]["time"].isoformat() if points else None,
            "end": points[-1]["time"].isoformat() if points else None,
        },
    )


@router.get("/stats", response_model=schemas.StatsOut)
async def stats(
    repo: AircraftRepository = Depends(get_repository),
    now: datetime = Depends(get_now),
):
    """How much the system currently knows."""
    row = await repo.stats(now - timedelta(seconds=ACTIVE_WINDOW_S))
    return schemas.StatsOut(**row, active_window_s=ACTIVE_WINDOW_S)
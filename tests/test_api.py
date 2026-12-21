from datetime import UTC, datetime, timedelta

import pytest
from fastapi.testclient import TestClient
from sqlalchemy.dialects import postgresql

from skywatch.api import queries
from skywatch.api.deps import get_now, get_repository
from skywatch.api.routes import downsample
from skywatch.main import app

NOW = datetime(2026, 12, 21, 12, 0, 0, tzinfo=UTC)


def current_row(icao24="4b1814", seconds_old=30, **changes):
    row = {
        "icao24": icao24, "callsign": "SWR1", "origin_country": "Switzerland",
        "time": NOW - timedelta(seconds=seconds_old), "latitude": 47.45, "longitude": 8.55,
        "baro_altitude_m": 3000.0, "geo_altitude_m": 3100.0, "velocity_ms": 200.0,
        "heading_deg": 90.0, "vertical_rate_ms": 0.0, "on_ground": False, "squawk": "1000",
    }  # fmt: skip
    return {**row, **changes}


class FakeRepo:
    def __init__(self, **data):
        self.data = data
        self.calls = []

    async def current_in_bbox(self, bbox, since, limit, on_ground):
        self.calls.append(("bbox", bbox, since, limit, on_ground))
        return self.data.get("current", [])[:limit]

    async def current_nearby(self, lat, lon, radius_km, since, limit):
        self.calls.append(("nearby", lat, lon, radius_km, limit))
        return self.data.get("nearby", [])[:limit]

    async def current_one(self, icao24):
        return next((r for r in self.data.get("current", []) if r["icao24"] == icao24), None)

    async def aircraft_exists(self, icao24):
        return icao24 in self.data.get("known", [])

    async def history(self, icao24, start, end, limit, newest_first):
        self.calls.append(("history", start, end, limit, newest_first))
        return self.data.get("history", [])[:limit]

    async def trail_points(self, icao24, start, limit):
        self.calls.append(("trail", start, limit))
        return self.data.get("trail", [])

    async def stats(self, since):
        return self.data["stats"]


@pytest.fixture
def make_client():
    def build(**data):
        repo = FakeRepo(**data)
        app.dependency_overrides[get_repository] = lambda: repo
        app.dependency_overrides[get_now] = lambda: NOW
        return TestClient(app), repo

    yield build
    app.dependency_overrides.clear()


# --- /v1/aircraft ---------------------------------------------------------------------


def test_aircraft_is_geojson_with_lon_lat_order(make_client):
    client, _ = make_client(current=[current_row()])
    body = client.get("/v1/aircraft").json()

    assert body["type"] == "FeatureCollection" and body["count"] == 1
    feature = body["features"][0]
    assert feature["geometry"] == {"type": "Point", "coordinates": [8.55, 47.45]}  # lon first
    assert feature["properties"]["icao24"] == "4b1814"
    assert feature["properties"]["age_s"] == 30.0
    assert "latitude" not in feature["properties"]


def test_bbox_and_freshness_reach_the_query(make_client):
    client, repo = make_client(current=[])
    client.get("/v1/aircraft?bbox=5.9,45.8,10.5,47.8&max_age_s=120&limit=10&on_ground=false")
    _, bbox, since, limit, on_ground = repo.calls[0]
    assert bbox == (5.9, 45.8, 10.5, 47.8)
    assert since == NOW - timedelta(seconds=120)
    assert limit == 11  # one extra row is fetched to detect truncation
    assert on_ground is False


def test_truncation_is_reported(make_client):
    rows = [current_row(f"{i:06x}") for i in range(5)]
    client, _ = make_client(current=rows)
    body = client.get("/v1/aircraft?limit=3").json()
    assert body["count"] == 3 and body["truncated"] is True
    assert client.get("/v1/aircraft?limit=5").json()["truncated"] is False


@pytest.mark.parametrize(
    "bbox",
    ["1,2,3", "a,b,c,d", "10,0,5,10", "0,10,5,5", "-200,0,10,10", "0,-95,10,10", "5,5,5,6"],
)
def test_bad_bbox_is_rejected(make_client, bbox):
    client, _ = make_client()
    assert client.get("/v1/aircraft", params={"bbox": bbox}).status_code == 422


@pytest.mark.parametrize("query", ["limit=0", "limit=99999", "max_age_s=1", "max_age_s=99999"])
def test_out_of_range_parameters_are_rejected(make_client, query):
    client, _ = make_client()
    assert client.get(f"/v1/aircraft?{query}").status_code == 422


# --- /v1/aircraft/nearby --------------------------------------------------------------


def test_nearby_reports_distance_in_km(make_client):
    near = {**current_row(), "distance_m": 12345.6}
    client, _ = make_client(nearby=[near])
    body = client.get("/v1/aircraft/nearby?lat=47.4&lon=8.5&radius_km=50").json()
    assert body["count"] == 1
    assert body["aircraft"][0]["distance_km"] == 12.35


def test_nearby_is_not_mistaken_for_an_aircraft_address(make_client):
    client, _ = make_client()
    response = client.get("/v1/aircraft/nearby", params={"lat": 1, "lon": 1})
    assert response.status_code == 200


@pytest.mark.parametrize(
    "query",
    [
        "lat=91&lon=0",
        "lat=0&lon=181",
        "lat=0&lon=0&radius_km=0",
        "lat=0&lon=0&radius_km=900",
        "lat=0",
    ],
)
def test_nearby_validates_input(make_client, query):
    client, _ = make_client()
    assert client.get(f"/v1/aircraft/nearby?{query}").status_code == 422


# --- /v1/aircraft/{icao24} ------------------------------------------------------------


def test_single_aircraft(make_client):
    client, _ = make_client(current=[current_row(seconds_old=90)])
    body = client.get("/v1/aircraft/4B1814").json()  # upper case is accepted
    assert body["icao24"] == "4b1814" and body["age_s"] == 90.0


def test_unknown_aircraft_is_404_and_bad_address_is_422(make_client):
    client, _ = make_client(current=[])
    assert client.get("/v1/aircraft/ffffff").status_code == 404
    assert client.get("/v1/aircraft/not-hex").status_code == 422


# --- history --------------------------------------------------------------------------


def position(seconds):
    return {
        "time": NOW - timedelta(seconds=seconds), "callsign": "SWR1", "latitude": 47.0,
        "longitude": 8.0, "baro_altitude_m": 1.0, "geo_altitude_m": None, "velocity_ms": 1.0,
        "heading_deg": 1.0, "vertical_rate_ms": None, "on_ground": False, "squawk": None,
    }  # fmt: skip


def test_history_defaults_to_the_last_hour(make_client):
    client, repo = make_client(known=["4b1814"], history=[position(60), position(30)])
    body = client.get("/v1/aircraft/4b1814/history").json()

    assert body["count"] == 2 and body["truncated"] is False
    _, start, end, limit, newest_first = repo.calls[0]
    assert end == NOW and start == NOW - timedelta(hours=1)
    assert limit == 1001 and newest_first is False


def test_history_naive_times_are_treated_as_utc_and_order_is_passed(make_client):
    client, repo = make_client(known=["4b1814"], history=[])
    client.get(
        "/v1/aircraft/4b1814/history"
        "?start=2026-12-21T10:00:00&end=2026-12-21T11:00:00&order=desc"
    )
    _, start, end, _, newest_first = repo.calls[0]
    assert start == datetime(2026, 12, 21, 10, tzinfo=UTC)
    assert end == datetime(2026, 12, 21, 11, tzinfo=UTC)
    assert newest_first is True


def test_history_rejects_bad_windows_and_unknown_aircraft(make_client):
    client, _ = make_client(known=["4b1814"])
    base = "/v1/aircraft/4b1814/history"
    backwards = f"{base}?start=2026-12-21T11:00:00Z&end=2026-12-21T10:00:00Z"
    too_wide = f"{base}?start=2026-01-01T00:00:00Z&end=2026-12-21T00:00:00Z"
    assert client.get(backwards).status_code == 422
    assert client.get(too_wide).status_code == 422
    assert client.get("/v1/aircraft/ffffff/history").status_code == 404


def test_history_truncation(make_client):
    client, _ = make_client(known=["4b1814"], history=[position(i) for i in range(5)])
    assert client.get("/v1/aircraft/4b1814/history?limit=3").json()["truncated"] is True


# --- trail ----------------------------------------------------------------------------


def trail_point(seconds, lon):
    return {"time": NOW - timedelta(seconds=seconds), "latitude": 47.0, "longitude": lon}


def test_trail_is_a_linestring_oldest_first(make_client):
    newest_first = [trail_point(10, 3.0), trail_point(20, 2.0), trail_point(30, 1.0)]
    client, _ = make_client(known=["4b1814"], trail=newest_first)
    body = client.get("/v1/aircraft/4b1814/trail").json()

    assert body["geometry"]["type"] == "LineString"
    assert [c[0] for c in body["geometry"]["coordinates"]] == [1.0, 2.0, 3.0]
    assert body["properties"]["points"] == 3


def test_trail_with_too_few_points_has_no_geometry(make_client):
    client, _ = make_client(known=["4b1814"], trail=[trail_point(10, 1.0)])
    body = client.get("/v1/aircraft/4b1814/trail").json()
    assert body["geometry"] is None and body["properties"]["available_points"] == 1


def test_trail_is_downsampled_but_keeps_both_ends(make_client):
    points = [trail_point(1000 - i, float(i)) for i in range(1000)][::-1]  # newest first
    client, _ = make_client(known=["4b1814"], trail=points)
    body = client.get("/v1/aircraft/4b1814/trail?max_points=50").json()
    coords = body["geometry"]["coordinates"]
    assert len(coords) == 50 and coords[0][0] == 0.0 and coords[-1][0] == 999.0
    assert body["properties"]["available_points"] == 1000


def test_downsample_helper():
    assert downsample([1, 2, 3], 5) == [1, 2, 3]
    picked = downsample(list(range(100)), 10)
    assert len(picked) == 10 and picked[0] == 0 and picked[-1] == 99


def test_trail_unknown_aircraft(make_client):
    client, _ = make_client(known=[])
    assert client.get("/v1/aircraft/4b1814/trail").status_code == 404


# --- stats and failure handling -------------------------------------------------------


def test_stats(make_client):
    client, _ = make_client(
        stats={"active_aircraft": 120, "known_aircraft": 900, "latest_position_at": NOW}
    )
    body = client.get("/v1/stats").json()
    assert body["active_aircraft"] == 120 and body["active_window_s"] == 300


def test_database_failure_is_a_503_without_details(make_client):
    from sqlalchemy.exc import OperationalError

    client, repo = make_client()

    async def broken(*args):
        raise OperationalError("SELECT secret", {}, Exception("password=hunter2"))

    repo.current_in_bbox = broken
    response = TestClient(app, raise_server_exceptions=False).get("/v1/aircraft")
    assert response.status_code == 503
    assert response.json() == {"detail": "database unavailable"}


# --- the SQL --------------------------------------------------------------------------


def sql(statement) -> str:
    return str(statement.compile(dialect=postgresql.dialect()))


def test_bbox_query_uses_the_spatial_index_operator_and_a_freshness_filter():
    text = sql(queries.current_in_bbox((5.9, 45.8, 10.5, 47.8), NOW, 10, None))
    assert "ST_Intersects(aircraft_current.geom, ST_MakeEnvelope(" in text
    assert "aircraft_current.time >=" in text and "ORDER BY aircraft_current.time DESC" in text
    assert "JOIN aircraft ON" in text


def test_nearby_query_filters_by_box_first_then_exact_distance():
    text = sql(queries.current_nearby(47.4, 8.5, 50, NOW, 10))
    assert text.index("ST_Intersects") < text.index("ST_DWithin")
    assert "ST_Distance(geography(aircraft_current.geom)" in text
    assert "ORDER BY distance_m" in text


def test_expanded_box_contains_the_circle():
    west, south, east, north = queries.expand_to_box(47.0, 8.0, 111.32)
    assert south == pytest.approx(46.0) and north == pytest.approx(48.0)
    assert east - 8.0 > 1.0  # longitude degrees are shorter at this latitude
    assert queries.expand_to_box(89.9, 0, 500)[0] >= -180  # near the pole it stays valid


def test_history_query_is_time_bounded_for_chunk_exclusion():
    text = sql(queries.history("4b1814", NOW - timedelta(hours=1), NOW, 10, False))
    assert "aircraft_positions.time >=" in text and "aircraft_positions.time <=" in text
    assert "ORDER BY aircraft_positions.time ASC" in text
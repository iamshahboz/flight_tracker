import asyncio
import json

import pytest
from fastapi.testclient import TestClient

from skywatch.live.hub import (
    LiveHub,
    TooManySubscribers,
    event_stream,
    format_sse,
    in_bbox,
)
from skywatch.live.listener import decode_position, run_forever
from skywatch.live.routes import get_hub
from skywatch.main import app


def event(icao24="4b1814", lat=47.0, lon=8.0, **changes):
    return {
        "icao24": icao24, "callsign": "SWR1", "latitude": lat, "longitude": lon,
        "altitude_m": 3000.0, "heading_deg": 90.0, "velocity_ms": 200.0,
        "on_ground": False, "time": "2026-12-21T12:00:00Z", **changes,
    }  # fmt: skip


def drain(subscription):
    items = []
    while not subscription.queue.empty():
        items.append(subscription.queue.get_nowait())
    return items


# --- hub ------------------------------------------------------------------------------


def test_in_bbox():
    box = (5.0, 45.0, 10.0, 48.0)
    assert in_bbox(box, 47.0, 8.0)
    assert in_bbox(box, 45.0, 5.0)  # the edges count
    assert not in_bbox(box, 49.0, 8.0) and not in_bbox(box, 47.0, 11.0)
    assert in_bbox(None, -80.0, 170.0)  # no box means everywhere


def test_subscribers_only_receive_what_is_inside_their_box():
    async def scenario():
        hub = LiveHub()
        swiss = hub.subscribe((5.0, 45.0, 10.0, 48.0))
        world = hub.subscribe(None)
        hub.publish(event("aaaaaa", 47.0, 8.0))
        hub.publish(event("bbbbbb", 10.0, 100.0))
        return [e["icao24"] for e in drain(swiss)], [e["icao24"] for e in drain(world)]

    swiss, world = asyncio.run(scenario())
    assert swiss == ["aaaaaa"] and world == ["aaaaaa", "bbbbbb"]


def test_a_slow_subscriber_loses_its_oldest_updates_and_never_blocks_others():
    async def scenario():
        hub = LiveHub(queue_size=3)
        slow, other = hub.subscribe(None), hub.subscribe(None)
        for i in range(5):
            hub.publish(event(f"{i:06x}"))
        drain_other = drain(other)
        return hub, slow, drain(slow), drain_other

    hub, slow, kept, _ = asyncio.run(scenario())
    assert [e["icao24"] for e in kept] == ["000002", "000003", "000004"]  # newest three
    assert slow.dropped == 2 and hub.stats.dropped == 4  # both queues were size 3


def test_unsubscribe_and_subscriber_limit():
    async def scenario():
        hub = LiveHub(max_subscribers=2)
        first, _ = hub.subscribe(None), hub.subscribe(None)
        with pytest.raises(TooManySubscribers):
            hub.subscribe(None)
        hub.unsubscribe(first)
        hub.subscribe(None)  # a slot is free again
        hub.unsubscribe(first)  # unsubscribing twice is harmless
        return hub.stats.subscribers

    assert asyncio.run(scenario()) == 2


def test_sse_format():
    text = format_sse("position", {"a": 1})
    assert text == 'event: position\ndata: {"a":1}\n\n'


def test_event_stream_sends_hello_events_and_heartbeats():
    async def scenario():
        hub = LiveHub()
        subscription = hub.subscribe(None)
        stream = event_stream(subscription, heartbeat_s=0.05)
        chunks = [await anext(stream)]  # greeting
        chunks.append(await anext(stream))  # nothing published yet: a keep-alive
        hub.publish(event())
        chunks.append(await anext(stream))
        await stream.aclose()
        return chunks

    greeting, keepalive, position = asyncio.run(scenario())
    assert greeting.startswith("retry: 3000") and ": connected" in greeting
    assert keepalive == ": keep-alive\n\n"
    assert position.startswith("event: position\n")
    assert json.loads(position.split("data: ")[1])["icao24"] == "4b1814"


# --- listener -------------------------------------------------------------------------


def message(**position):
    base = {
        "icao24": "4b1814", "callsign": "SWR1", "latitude": 47.0, "longitude": 8.0,
        "baro_altitude_m": 3000.0, "geo_altitude_m": None, "velocity_ms": 200.0,
        "heading_deg": 90.0, "on_ground": False, "time": "2026-12-21T12:00:00Z",
    }  # fmt: skip
    return json.dumps({"schema_version": 1, "position": {**base, **position}}).encode()


def test_decode_prefers_geometric_altitude_and_falls_back_to_barometric():
    assert decode_position(message())["altitude_m"] == 3000.0
    assert decode_position(message(geo_altitude_m=3100.0))["altitude_m"] == 3100.0


@pytest.mark.parametrize("value", [None, b"", b"{nope", b"[]", b'{"position": {}}', b'{"x": 1}'])
def test_decode_rejects_unusable_messages(value):
    assert decode_position(value) is None


class FakeMessage:
    def __init__(self, value):
        self.value = value


class FakeKafkaConsumer:
    def __init__(self, messages, fail_after=True):
        self.messages, self.fail_after = messages, fail_after
        self.started = self.stopped = False

    async def start(self):
        self.started = True

    async def stop(self):
        self.stopped = True

    def __aiter__(self):
        return self._iterate()

    async def _iterate(self):
        for value in self.messages:
            yield FakeMessage(value)
        if self.fail_after:
            raise ConnectionError("broker went away")


def test_listener_feeds_the_hub_and_reconnects_after_a_failure():
    async def scenario():
        hub = LiveHub()
        subscription = hub.subscribe(None)
        consumers = []
        sleeps = []

        def make():
            consumers.append(FakeKafkaConsumer([message(), b"garbage", message(icao24="aaaaaa")]))
            return consumers[-1]

        async def fake_sleep(seconds):
            sleeps.append(seconds)
            if len(sleeps) == 2:
                raise asyncio.CancelledError  # end the test after one reconnect

        with pytest.raises(asyncio.CancelledError):
            await run_forever(hub, make, backoff_s=7, sleep=fake_sleep)
        return drain(subscription), consumers, sleeps

    events, consumers, sleeps = asyncio.run(scenario())
    assert len(consumers) == 2 and all(c.started and c.stopped for c in consumers)
    assert sleeps == [7, 7]
    assert [e["icao24"] for e in events] == ["4b1814", "aaaaaa"] * 2  # garbage skipped


# --- routes ---------------------------------------------------------------------------


@pytest.fixture
def client():
    hub = LiveHub(max_subscribers=1)
    app.dependency_overrides[get_hub] = lambda: hub
    yield TestClient(app), hub
    app.dependency_overrides.clear()


def test_map_page_is_served_and_points_at_the_stream(client):
    response = client[0].get("/map")
    assert response.status_code == 200
    assert response.headers["content-type"].startswith("text/html")
    assert "/v1/stream" in response.text and "leaflet" in response.text.lower()


def test_stream_rejects_a_bad_box(client):
    assert client[0].get("/v1/stream?bbox=1,2,3").status_code == 422


def test_stream_refuses_new_connections_when_full(client):
    test_client, hub = client

    async def fill():
        hub.subscribe(None)

    asyncio.run(fill())
    assert test_client.get("/v1/stream").status_code == 503


def test_stream_stats(client):
    body = client[0].get("/v1/stream/stats").json()
    assert body == {"published": 0, "delivered": 0, "dropped": 0, "subscribers": 0}


def test_live_stream_end_to_end_and_the_subscription_is_released_on_disconnect(monkeypatch):
    """Drive the ASGI app by hand so the 'browser' can close the connection mid-stream."""

    class PrefilledHub(LiveHub):
        def subscribe(self, bbox):
            subscription = super().subscribe(bbox)
            subscription.queue.put_nowait(event("cafe01"))
            return subscription

    import skywatch.live.routes as live_routes

    monkeypatch.setattr(live_routes, "HEARTBEAT_S", 0.05)
    hub = PrefilledHub()
    sent: list[dict] = []

    async def scenario():
        disconnect = asyncio.Event()
        first_call = True

        async def receive():
            nonlocal first_call
            if first_call:
                first_call = False
                return {"type": "http.request", "body": b"", "more_body": False}
            await disconnect.wait()
            return {"type": "http.disconnect"}

        async def send(message):
            sent.append(message)
            if b"event: position" in message.get("body", b""):
                disconnect.set()  # the browser has what it wanted and closes the tab

        scope = {
            "type": "http", "asgi": {"version": "3.0", "spec_version": "2.4"},
            "http_version": "1.1", "method": "GET", "scheme": "http", "path": "/v1/stream",
            "raw_path": b"/v1/stream", "query_string": b"bbox=5,45,10,48", "root_path": "",
            "headers": [], "client": ("test", 1), "server": ("test", 80),
        }  # fmt: skip
        await asyncio.wait_for(app(scope, receive, send), timeout=5)

    app.dependency_overrides[get_hub] = lambda: hub
    try:
        asyncio.run(scenario())
    finally:
        app.dependency_overrides.clear()

    start = next(m for m in sent if m["type"] == "http.response.start")
    headers = {k.decode(): v.decode() for k, v in start["headers"]}
    assert headers["content-type"].startswith("text/event-stream")
    body = b"".join(m.get("body", b"") for m in sent if m["type"] == "http.response.body")
    assert b'"icao24":"cafe01"' in body
    assert hub.stats.subscribers == 0  # the subscription was released
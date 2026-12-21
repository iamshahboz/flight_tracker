"""In-memory fan-out from the position stream to connected browsers.

Each browser subscribes with the box it is looking at and receives only the aircraft inside
it. Every subscriber has a bounded queue: if a browser is too slow, its OLDEST updates are
dropped, because a live map only cares about the newest position and one slow client must
never hold up the others."""
import asyncio
import json
from collections.abc import AsyncIterator
from dataclasses import dataclass, field

BBox = tuple[float, float, float, float]  # west, south, east, north


class TooManySubscribers(Exception):
    pass


def in_bbox(bbox: BBox | None, latitude: float, longitude: float) -> bool:
    if bbox is None:
        return True
    west, south, east, north = bbox
    return south <= latitude <= north and west <= longitude <= east


@dataclass(eq=False)  # compared by identity, so it can live in a set
class Subscription:
    bbox: BBox | None
    queue: asyncio.Queue
    dropped: int = 0


@dataclass
class HubStats:
    published: int = 0
    delivered: int = 0
    dropped: int = 0
    subscribers: int = field(default=0)


class LiveHub:
    def __init__(self, max_subscribers: int = 100, queue_size: int = 1000) -> None:
        self._subscriptions: set[Subscription] = set()
        self._max_subscribers = max_subscribers
        self._queue_size = queue_size
        self.stats = HubStats()

    def subscribe(self, bbox: BBox | None) -> Subscription:
        if len(self._subscriptions) >= self._max_subscribers:
            raise TooManySubscribers
        subscription = Subscription(bbox, asyncio.Queue(maxsize=self._queue_size))
        self._subscriptions.add(subscription)
        self.stats.subscribers = len(self._subscriptions)
        return subscription

    def unsubscribe(self, subscription: Subscription) -> None:
        self._subscriptions.discard(subscription)
        self.stats.subscribers = len(self._subscriptions)

    def publish(self, event: dict) -> None:
        """Hand one position to every interested subscriber. Never blocks."""
        self.stats.published += 1
        for subscription in self._subscriptions:
            if not in_bbox(subscription.bbox, event["latitude"], event["longitude"]):
                continue
            if subscription.queue.full():
                subscription.queue.get_nowait()  # drop the oldest, keep the newest
                subscription.dropped += 1
                self.stats.dropped += 1
            subscription.queue.put_nowait(event)
            self.stats.delivered += 1


def format_sse(event_name: str, data: dict) -> str:
    return f"event: {event_name}\ndata: {json.dumps(data, separators=(',', ':'))}\n\n"


async def event_stream(subscription: Subscription, heartbeat_s: float = 15.0) -> AsyncIterator[str]:
    """The text a browser's EventSource reads. Comments (lines starting with ':') are ignored
    by the browser but keep the connection from being closed by idle proxies."""
    yield "retry: 3000\n: connected\n\n"
    while True:
        try:
            event = await asyncio.wait_for(subscription.queue.get(), heartbeat_s)
        except TimeoutError:
            yield ": keep-alive\n\n"
            continue
        yield format_sse("position", event)
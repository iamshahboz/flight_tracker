import asyncio
import json
from datetime import UTC, datetime, timedelta

from skywatch.opensky.client import StatesResult
from skywatch.opensky.parser import parse_states
from skywatch.services.normalizer import (
    Accepted,
    Normalizer,
    RawRecord,
    RedisDedupe,
    Rejected,
    dedupe_key,
    normalize,
)
from skywatch.streaming.producer import build_envelope
from tests.test_opensky_parser import SAMPLE

FETCHED = datetime.fromtimestamp(1766000020, tz=UTC)
PARSED = parse_states(SAMPLE)
RESULT = StatesResult(PARSED.api_time, PARSED.states, 0, 0, 0, 1, 3000)


def envelope(index=0, **state_changes):
    env = build_envelope("alps", RESULT, PARSED.states[index], FETCHED)
    env["state"].update(state_changes)
    return env


def record(env=None, *, key="auto", offset=0, raw=None):
    env = env if env is not None else envelope()
    value = raw if raw is not None else json.dumps(env).encode()
    if key == "auto":
        key = env["state"]["icao24"].encode() if isinstance(env, dict) else None
    return RawRecord("flights.raw", 0, offset, key, value)


def test_a_good_message_is_accepted():
    outcome = normalize(record())
    assert isinstance(outcome, Accepted)
    assert outcome.region == "alps"
    assert outcome.position.icao24 == "4b1814"


def test_callsign_and_heading_are_cleaned():
    outcome = normalize(record(envelope(callsign="  swr123 ", heading_deg=725.0)))
    assert outcome.position.callsign == "SWR123"
    assert outcome.position.heading_deg == 5.0


def test_blank_callsign_becomes_none():
    assert normalize(record(envelope(callsign="   "))).position.callsign is None


def reason(rec):
    outcome = normalize(rec)
    assert isinstance(outcome, Rejected), outcome
    return outcome.reason


def test_rejections_name_their_reason():
    assert reason(RawRecord("t", 0, 0, b"x", None)) == "empty_message"
    assert reason(record(raw=b"{not json")) == "invalid_json"
    assert reason(record(raw=b"[1,2]", key=b"x")) == "bad_envelope"
    assert reason(record(raw=b"\xff\xfe", key=b"x")) == "invalid_json"

    bad_version = envelope()
    bad_version["schema_version"] = 99
    assert reason(record(bad_version)) == "unsupported_schema"

    no_region = envelope()
    del no_region["region"]
    assert reason(record(no_region)) == "bad_envelope"

    naive_time = envelope()
    naive_time["fetched_at"] = "2025-12-17T20:00:00"
    assert reason(record(naive_time)) == "bad_envelope"

    assert reason(record(envelope(latitude=123.0))) == "invalid_state"
    assert reason(record(envelope(icao24="zzzzzz"))) == "invalid_state"


def test_key_must_match_the_aircraft():
    assert reason(record(key=b"ffffff")) == "key_mismatch"


def test_time_sanity_checks():
    future = (FETCHED + timedelta(minutes=5)).isoformat()
    old = (FETCHED - timedelta(minutes=30)).isoformat()
    assert reason(record(envelope(time=future))) == "future_timestamp"
    assert reason(record(envelope(time=old))) == "too_old"


def test_physical_sanity_checks():
    assert reason(record(envelope(velocity_ms=900.0))) == "implausible_speed"
    assert reason(record(envelope(velocity_ms=-5.0))) == "implausible_speed"
    assert reason(record(envelope(baro_altitude_m=90000.0))) == "implausible_altitude"
    assert reason(record(envelope(geo_altitude_m=-9000.0))) == "implausible_altitude"


class FakeSink:
    def __init__(self, fail=False):
        self.items = []
        self.fail = fail

    async def send_all(self, items):
        if self.fail:
            raise ConnectionError("broker down")
        self.items.extend(items)


class FakeDedupe:
    def __init__(self):
        self.seen = set()
        self.marked = []

    async def unseen(self, keys):
        return {k for k in keys if k not in self.seen}

    async def mark(self, keys):
        self.seen.update(keys)
        self.marked.append(list(keys))


def make(sink=None, dedupe=None):
    sink = sink or FakeSink()
    dedupe = dedupe or FakeDedupe()
    return Normalizer(sink, dedupe, "pos", "dlq", clock=lambda: FETCHED), sink, dedupe


def run(normalizer, records):
    asyncio.run(normalizer.process_batch(records))


def topics(sink):
    return [t for t, _, _ in sink.items]


def test_good_messages_go_to_positions_and_bad_ones_to_the_dlq():
    normalizer, sink, _ = make()
    good = record(offset=1)
    bad = record(raw=b"nonsense", key=b"k", offset=2)
    run(normalizer, [good, bad])

    assert sorted(topics(sink)) == ["dlq", "pos"]
    out = json.loads(next(v for t, _, v in sink.items if t == "pos"))
    assert out["position"]["icao24"] == "4b1814" and out["region"] == "alps"
    dead = json.loads(next(v for t, _, v in sink.items if t == "dlq"))
    assert dead["reason"] == "invalid_json"
    assert dead["source"] == {"topic": "flights.raw", "partition": 0, "offset": 2}
    assert dead["original_b64"] == "bm9uc2Vuc2U="  # "nonsense", recoverable for a replay
    assert normalizer.stats.rejected == {"invalid_json": 1}


def test_output_is_keyed_by_icao24():
    normalizer, sink, _ = make()
    run(normalizer, [record()])
    assert sink.items[0][1] == b"4b1814"


def test_duplicate_in_the_same_batch_is_dropped():
    normalizer, sink, _ = make()
    run(normalizer, [record(offset=1), record(offset=2)])
    assert topics(sink) == ["pos"]
    assert normalizer.stats.duplicates == 1


def test_duplicate_from_an_earlier_batch_is_dropped():
    normalizer, sink, _ = make()
    run(normalizer, [record(offset=1)])
    run(normalizer, [record(offset=2)])
    assert topics(sink) == ["pos"]
    assert normalizer.stats.published == 1 and normalizer.stats.duplicates == 1


def test_a_newer_report_of_the_same_aircraft_is_not_a_duplicate():
    normalizer, sink, _ = make()
    later = (PARSED.states[0].time + timedelta(seconds=10)).isoformat()
    run(normalizer, [record(offset=1), record(envelope(time=later), offset=2)])
    assert topics(sink) == ["pos", "pos"]


def test_failed_write_is_not_marked_as_seen_so_the_retry_succeeds():
    dedupe = FakeDedupe()
    broken, _, _ = make(FakeSink(fail=True), dedupe)
    try:
        run(broken, [record()])
    except ConnectionError:
        pass
    assert dedupe.seen == set()  # nothing remembered, nothing lost

    healthy, sink, _ = make(FakeSink(), dedupe)
    run(healthy, [record()])  # the same batch, read again
    assert topics(sink) == ["pos"]


def test_dedupe_key_uses_aircraft_and_report_time():
    state = PARSED.states[0]
    assert dedupe_key(state) == f"skywatch:seen:4b1814:{int(state.time.timestamp())}"


class FakeRedis:
    def __init__(self):
        self.data = {}

    def pipeline(self):
        return FakePipeline(self)


class FakePipeline:
    def __init__(self, redis):
        self.redis, self.ops = redis, []

    def exists(self, key):
        self.ops.append(("exists", key))

    def set(self, key, value, ex=None):
        self.ops.append(("set", key, ex))

    async def execute(self):
        results = []
        for op in self.ops:
            if op[0] == "exists":
                results.append(1 if op[1] in self.redis.data else 0)
            else:
                self.redis.data[op[1]] = op[2]
                results.append(True)
        return results


def test_redis_dedupe_remembers_with_a_time_limit():
    redis = FakeRedis()
    dedupe = RedisDedupe(redis, ttl_s=120)

    async def scenario():
        assert await dedupe.unseen(["a", "b"]) == {"a", "b"}
        await dedupe.mark(["a"])
        assert await dedupe.unseen(["a", "b"]) == {"b"}

    asyncio.run(scenario())
    assert redis.data == {"a": 120}  # expires, so memory stays bounded


class FakeMessage:
    def __init__(self, offset, value, key):
        self.topic, self.partition, self.offset = "flights.raw", 0, offset
        self.value, self.key = value, key


class FakeConsumer:
    """Serves one batch, then stops the loop by raising CancelledError."""

    def __init__(self, messages):
        self.messages = messages
        self.calls = 0
        self.commits = 0
        self.seeks = []

    async def getmany(self, timeout_ms, max_records):
        self.calls += 1
        if self.calls > 2:
            raise asyncio.CancelledError
        # the second call plays the role of re-reading after a rewind
        return {("flights.raw", 0): self.messages}

    async def commit(self):
        self.commits += 1

    def seek(self, tp, offset):
        self.seeks.append((tp, offset))


def test_failed_batch_is_rewound_and_not_committed_then_succeeds():
    from skywatch.services.normalizer import run

    good = record(offset=7)
    messages = [FakeMessage(7, good.value, good.key)]
    consumer = FakeConsumer(messages)
    sink = FakeSink(fail=True)
    normalizer = Normalizer(sink, FakeDedupe(), "pos", "dlq", clock=lambda: FETCHED)

    async def scenario():
        async def heal_after_first_failure():
            while not consumer.seeks:
                await asyncio.sleep(0)
            sink.fail = False

        healer = asyncio.create_task(heal_after_first_failure())
        try:
            await run(consumer, normalizer, 500, retry_wait_s=0)
        except asyncio.CancelledError:
            pass
        await healer

    asyncio.run(scenario())
    assert consumer.seeks == [(("flights.raw", 0), 7)]  # rewound to the batch start
    assert consumer.commits == 1  # committed only after the retry worked
    assert topics(sink) == ["pos"]
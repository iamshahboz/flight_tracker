import asyncio
import json
from datetime import UTC, datetime

import pytest

from skywatch.opensky.client import StatesResult
from skywatch.opensky.parser import parse_states
from skywatch.streaming.producer import SCHEMA_VERSION, PublishError, RawPublisher
from tests.test_opensky_parser import SAMPLE


def make_result(states=None) -> StatesResult:
    parsed = parse_states(SAMPLE)
    return StatesResult(
        api_time=parsed.api_time,
        states=parsed.states if states is None else states,
        skipped_no_position=0,
        skipped_stale=0,
        invalid_rows=0,
        cost=1,
        remaining=3999,
    )


class FakeProducer:
    """Mimics aiokafka: send() returns a future that resolves when the broker acknowledges."""

    def __init__(self, fail_send_at=None, fail_ack_at=None):
        self.sent = []
        self.fail_send_at = fail_send_at
        self.fail_ack_at = fail_ack_at

    async def send(self, topic, value=None, key=None):
        index = len(self.sent)
        if index == self.fail_send_at:
            raise ConnectionError("broker gone")
        self.sent.append({"topic": topic, "value": value, "key": key})
        future = asyncio.get_running_loop().create_future()
        if index == self.fail_ack_at:
            future.set_exception(TimeoutError("no ack"))
        else:
            future.set_result(object())
        return future


def publish(producer, result):
    return asyncio.run(RawPublisher(producer, "flights.raw").publish("alps", result))


def test_one_message_per_aircraft_keyed_by_icao24():
    producer = FakeProducer()
    result = make_result()
    count = publish(producer, result)

    assert count == len(result.states) == len(producer.sent)
    assert {m["key"] for m in producer.sent} == {s.icao24.encode() for s in result.states}
    assert all(m["topic"] == "flights.raw" for m in producer.sent)


def test_envelope_contents():
    producer = FakeProducer()
    publish(producer, make_result())
    message = json.loads(producer.sent[0]["value"])

    assert message["schema_version"] == SCHEMA_VERSION
    assert message["region"] == "alps"
    assert datetime.fromisoformat(message["fetched_at"]).tzinfo is not None
    assert message["api_time"] == datetime.fromtimestamp(1766000010, tz=UTC).isoformat()
    state = message["state"]
    assert state["icao24"] == "4b1814"
    assert state["latitude"] == 47.45
    assert state["time"].startswith("2025-12-17")  # ISO string, JSON-safe


def test_key_matches_the_icao24_inside_the_message():
    producer = FakeProducer()
    publish(producer, make_result())
    for sent in producer.sent:
        assert sent["key"].decode() == json.loads(sent["value"])["state"]["icao24"]


def test_empty_result_sends_nothing():
    producer = FakeProducer()
    assert publish(producer, make_result(states=[])) == 0
    assert producer.sent == []


def test_send_failure_becomes_publisherror():
    with pytest.raises(PublishError, match="ConnectionError"):
        publish(FakeProducer(fail_send_at=1), make_result())


def test_missing_acknowledgement_becomes_publisherror():
    with pytest.raises(PublishError, match="1 of"):
        publish(FakeProducer(fail_ack_at=0), make_result())
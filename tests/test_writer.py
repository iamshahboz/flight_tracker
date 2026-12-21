import asyncio
import json
from datetime import UTC, datetime, timedelta

from sqlalchemy.dialects import postgresql

from skywatch.opensky.parser import parse_states
from skywatch.services.writer import Writer, parse_position
from skywatch.storage.batch import plan_batch
from skywatch.storage.statements import (
    insert_positions,
    point,
    upsert_aircraft,
    upsert_current,
)
from skywatch.storage.store import CHUNK, PostgresStore, chunks
from skywatch.streaming.consumer import RawRecord
from tests.test_opensky_parser import SAMPLE

STATES = parse_states(SAMPLE).states
T0 = STATES[0].time


def moved(state, seconds, **changes):
    return state.model_copy(update={"time": state.time + timedelta(seconds=seconds), **changes})


def sql(statement) -> str:
    return str(statement.compile(dialect=postgresql.dialect()))


# --- batch planning -------------------------------------------------------------------


def test_empty_batch_has_nothing_to_write():
    assert plan_batch([]).empty


def test_one_current_row_per_aircraft_and_the_newest_wins():
    a = STATES[0]
    plan = plan_batch([moved(a, 20, latitude=48.0), a, moved(a, 10, latitude=47.5)])

    assert len(plan.positions) == 3  # full history kept
    assert len(plan.current) == 1
    assert plan.current[0]["latitude"] == 48.0
    assert plan.current[0]["time"] == T0 + timedelta(seconds=20)


def test_aircraft_row_tracks_first_and_last_seen():
    a = STATES[0]
    plan = plan_batch([moved(a, 20), a])
    row = plan.aircraft[0]
    assert row["first_seen"] == T0
    assert row["last_seen"] == T0 + timedelta(seconds=20)


def test_a_missing_callsign_never_erases_a_known_one():
    a = STATES[0].model_copy(update={"callsign": "SWR1"})
    plan = plan_batch([a, moved(a, 10, callsign=None)])
    assert plan.aircraft[0]["last_callsign"] == "SWR1"
    assert plan.current[0]["callsign"] is None  # the live row shows exactly what was reported


def test_rows_are_sorted_by_aircraft_for_consistent_lock_order():
    plan = plan_batch(list(reversed(STATES)))
    ids = [row["icao24"] for row in plan.aircraft]
    assert ids == sorted(ids)
    assert [r["icao24"] for r in plan.positions] == sorted(r["icao24"] for r in plan.positions)


def test_position_rows_only_hold_history_columns():
    row = plan_batch([STATES[0]]).positions[0]
    assert set(row) == {
        "time", "icao24", "callsign", "latitude", "longitude", "baro_altitude_m",
        "geo_altitude_m", "velocity_ms", "heading_deg", "vertical_rate_ms", "on_ground",
        "squawk", "position_source",
    }  # fmt: skip


# --- SQL ------------------------------------------------------------------------------


def test_history_insert_ignores_repeats():
    text = sql(insert_positions(plan_batch([STATES[0]]).positions))
    assert "INSERT INTO aircraft_positions" in text
    assert "ON CONFLICT (icao24, time) DO NOTHING" in text


def test_live_row_is_only_replaced_by_a_newer_position():
    text = sql(upsert_current(plan_batch([STATES[0]]).current))
    assert "ON CONFLICT (icao24) DO UPDATE" in text
    assert "WHERE aircraft_current.time < excluded.time" in text
    assert "ST_SetSRID(ST_MakePoint(" in text


def test_point_is_longitude_then_latitude():
    expression = point(6.919, 51.0756).compile(
        dialect=postgresql.dialect(), compile_kwargs={"literal_binds": True}
    )
    assert str(expression) == "ST_SetSRID(ST_MakePoint(6.919, 51.0756), 4326)"


def test_aircraft_upsert_cannot_be_overwritten_by_older_data():
    text = sql(upsert_aircraft(plan_batch([STATES[0]]).aircraft))
    assert "ON CONFLICT (icao24) DO UPDATE" in text
    assert "greatest(aircraft.last_seen, excluded.last_seen)" in text
    assert "least(aircraft.first_seen, excluded.first_seen)" in text
    assert "excluded.last_seen >= aircraft.last_seen" in text


# --- the store ------------------------------------------------------------------------


class FakeResult:
    def __init__(self, rowcount):
        self.rowcount = rowcount


class FakeSession:
    def __init__(self, log, fail_on=None):
        self.log, self.fail_on = log, fail_on
        self.state = "open"

    async def __aenter__(self):
        return self

    async def __aexit__(self, exc_type, exc, tb):
        self.log.append("session closed")

    def begin(self):
        return FakeTransaction(self.log)

    async def execute(self, statement):
        table = statement.table.name
        if self.fail_on == table:
            raise ConnectionError("database gone")
        self.log.append(table)
        return FakeResult(len(statement._multi_values[0]) if table == "aircraft_positions" else 0)


class FakeTransaction:
    def __init__(self, log):
        self.log = log

    async def __aenter__(self):
        self.log.append("begin")

    async def __aexit__(self, exc_type, exc, tb):
        self.log.append("rollback" if exc_type else "commit")


def test_store_writes_in_foreign_key_order_in_one_transaction():
    log = []
    store = PostgresStore(lambda: FakeSession(log))
    inserted = asyncio.run(store.write(plan_batch(STATES)))

    assert log[0] == "begin"
    tables = [x for x in log if x.startswith("aircraft")]
    assert tables == ["aircraft", "aircraft_positions", "aircraft_current"]
    assert log.count("commit") == 1 and "rollback" not in log
    assert inserted == len(STATES)


def test_database_failure_rolls_back_and_raises():
    log = []
    store = PostgresStore(lambda: FakeSession(log, fail_on="aircraft_current"))
    try:
        asyncio.run(store.write(plan_batch(STATES)))
    except ConnectionError:
        pass
    else:
        raise AssertionError("expected the failure to propagate so the batch is retried")
    assert "rollback" in log and "commit" not in log


def test_empty_plan_opens_no_transaction():
    log = []
    asyncio.run(PostgresStore(lambda: FakeSession(log)).write(plan_batch([])))
    assert log == []


def test_big_batches_are_split_below_the_parameter_limit():
    rows = [{"n": i} for i in range(CHUNK * 2 + 1)]
    sizes = [len(c) for c in chunks(rows)]
    assert sizes == [CHUNK, CHUNK, 1]
    assert CHUNK * 13 < 32_767  # the widest insert (positions) has 13 columns


# --- the writer service ---------------------------------------------------------------


class FakeStore:
    def __init__(self, already_stored=0, fail=False):
        self.plans, self.already_stored, self.fail = [], already_stored, fail

    async def write(self, plan):
        if self.fail:
            raise ConnectionError("db down")
        self.plans.append(plan)
        return len(plan.positions) - self.already_stored


def message(state, offset=0) -> RawRecord:
    body = {
        "schema_version": 1,
        "region": "alps",
        "fetched_at": datetime.now(UTC).isoformat(),
        "position": state.model_dump(mode="json"),
    }
    value = json.dumps(body).encode()
    return RawRecord("flights.positions", 0, offset, state.icao24.encode(), value)


def test_valid_messages_are_parsed_and_written():
    store = FakeStore()
    writer = Writer(store)
    asyncio.run(writer.process_batch([message(s, i) for i, s in enumerate(STATES)]))

    assert len(store.plans[0].positions) == len(STATES)
    assert writer.stats.consumed == len(STATES)
    assert writer.stats.inserted == len(STATES)


def test_repeated_rows_are_counted_as_already_stored():
    writer = Writer(FakeStore(already_stored=2))
    asyncio.run(writer.process_batch([message(s) for s in STATES]))
    assert writer.stats.already_stored == 2


def test_unreadable_messages_are_skipped_not_fatal():
    store = FakeStore()
    writer = Writer(store)
    junk = [
        RawRecord("flights.positions", 0, 1, b"k", b"{nope"),
        RawRecord("flights.positions", 0, 2, b"k", b'{"position": {"icao24": "zz"}}'),
        RawRecord("flights.positions", 0, 3, b"k", None),
    ]
    asyncio.run(writer.process_batch([message(STATES[0]), *junk]))

    assert writer.stats.unreadable == 3
    assert len(store.plans[0].positions) == 1
    assert parse_position(junk[0]) is None


def test_store_failure_propagates_so_offsets_are_not_committed():
    writer = Writer(FakeStore(fail=True))
    try:
        asyncio.run(writer.process_batch([message(STATES[0])]))
    except ConnectionError:
        pass
    else:
        raise AssertionError("failure must propagate")
    assert writer.stats.consumed == 0
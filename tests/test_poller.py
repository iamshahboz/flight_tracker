import asyncio

from skywatch.opensky.client import StatesResult
from skywatch.opensky.credits import BoundingBox, CreditTracker
from skywatch.opensky.errors import OpenSkyError, RateLimited
from skywatch.opensky.parser import parse_states
from skywatch.regions import Region
from skywatch.services.planner import PollSchedule
from skywatch.services.poller import Poller
from skywatch.streaming.producer import PublishError
from tests.test_opensky_parser import SAMPLE

BOX = BoundingBox(0, 0, 4, 4)
REGIONS = [Region("a", BOX), Region("b", BOX)]
INTERVALS = {"a": 100.0, "b": 100.0}
BUDGET = 4000


def good_result(remaining=3000) -> StatesResult:
    parsed = parse_states(SAMPLE)
    return StatesResult(
        api_time=parsed.api_time, states=parsed.states,
        skipped_no_position=parsed.skipped_no_position, skipped_stale=parsed.skipped_stale,
        invalid_rows=parsed.invalid_rows, cost=1, remaining=remaining,
    )


class FakeClient:
    """Plays back a script of results/exceptions, one per fetch."""

    def __init__(self, script, clock):
        self.script = list(script)
        self.credits = CreditTracker(clock)
        self.fetched = []

    async def fetch_states(self, bbox):
        self.fetched.append(bbox)
        item = self.script.pop(0)
        if isinstance(item, Exception):
            if isinstance(item, RateLimited):
                self.credits.record_rate_limited(item.retry_after)
            raise item
        self.credits.remaining = item.remaining
        return item


class FakePublisher:
    def __init__(self, fail_times=0):
        self.calls = []
        self.fail_times = fail_times

    async def publish(self, region, result):
        self.calls.append(region)
        if self.fail_times > 0:
            self.fail_times -= 1
            raise PublishError("broker unavailable")
        return len(result.states)


class Env:
    def __init__(self, script, *, fail_times=0):
        self.now = [0.0]
        self.sleeps = []
        clock = lambda: self.now[0]  # noqa: E731
        self.client = FakeClient(script, clock)
        self.publisher = FakePublisher(fail_times)
        schedule = PollSchedule(REGIONS, INTERVALS, 0.0, stagger_s=3.0)

        async def fake_sleep(seconds):
            self.sleeps.append(seconds)

        self.poller = Poller(
            self.client, self.publisher, schedule,
            daily_budget=BUDGET, clock=clock, sleep=fake_sleep,
        )

    def step(self):
        return asyncio.run(self.poller.step())


def test_due_region_is_fetched_and_published():
    env = Env([good_result()])
    delay = env.step()

    assert env.client.fetched == [BOX]
    assert env.publisher.calls == ["a"]
    assert env.poller.stats.polls == 1
    assert env.poller.stats.aircraft_published == 4
    assert delay == 3  # region b is due in 3 s


def test_nothing_due_means_no_fetch_and_a_short_wait():
    env = Env([good_result()])
    env.step()  # polls "a"; "b" is due at t=3
    delay = env.step()

    assert len(env.client.fetched) == 1
    assert delay == 3


def test_region_is_polled_again_only_after_its_interval():
    env = Env([good_result(), good_result(), good_result()])
    env.step()  # a at t=0
    env.now[0] = 3
    env.step()  # b at t=3
    env.now[0] = 99
    env.step()  # nothing due
    assert env.poller.stats.polls == 2
    env.now[0] = 100
    env.step()  # a again
    assert env.poller.stats.polls == 3


def test_rate_limit_backs_off_and_does_not_publish():
    env = Env([RateLimited(retry_after=120)])
    delay = env.step()

    assert delay == 120
    assert env.publisher.calls == []
    assert env.poller.stats.rate_limited == 1


def test_polling_resumes_after_the_rate_limit_expires():
    env = Env([RateLimited(retry_after=60), good_result()])
    env.step()
    env.now[0] = 30
    env.step()  # still blocked: must not fetch
    assert env.poller.stats.skipped_unaffordable == 1
    assert len(env.client.fetched) == 1

    env.now[0] = 61
    env.step()  # block over: fetches again
    assert len(env.client.fetched) == 2
    assert env.poller.stats.polls == 1


def test_api_error_skips_the_region_until_its_next_interval():
    env = Env([OpenSkyError("OpenSky returned HTTP 503"), good_result()])
    env.step()
    assert env.poller.stats.api_errors == 1
    assert env.publisher.calls == []

    env.step()  # region a was rescheduled; region b is not due yet, so no extra call
    assert len(env.client.fetched) == 1


def test_unaffordable_region_is_not_fetched():
    env = Env([good_result()])
    env.client.credits.remaining = 0
    delay = env.step()

    assert env.client.fetched == []
    assert env.poller.stats.skipped_unaffordable == 1
    assert delay >= 60


def test_publish_is_retried_then_succeeds():
    env = Env([good_result()], fail_times=2)
    env.step()

    assert env.publisher.calls == ["a", "a", "a"]
    assert env.poller.stats.publish_failures == 0
    assert env.poller.stats.aircraft_published == 4
    assert env.sleeps == [0.5, 1.0]  # short backoff between attempts


def test_persistent_publish_failure_is_counted_and_polling_continues():
    env = Env([good_result()], fail_times=99)
    env.step()

    assert env.publisher.calls == ["a", "a", "a"]
    assert env.poller.stats.publish_failures == 1
    assert env.poller.stats.aircraft_published == 0
    env.now[0] = 3
    env.client.script.append(good_result())
    env.step()  # the poller is still alive and polls the next region
    assert env.client.fetched.__len__() == 2


def test_empty_result_publishes_nothing_but_still_counts_as_a_poll():
    empty = parse_states({"time": 1766000010, "states": None})
    result = StatesResult(empty.api_time, [], 0, 0, 0, 1, 3000)
    env = Env([result])
    env.step()

    assert env.publisher.calls == []
    assert env.poller.stats.polls == 1


def test_low_balance_stretches_the_next_poll():
    env = Env([good_result(remaining=100)])  # far below 10% of the budget
    env.step()
    env.now[0] = 3
    env.client.script.append(good_result(remaining=100))
    env.step()  # b polled
    env.now[0] = 100
    env.step()  # a would be due at t=100 at normal pace, but is slowed 3x until t=300
    assert env.poller.stats.polls == 2
    env.client.script.append(good_result(remaining=100))
    env.now[0] = 300
    env.step()
    assert env.poller.stats.polls == 3
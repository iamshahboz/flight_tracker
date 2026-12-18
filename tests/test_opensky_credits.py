import pytest

from skywatch.opensky.credits import BoundingBox, CreditTracker, credit_cost


def box(area_lat: float, area_lon: float) -> BoundingBox:
    return BoundingBox(lamin=0, lomin=0, lamax=area_lat, lomax=area_lon)


@pytest.mark.parametrize(
    ("lat", "lon", "expected"),
    [
        (5, 5, 1),      # 25 sq deg, upper bound of the first tier
        (4, 5, 1),
        (5, 5.1, 2),    # just over 25
        (10, 10, 2),    # 100
        (10, 10.1, 3),  # just over 100
        (20, 20, 3),    # 400
        (20, 20.1, 4),  # just over 400
        (90, 180, 4),
    ],
)
def test_cost_tiers(lat, lon, expected):
    assert credit_cost(box(lat, lon)) == expected


def test_no_box_means_whole_world():
    assert credit_cost(None) == 4


@pytest.mark.parametrize(
    "kwargs",
    [
        dict(lamin=10, lomin=0, lamax=5, lomax=10),     # lamin > lamax
        dict(lamin=0, lomin=10, lamax=5, lomax=5),      # lomin > lomax
        dict(lamin=-91, lomin=0, lamax=5, lomax=5),     # latitude out of range
        dict(lamin=0, lomin=0, lamax=5, lomax=181),     # longitude out of range
    ],
)
def test_invalid_boxes_are_rejected(kwargs):
    with pytest.raises(ValueError):
        BoundingBox(**kwargs)


def test_tracker_starts_unknown_and_allows_requests():
    tracker = CreditTracker()
    assert tracker.remaining is None
    assert tracker.can_afford(4)


def test_tracker_learns_balance_from_headers_case_insensitively():
    tracker = CreditTracker()
    tracker.update_from_headers({"X-Rate-Limit-Remaining": "3999"})
    assert tracker.remaining == 3999
    assert tracker.can_afford(4)


def test_tracker_refuses_when_balance_is_too_low():
    tracker = CreditTracker()
    tracker.update_from_headers({"X-Rate-Limit-Remaining": "3"})
    assert not tracker.can_afford(4)
    assert tracker.can_afford(3)


def test_tracker_ignores_garbage_header():
    tracker = CreditTracker()
    tracker.update_from_headers({"X-Rate-Limit-Remaining": "100"})
    tracker.update_from_headers({"X-Rate-Limit-Remaining": "lots"})
    assert tracker.remaining == 100


def test_rate_limit_blocks_until_retry_after_passes():
    now = [1000.0]
    tracker = CreditTracker(clock=lambda: now[0])
    tracker.record_rate_limited(retry_after=60)
    assert not tracker.can_afford(1)
    assert tracker.blocked_for() == 60
    now[0] += 61
    assert tracker.can_afford(1)  # the block expired on its own
    assert tracker.remaining is None  # and the balance is unknown until the next response
    assert tracker.blocked_for() == 0


def test_rate_limit_without_a_wait_time_still_expires():
    now = [0.0]
    tracker = CreditTracker(clock=lambda: now[0])
    tracker.record_rate_limited(retry_after=None)
    assert not tracker.can_afford(1)
    now[0] += 901
    assert tracker.can_afford(1)
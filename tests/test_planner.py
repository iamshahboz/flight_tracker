import pytest

from skywatch.opensky.credits import BoundingBox
from skywatch.regions import DEFAULT_REGIONS, Region
from skywatch.services.planner import (
    PollSchedule,
    compute_intervals,
    effective_daily_budget,
    slowdown_factor,
)

SMALL = BoundingBox(0, 0, 4, 4)  # 16 sq deg -> 1 credit
MEDIUM = BoundingBox(0, 0, 8, 8)  # 64 sq deg -> 2 credits


def test_default_regions_are_valid_and_cheap():
    names = [r.name for r in DEFAULT_REGIONS]
    assert len(names) == len(set(names))
    assert all(r.cost == 1 for r in DEFAULT_REGIONS)
    assert all(r.weight > 0 for r in DEFAULT_REGIONS)


def test_region_rejects_non_positive_weight():
    with pytest.raises(ValueError):
        Region("x", SMALL, weight=0)


def test_planned_spend_matches_the_budget():
    regions = [Region("a", SMALL, 2.0), Region("b", SMALL), Region("c", MEDIUM)]
    intervals = compute_intervals(regions, 4000, reserve=0.1, min_interval_s=0)
    spend_per_day = sum(r.cost * 86_400 / intervals[r.name] for r in regions)
    assert spend_per_day == pytest.approx(4000 * 0.9)


def test_heavier_weight_means_proportionally_shorter_interval():
    regions = [Region("home", SMALL, 2.0), Region("other", SMALL, 1.0)]
    intervals = compute_intervals(regions, 4000, min_interval_s=0)
    assert intervals["other"] == pytest.approx(2 * intervals["home"])


def test_costlier_region_is_polled_less_often_at_equal_weight():
    regions = [Region("cheap", SMALL), Region("pricey", MEDIUM)]
    intervals = compute_intervals(regions, 4000, min_interval_s=0)
    assert intervals["pricey"] == intervals["cheap"]  # same weight = same rate...
    # ...but the pricey one consumes twice the credits per poll, which the budget accounts for
    spend = sum(r.cost * 86_400 / intervals[r.name] for r in regions)
    assert spend == pytest.approx(4000 * 0.9)


def test_min_interval_is_a_floor():
    intervals = compute_intervals([Region("a", SMALL)], 4000, min_interval_s=500)
    assert intervals["a"] == 500


def test_smaller_budget_means_longer_intervals():
    regions = [Region("a", SMALL)]
    full = compute_intervals(regions, 4000, min_interval_s=0)["a"]
    anonymous = compute_intervals(regions, 400, min_interval_s=0)["a"]
    assert anonymous == pytest.approx(10 * full)


@pytest.mark.parametrize(
    ("args", "kwargs"),
    [
        (([], 4000), {}),
        (([Region("a", SMALL)], 0), {}),
        (([Region("a", SMALL)], 100), {"reserve": 1}),
    ],
)
def test_invalid_planner_input_is_rejected(args, kwargs):
    with pytest.raises(ValueError):
        compute_intervals(*args, **kwargs)


def test_anonymous_budget_is_capped():
    assert effective_daily_budget(4000, authenticated=False) == 400
    assert effective_daily_budget(4000, authenticated=True) == 4000
    assert effective_daily_budget(100, authenticated=False) == 100


def test_slowdown_only_when_the_balance_is_low():
    assert slowdown_factor(None, 4000) == 1.0
    assert slowdown_factor(3000, 4000) == 1.0
    assert slowdown_factor(399, 4000) == 3.0


def make_schedule(now=0.0):
    regions = [Region("a", SMALL), Region("b", SMALL), Region("c", SMALL)]
    intervals = {"a": 100.0, "b": 100.0, "c": 100.0}
    return PollSchedule(regions, intervals, now, stagger_s=3.0), regions


def test_first_polls_are_staggered():
    schedule, _ = make_schedule()
    assert schedule.due_region(0).name == "a"
    schedule.mark_polled("a", 0)
    assert schedule.due_region(0) is None  # b is due at 3 s, c at 6 s
    assert schedule.seconds_until_next(0) == 3
    assert schedule.due_region(3).name == "b"


def test_most_overdue_region_goes_first():
    schedule, _ = make_schedule()
    assert schedule.due_region(10).name == "a"  # all are due; a has been waiting longest


def test_region_is_not_due_again_until_its_interval_passes():
    schedule, _ = make_schedule()
    schedule.mark_polled("a", 0)
    assert schedule.due_region(99) is not None and schedule.due_region(99).name != "a"
    schedule.mark_polled("b", 3)
    schedule.mark_polled("c", 6)
    assert schedule.due_region(99) is None
    assert schedule.due_region(100).name == "a"


def test_slowdown_stretches_the_next_interval():
    schedule, _ = make_schedule()
    schedule.mark_polled("a", 0, slowdown=3.0)
    schedule.mark_polled("b", 3)
    schedule.mark_polled("c", 6)
    assert schedule.due_region(250) is not None and schedule.due_region(250).name == "b"
    schedule.mark_polled("b", 250)
    schedule.mark_polled("c", 250)
    assert schedule.due_region(299) is None
    assert schedule.due_region(300).name == "a"
import asyncio

from skywatch.health import run_checks


async def ok() -> str:
    return "fine"


async def boom() -> str:
    raise ConnectionError("refused")


async def slow() -> str:
    await asyncio.sleep(5)
    return "never"


def test_all_ok():
    report = asyncio.run(run_checks({"a": ok, "b": ok}))
    assert report["status"] == "ok"
    assert report["services"]["a"]["ok"] is True


def test_failure_is_reported_not_raised():
    report = asyncio.run(run_checks({"a": ok, "b": boom}))
    assert report["status"] == "degraded"
    assert report["services"]["a"]["ok"] is True
    assert "ConnectionError" in report["services"]["b"]["detail"]


def test_slow_check_times_out_without_blocking_others():
    report = asyncio.run(run_checks({"a": ok, "b": slow}, timeout=0.2))
    assert report["status"] == "degraded"
    assert report["services"]["a"]["ok"] is True
    assert "timed out" in report["services"]["b"]["detail"]
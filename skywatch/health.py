"""Run service checks concurrently, each with its own timeout.

Kept free of any infrastructure imports so it is trivial to unit test."""
import asyncio
import time
from collections.abc import Awaitable, Callable

Check = Callable[[], Awaitable[str]]


async def _run_one(name: str, check: Check, timeout: float) -> tuple[str, dict]:
    started = time.perf_counter()
    try:
        detail = await asyncio.wait_for(check(), timeout=timeout)
        ok = True
    except TimeoutError:
        ok, detail = False, f"timed out after {timeout:g}s"
    except Exception as exc:  # a health check must never raise
        ok, detail = False, f"{type(exc).__name__}: {exc}"[:200]
    elapsed_ms = round((time.perf_counter() - started) * 1000)
    return name, {"ok": ok, "detail": detail, "ms": elapsed_ms}


async def run_checks(checks: dict[str, Check], timeout: float = 3.0) -> dict:
    results = await asyncio.gather(*(_run_one(n, c, timeout) for n, c in checks.items()))
    services = dict(results)
    status = "ok" if all(s["ok"] for s in services.values()) else "degraded"
    return {"status": status, "services": services}
from contextlib import asynccontextmanager

from fastapi import FastAPI, Response

from skywatch import checks
from skywatch.db import engine
from skywatch.health import run_checks


@asynccontextmanager
async def lifespan(app: FastAPI):
    yield
    await engine.dispose()


app = FastAPI(title="SkyWatch", version="0.1.0", lifespan=lifespan)


@app.get("/health/live", tags=["health"])
async def live():
    """Is the process up? Never touches dependencies."""
    return {"status": "ok"}


@app.get("/health/ready", tags=["health"])
async def ready(response: Response):
    """Are all dependencies reachable? Returns 503 if any is not."""
    report = await run_checks(checks.ALL)
    if report["status"] != "ok":
        response.status_code = 503
    return report
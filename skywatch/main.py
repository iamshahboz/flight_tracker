import asyncio
import contextlib
from contextlib import asynccontextmanager

from fastapi import FastAPI, Request, Response
from fastapi.responses import JSONResponse
from sqlalchemy.exc import SQLAlchemyError

from skywatch import checks
from skywatch.api.routes import router as api_router
from skywatch.config import settings
from skywatch.db import engine
from skywatch.health import run_checks
from skywatch.live.hub import LiveHub
from skywatch.live.listener import kafka_consumer_factory, run_forever
from skywatch.live.routes import router as live_router


@asynccontextmanager
async def lifespan(app: FastAPI):
    app.state.hub = LiveHub(settings.live_max_subscribers, settings.live_queue_size)
    listener = None
    if settings.live_stream_enabled:
        factory = kafka_consumer_factory(
            settings.kafka_bootstrap_servers, settings.kafka_positions_topic
        )
        listener = asyncio.create_task(run_forever(app.state.hub, factory))
    yield
    if listener is not None:
        listener.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await listener
    await engine.dispose()


app = FastAPI(title="SkyWatch", version="0.1.0", lifespan=lifespan)
app.include_router(api_router)
app.include_router(live_router)


@app.exception_handler(SQLAlchemyError)
async def database_unavailable(request: Request, exc: SQLAlchemyError):
    """A database problem is the server's, not the caller's: say so without leaking details."""
    return JSONResponse(status_code=503, content={"detail": "database unavailable"})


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
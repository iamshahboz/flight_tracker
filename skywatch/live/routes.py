from pathlib import Path

from fastapi import APIRouter, Depends, HTTPException, Request
from fastapi.responses import FileResponse, StreamingResponse

from skywatch.api.routes import parse_bbox
from skywatch.live.hub import BBox, LiveHub, TooManySubscribers, event_stream

router = APIRouter(tags=["live"])
MAP_PAGE = Path(__file__).resolve().parent.parent / "web" / "index.html"
# How often an idle stream wakes up. It also bounds how long a closed browser tab can keep
# its subscription on servers that do not cancel the response on disconnect.
HEARTBEAT_S = 15.0


def get_hub(request: Request) -> LiveHub:
    return request.app.state.hub


@router.get("/v1/stream")
async def stream(
    request: Request,
    bbox: BBox | None = Depends(parse_bbox),
    hub: LiveHub = Depends(get_hub),
):
    """Server-Sent Events: one `position` event per aircraft update inside `bbox`.

    Use it from a browser with `new EventSource("/v1/stream?bbox=w,s,e,n")`."""
    try:
        subscription = hub.subscribe(bbox)
    except TooManySubscribers:
        raise HTTPException(503, "too many live connections, try again shortly") from None

    async def chunks():
        try:
            async for chunk in event_stream(subscription, HEARTBEAT_S):
                if await request.is_disconnected():
                    break
                yield chunk
        finally:  # runs on disconnect, cancellation or error: never leak a subscription
            hub.unsubscribe(subscription)

    return StreamingResponse(
        chunks(),
        media_type="text/event-stream",
        headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
    )


@router.get("/v1/stream/stats")
async def stream_stats(hub: LiveHub = Depends(get_hub)):
    return hub.stats


@router.get("/map", include_in_schema=False)
async def live_map():
    return FileResponse(MAP_PAGE, media_type="text/html")
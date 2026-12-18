"""Async OpenSky client.

Deliberately has no retry loop of its own beyond one re-authentication: *when* to retry
or back off is the poller's decision (Step 4), because it owns the credit budget."""
from dataclasses import dataclass
from datetime import datetime

import httpx

from skywatch.config import settings
from skywatch.opensky.auth import TokenManager
from skywatch.opensky.credits import BoundingBox, CreditTracker, credit_cost
from skywatch.opensky.errors import OpenSkyError, RateLimited
from skywatch.opensky.models import StateVector
from skywatch.opensky.parser import parse_states


@dataclass(frozen=True)
class StatesResult:
    api_time: datetime | None
    states: list[StateVector]
    skipped_no_position: int
    skipped_stale: int
    invalid_rows: int
    cost: int  # credits this call should have cost (our estimate)
    remaining: int | None  # balance reported by the API after the call


class OpenSkyClient:
    def __init__(
        self,
        http: httpx.AsyncClient,
        tokens: TokenManager,
        credits: CreditTracker,
        base_url: str | None = None,
    ) -> None:
        self._http = http
        self._tokens = tokens
        self.credits = credits
        self._base_url = (base_url or settings.opensky_base_url).rstrip("/")

    async def fetch_states(
        self, bbox: BoundingBox | None = None, *, extended: bool = False
    ) -> StatesResult:
        params: dict[str, float | int] = bbox.as_params() if bbox else {}
        if extended:
            params["extended"] = 1

        response = await self._get("/states/all", params)

        if response.status_code == 429:
            retry_after = _float_header(response, "X-Rate-Limit-Retry-After-Seconds")
            self.credits.record_rate_limited(retry_after)
            raise RateLimited(retry_after)
        if response.status_code != 200:
            raise OpenSkyError(f"OpenSky returned HTTP {response.status_code}")

        self.credits.update_from_headers(response.headers)
        try:
            payload = response.json()
        except ValueError as exc:
            raise OpenSkyError("OpenSky returned a non-JSON body") from exc

        parsed = parse_states(payload)
        return StatesResult(
            api_time=parsed.api_time,
            states=parsed.states,
            skipped_no_position=parsed.skipped_no_position,
            skipped_stale=parsed.skipped_stale,
            invalid_rows=parsed.invalid_rows,
            cost=credit_cost(bbox),
            remaining=self.credits.remaining,
        )

    async def _get(self, path: str, params: dict) -> httpx.Response:
        """GET with bearer auth. A 401 means the token expired: get a fresh one, retry once."""
        for attempt in (1, 2):
            token = await self._tokens.get_token()
            headers = {"Authorization": f"Bearer {token}"} if token else {}
            try:
                response = await self._http.get(
                    self._base_url + path, params=params, headers=headers
                )
            except httpx.HTTPError as exc:
                raise OpenSkyError(f"request failed: {type(exc).__name__}") from exc
            if response.status_code == 401 and token and attempt == 1:
                self._tokens.invalidate()
                continue
            return response
        raise AssertionError("unreachable")  # pragma: no cover


def _float_header(response: httpx.Response, name: str) -> float | None:
    raw = response.headers.get(name)
    try:
        return float(raw) if raw is not None else None
    except ValueError:
        return None
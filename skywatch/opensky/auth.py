"""OAuth2 client-credentials token handling.

Tokens are cached and refreshed shortly before they expire. Concurrent callers share one
refresh (a lock), so a burst of requests never triggers a burst of token calls.
Without credentials the manager returns no token and the client runs anonymously."""
import asyncio
import time
from collections.abc import Callable

import httpx

from skywatch.opensky.errors import AuthError

DEFAULT_LIFETIME_S = 30 * 60  # OpenSky tokens live for 30 minutes
REFRESH_SKEW_S = 60  # refresh this long before the real expiry


class TokenManager:
    def __init__(
        self,
        http: httpx.AsyncClient,
        client_id: str | None,
        client_secret: str | None,
        token_url: str,
        *,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self._http = http
        self._client_id = client_id
        self._client_secret = client_secret
        self._token_url = token_url
        self._clock = clock
        self._token: str | None = None
        self._expires_at = 0.0
        self._lock = asyncio.Lock()

    @property
    def authenticated(self) -> bool:
        return bool(self._client_id and self._client_secret)

    def invalidate(self) -> None:
        """Forget the cached token (call after a 401)."""
        self._token = None
        self._expires_at = 0.0

    async def get_token(self) -> str | None:
        if not self.authenticated:
            return None
        if self._token and self._clock() < self._expires_at:
            return self._token
        async with self._lock:
            if self._token and self._clock() < self._expires_at:  # refreshed while we waited
                return self._token
            await self._refresh()
            return self._token

    async def _refresh(self) -> None:
        try:
            response = await self._http.post(
                self._token_url,
                data={
                    "grant_type": "client_credentials",
                    "client_id": self._client_id,
                    "client_secret": self._client_secret,
                },
            )
        except httpx.HTTPError as exc:
            raise AuthError(f"token request failed: {type(exc).__name__}") from exc

        if response.status_code != 200:
            # Never include the response body or credentials in the message.
            raise AuthError(f"token endpoint returned HTTP {response.status_code}")
        try:
            body = response.json()
            token = body["access_token"]
        except (ValueError, KeyError) as exc:
            raise AuthError("token response had no access_token") from exc

        lifetime = float(body.get("expires_in", DEFAULT_LIFETIME_S))
        self._token = token
        self._expires_at = self._clock() + max(lifetime - REFRESH_SKEW_S, 0)
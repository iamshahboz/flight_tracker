class OpenSkyError(Exception):
    """Anything that went wrong talking to OpenSky. Callers decide whether to retry."""


class AuthError(OpenSkyError):
    """Could not obtain an OAuth2 token."""


class RateLimited(OpenSkyError):
    """HTTP 429: credits exhausted. `retry_after` is how long to wait, if the API said."""

    def __init__(self, retry_after: float | None):
        self.retry_after = retry_after
        super().__init__(f"rate limited, retry after {retry_after}s")
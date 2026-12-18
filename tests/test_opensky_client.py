import asyncio
import json
from pathlib import Path

import httpx
import pytest

from skywatch.opensky.auth import TokenManager
from skywatch.opensky.client import OpenSkyClient
from skywatch.opensky.credits import BoundingBox, CreditTracker
from skywatch.opensky.errors import AuthError, OpenSkyError, RateLimited

SAMPLE = json.loads((Path(__file__).parent / "fixtures" / "opensky_states_sample.json").read_text())
BOX = BoundingBox(lamin=39.5, lomin=66.0, lamax=43.5, lomax=71.0)  # 20 sq deg -> 1 credit
TOKEN_URL = "https://auth.example/token"
BASE = "https://api.example"


class FakeServer:
    """Stands in for OpenSky. Records every request so tests can inspect them."""

    def __init__(self, states_responses=None, token_responses=None):
        self.states_responses = list(states_responses or [])
        self.token_responses = list(token_responses or [])
        self.requests: list[httpx.Request] = []

    def handler(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        if str(request.url).startswith(TOKEN_URL):
            return self.token_responses.pop(0)
        return self.states_responses.pop(0)

    def calls(self, prefix: str) -> list[httpx.Request]:
        return [r for r in self.requests if str(r.url).startswith(prefix)]


def ok_states(remaining="3999"):
    return httpx.Response(200, json=SAMPLE, headers={"X-Rate-Limit-Remaining": remaining})


def token(value="tok-1", expires_in=1800):
    return httpx.Response(200, json={"access_token": value, "expires_in": expires_in})


def make(server, *, credentials=True, clock=None):
    http = httpx.AsyncClient(transport=httpx.MockTransport(server.handler))
    kwargs = {"clock": clock} if clock else {}
    tokens = TokenManager(
        http,
        "id" if credentials else None,
        "secret" if credentials else None,
        TOKEN_URL,
        **kwargs,
    )
    return http, tokens, OpenSkyClient(http, tokens, CreditTracker(), base_url=BASE)


def run(coro):
    return asyncio.run(coro)


def test_anonymous_mode_sends_no_auth_and_never_calls_the_token_endpoint():
    async def scenario():
        server = FakeServer([ok_states()])
        http, tokens, client = make(server, credentials=False)
        async with http:
            result = await client.fetch_states(BOX)
        return server, result

    server, result = run(scenario())
    assert not server.calls(TOKEN_URL)
    assert "authorization" not in server.requests[0].headers
    assert len(result.states) == 4


def test_authenticated_request_uses_bearer_token_and_bbox_params():
    async def scenario():
        server = FakeServer([ok_states()], [token("abc")])
        http, tokens, client = make(server)
        async with http:
            await client.fetch_states(BOX)
        return server

    server = run(scenario())
    request = server.calls(BASE)[0]
    assert request.headers["authorization"] == "Bearer abc"
    assert request.url.params["lamin"] == "39.5"
    assert request.url.params["lomax"] == "71.0"
    token_request = server.calls(TOKEN_URL)[0]
    assert b"grant_type=client_credentials" in token_request.content


def test_result_reports_cost_and_remaining_credits():
    async def scenario():
        server = FakeServer([ok_states("3998")], [token()])
        http, tokens, client = make(server)
        async with http:
            return await client.fetch_states(BOX)

    result = run(scenario())
    assert result.cost == 1
    assert result.remaining == 3998
    assert result.skipped_no_position == 1


def test_token_is_cached_across_requests():
    async def scenario():
        server = FakeServer([ok_states(), ok_states()], [token()])
        http, tokens, client = make(server)
        async with http:
            await client.fetch_states(BOX)
            await client.fetch_states(BOX)
        return server

    server = run(scenario())
    assert len(server.calls(TOKEN_URL)) == 1
    assert len(server.calls(BASE)) == 2


def test_token_is_refreshed_before_it_expires():
    async def scenario():
        now = [0.0]
        server = FakeServer([ok_states(), ok_states()], [token("t1", 1800), token("t2", 1800)])
        http, tokens, client = make(server, clock=lambda: now[0])
        async with http:
            await client.fetch_states(BOX)
            now[0] = 1800 - 30  # inside the 60 s safety margin
            await client.fetch_states(BOX)
        return server

    server = run(scenario())
    assert len(server.calls(TOKEN_URL)) == 2
    assert server.calls(BASE)[1].headers["authorization"] == "Bearer t2"


def test_concurrent_requests_share_one_token_refresh():
    async def scenario():
        server = FakeServer([ok_states() for _ in range(5)], [token()])
        http, tokens, client = make(server)
        async with http:
            await asyncio.gather(*(client.fetch_states(BOX) for _ in range(5)))
        return server

    assert len(run(scenario()).calls(TOKEN_URL)) == 1


def test_401_triggers_one_reauthentication_and_retry():
    async def scenario():
        server = FakeServer(
            [httpx.Response(401), ok_states()], [token("old"), token("new")]
        )
        http, tokens, client = make(server)
        async with http:
            result = await client.fetch_states(BOX)
        return server, result

    server, result = run(scenario())
    assert len(result.states) == 4
    assert server.calls(BASE)[1].headers["authorization"] == "Bearer new"


def test_persistent_401_is_an_error_not_an_endless_loop():
    async def scenario():
        server = FakeServer([httpx.Response(401), httpx.Response(401)], [token("a"), token("b")])
        http, tokens, client = make(server)
        async with http:
            await client.fetch_states(BOX)

    with pytest.raises(OpenSkyError, match="401"):
        run(scenario())


def test_429_raises_with_retry_after_and_blocks_the_tracker():
    async def scenario():
        resp = httpx.Response(429, headers={"X-Rate-Limit-Retry-After-Seconds": "3600"})
        server = FakeServer([resp], [token()])
        http, tokens, client = make(server)
        async with http:
            try:
                await client.fetch_states(BOX)
            except RateLimited as exc:
                return exc, client.credits
        raise AssertionError("expected RateLimited")

    exc, credits = run(scenario())
    assert exc.retry_after == 3600
    assert credits.remaining == 0
    assert not credits.can_afford(1)


def test_server_error_becomes_openskyerror():
    async def scenario():
        server = FakeServer([httpx.Response(503)], [token()])
        http, tokens, client = make(server)
        async with http:
            await client.fetch_states(BOX)

    with pytest.raises(OpenSkyError, match="503"):
        run(scenario())


def test_network_failure_becomes_openskyerror():
    def boom(request):
        raise httpx.ConnectError("no route")

    async def scenario():
        http = httpx.AsyncClient(transport=httpx.MockTransport(boom))
        tokens = TokenManager(http, None, None, TOKEN_URL)
        client = OpenSkyClient(http, tokens, CreditTracker(), base_url=BASE)
        async with http:
            await client.fetch_states(BOX)

    with pytest.raises(OpenSkyError, match="ConnectError"):
        run(scenario())


def test_token_endpoint_failure_never_leaks_the_secret():
    async def scenario():
        server = FakeServer([], [httpx.Response(401, text="bad client_secret=secret")])
        http, tokens, client = make(server)
        async with http:
            await client.fetch_states(BOX)

    with pytest.raises(AuthError) as info:
        run(scenario())
    assert "secret" not in str(info.value)


def test_extended_flag_adds_the_query_parameter():
    async def scenario():
        server = FakeServer([ok_states()], [])
        http, tokens, client = make(server, credentials=False)
        async with http:
            await client.fetch_states(BOX, extended=True)
        return server

    assert run(scenario()).requests[0].url.params["extended"] == "1"
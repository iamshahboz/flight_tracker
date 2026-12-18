"""Try the client against the live API (each run costs 1-3 credits):

    uv run python -m skywatch.opensky.demo                      # Uzbekistan area (default)
    uv run python -m skywatch.opensky.demo --region switzerland # a busy, well-covered area
    uv run python -m skywatch.opensky.demo --box 45 5 48 11     # lamin lomin lamax lomax
"""
import argparse
import asyncio

import httpx

from skywatch.config import settings
from skywatch.opensky.auth import TokenManager
from skywatch.opensky.client import OpenSkyClient
from skywatch.opensky.credits import BoundingBox, CreditTracker

REGIONS = {
    # about 20 square degrees: 1 credit
    "uzbekistan": BoundingBox(lamin=39.5, lomin=66.0, lamax=43.5, lomax=71.0),
    # the example box from OpenSky's own documentation, about 9 square degrees: 1 credit
    "switzerland": BoundingBox(lamin=45.8389, lomin=5.9962, lamax=47.8229, lomax=10.5226),
}


async def main(box: BoundingBox) -> None:
    async with httpx.AsyncClient(timeout=settings.opensky_timeout_s) as http:
        tokens = TokenManager(
            http,
            settings.opensky_client_id,
            settings.opensky_client_secret,
            settings.opensky_token_url,
        )
        client = OpenSkyClient(http, tokens, CreditTracker())
        mode = "authenticated" if tokens.authenticated else "anonymous (400 credits/day)"
        print(f"mode: {mode}")
        print(f"box:  {box.area_sq_deg:.1f} sq deg")

        result = await client.fetch_states(box)
        print(f"api time:          {result.api_time}")
        print(f"aircraft with pos: {len(result.states)}")
        print(f"skipped (no pos):  {result.skipped_no_position}")
        print(f"skipped (stale):   {result.skipped_stale}")
        print(f"invalid rows:      {result.invalid_rows}")
        print(f"estimated cost:    {result.cost} credit(s)")
        print(f"credits remaining: {result.remaining}")
        for s in result.states[:10]:
            alt = f"{s.baro_altitude_m:.0f} m" if s.baro_altitude_m is not None else "n/a"
            callsign = s.callsign or "-"
            print(f"  {s.icao24}  {callsign:8}  {s.latitude:7.3f} {s.longitude:8.3f}  {alt}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    group = parser.add_mutually_exclusive_group()
    group.add_argument("--region", choices=sorted(REGIONS), default="uzbekistan")
    group.add_argument("--box", nargs=4, type=float, metavar=("LAMIN", "LOMIN", "LAMAX", "LOMAX"))
    args = parser.parse_args()
    chosen = BoundingBox(*args.box) if args.box else REGIONS[args.region]
    asyncio.run(main(chosen))
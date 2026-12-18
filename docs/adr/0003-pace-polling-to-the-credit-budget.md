# ADR 0003: Pace polling to the credit budget; publish one message per aircraft

**Status:** accepted

## Context
OpenSky meters requests in daily credits, and a call costs more the larger the area it
covers. A naive loop either burns the whole day's credits in the first hour or polls one
huge, expensive area. We also need a message format that downstream consumers can scale on.

## Decision
- Watch several **small regions** (each in the cheapest cost tier) instead of one large one.
- Compute each region's poll interval from `daily_budget * (1 - reserve)`, shared out by
  region weight, so credits are spent evenly across the day with a safety reserve.
- Read the real remaining balance from response headers, and **slow all polling 3x** when it
  drops below 10% of the budget.
- After a 429, stop polling until the API's wait time has passed; once it has, treat the
  balance as unknown rather than zero until the next response reports it.
- Publish **one message per aircraft**, keyed by `icao24`, with a small envelope
  (schema version, region, fetch time, API time).

## Why
- Even spending keeps the system running all day and leaves headroom for restarts.
- Keying by `icao24` keeps each aircraft's updates in order within a partition, and lets
  consumers scale out by partition without breaking that order.
- The envelope's schema version lets consumers evolve safely.

## Consequences
- The daily reset time is not published, so pacing is by rate, not by clock. The poller
  may start the day with a partly used balance; the slowdown rule handles that.
- If publishing fails after the retries, that poll's data is dropped (the credits are spent).
  Acceptable for now; a local spool or outbox could close the gap later.
- Application-level publish retries can duplicate messages. The normalizer (Step 5)
  deduplicates by `(icao24, time)`.
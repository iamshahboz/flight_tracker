# ADR 0005: One transaction per batch, idempotent writes

**Status:** accepted

## Decision
- The storage writer turns each Kafka batch into one database transaction: aircraft upsert,
  history insert, live-picture upsert, in that order (the live table has a foreign key to
  `aircraft`). Offsets are committed only after the transaction commits.
- History uses `INSERT ... ON CONFLICT (icao24, time) DO NOTHING`.
- The live row is replaced only when the incoming position is strictly newer
  (`WHERE aircraft_current.time < excluded.time`).
- Aircraft facts (callsign, country) change only when the incoming data is at least as new.
- Rows are sorted by `icao24` before writing so concurrent writers lock in the same order.

## Why
Redelivery is normal (ADR 0004). Making every write safe to repeat means retries and replays
cannot corrupt data, and out-of-order or old messages cannot move an aircraft backwards.

## Consequences
- Batch size is a trade-off: bigger batches mean fewer round trips but longer transactions.
- A message that can never be parsed is skipped and counted, not retried forever.
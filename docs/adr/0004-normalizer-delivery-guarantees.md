# ADR 0004: At-least-once normalizer, Redis dedupe, dead-letter topic

**Status:** accepted

## Decision
- The normalizer reads `flights.raw` in batches and commits offsets **only after** every
  output (clean positions and dead letters) is acknowledged by the broker.
- A fact is remembered as "seen" in Redis (`icao24 + report time`, with a TTL) **only after**
  its output is written. A failed batch is rewound and read again.
- Anything unusable goes to `flights.dlq` with a reason, its origin (topic/partition/offset)
  and the original bytes (base64), so it can be inspected and replayed.

## Why
Marking "seen" before writing would silently lose data after a failed write. Writing first can
at worst duplicate a message after a crash, and duplicates are cheap to remove.

## Consequences
- Delivery is at-least-once. The storage writer (Step 6) must insert idempotently
  (`ON CONFLICT DO NOTHING` on `(icao24, time)`).
- Dedupe memory is bounded by the TTL (1 hour by default) and shared across instances.
- A poison message cannot block the stream: it is dead-lettered, not retried forever.
# ADR 0006: Server-Sent Events, fed straight from the position topic

**Status:** accepted

## Decision
- The browser follows live updates through **Server-Sent Events** (`EventSource`), not
  WebSockets. The map only receives data, and the browser reconnects by itself.
- The API process reads `flights.positions` with **no consumer group**, starting at the newest
  message, and fans each position out through an in-memory hub.
- Each browser subscribes with its visible box and only receives aircraft inside it. When the
  user pans or zooms, the page reconnects with the new box.
- Every subscriber has a **bounded queue**; when full, the oldest update is dropped.

## Why
- SSE is plain HTTP, works through proxies, and needs no client library. A WebSocket would only
  pay off for browser-to-server messages, which the map does not send.
- Without a group, every API instance receives every message, and there are no offsets to
  manage. A live view has no use for history; the snapshot endpoint covers "what is there now".
- A live map only needs the newest position, so dropping old updates for a slow client is
  correct, and it protects every other client and the API's memory.

## Consequences
- The hub is per process. Running several API instances works (each reads the topic itself),
  but the box filter runs in every instance.
- A closed tab can hold its subscription for up to one heartbeat (15 s) on servers that do not
  cancel the response on disconnect.
- If Kafka is unreachable the API still serves everything else; the listener retries in the
  background.
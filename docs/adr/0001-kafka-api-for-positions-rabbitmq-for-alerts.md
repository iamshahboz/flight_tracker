# ADR 0001: Kafka API for the position stream, RabbitMQ for alert delivery

**Status:** accepted

## Context
SkyWatch moves two very different kinds of messages:
1. A continuous, high-volume stream of aircraft positions that several independent
   consumers (storage, detectors, live map) must read, and that we want to replay.
2. Occasional, important alert deliveries (webhook, Telegram, email) that must be
   retried with backoff and parked when they keep failing.

## Decision
- Positions flow through a **Kafka-compatible log** (Redpanda locally), partitioned by `icao24`.
- Alert delivery uses **RabbitMQ** work queues with delayed retries and dead-letter queues.

## Why
- A log gives replay, consumer groups, and per-aircraft ordering via the partition key.
  Replay lets us rebuild state and test detector changes against recorded traffic.
- RabbitMQ gives per-message acks, TTL + dead-letter exchanges for retry schedules,
  and flexible routing, which is exactly what notification delivery needs.
- Redpanda is a single binary with a Kafka API, much lighter than Kafka + ZooKeeper/KRaft
  for local development. Application code only depends on the Kafka protocol.

## Consequences
- Two brokers to run and monitor. Accepted: each is used for what it does best.
- Redpanda in Docker is for development only. Production would use managed Kafka or a
  proper multi-broker cluster, with no application code changes.
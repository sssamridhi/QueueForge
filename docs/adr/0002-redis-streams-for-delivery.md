# ADR 0002: Redis Streams with one consumer group for delivery

Status: accepted (M2)

## Context

Workers need push-style delivery with acknowledgement, redelivery of messages a
crashed worker held, and horizontal scaling across workers, without a second
heavyweight broker to operate.

## Decision

One stream per queue (`qf:stream:{queue}`) and one consumer group (`qf:workers`)
shared by every stream, so a worker reads several queues with a single
`XREADGROUP`. Each worker is a consumer. Unacknowledged messages stay in the
group's pending list; the scheduler reclaims those idle for a lease with
`XAUTOCLAIM` by re-publishing and acknowledging them, so a reclaimed message
reaches workers through the normal path. Streams are capped with approximate
`MAXLEN`. AOF persistence (`everysec`) is on.

## Consequences

- Delivery is at-least-once. Duplicates are expected and rejected by the claim
  (ADR 0003).
- A Redis flush strands `QUEUED` jobs until the queued-timeout sweep (10 min)
  re-publishes them.
- The queue sits behind a `Queue` protocol; Kafka or RabbitMQ would be a second
  implementation (later milestone L8).

Source: [docs/03](../03-queue-semantics.md) sections 3.1 to 3.3, [docs/06](../06-implementation-notes.md) M2.

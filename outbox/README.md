# Transactional outbox module

The `outbox` module records ledger event envelopes in the caller's PostgreSQL
transaction and relays committed rows to Kafka with at-least-once delivery.
Database leases and `FOR UPDATE SKIP LOCKED` allow multiple relay instances to
work concurrently; consumers deduplicate using `eventId`.

The API imports `OutboxConfiguration`; this module does not depend on `api`.
Configuration, retry behavior, ordering guarantees, metrics, and operator
recovery are described in [docs/outbox.md](../docs/outbox.md).

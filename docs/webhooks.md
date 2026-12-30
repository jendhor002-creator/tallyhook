<!-- This document describes the Phase 5 reliable webhook delivery service. -->
# Reliable webhooks

Webhook endpoints subscribe to ledger event types. Ledger events arrive from
`tallyhook.ledger.events`; the API stores matching deliveries in PostgreSQL
before acknowledging the Kafka offset. Matching is tenant-scoped and the unique
`(endpoint_id, event_id)` constraint makes redelivery of a Kafka record harmless.

The `webhooks` module has no dependency on `api`. The API imports
`WebhooksConfiguration`, which provides the tenant API, manual-ack Kafka
consumer, RabbitMQ queue, scheduler, and delivery workers.

## Endpoint management

All routes require `X-Tenant-Id`; a resource owned by a different tenant
returns `404 Not Found`.

| Method | Route | Purpose |
| --- | --- | --- |
| `POST` | `/v1/webhooks` | Create an endpoint and generate a signing secret |
| `GET` | `/v1/webhooks` | List this tenant's endpoints |
| `PUT` | `/v1/webhooks/{endpointId}` | Update the URL and subscribed event types; optional `secret` rotates it |
| `DELETE` | `/v1/webhooks/{endpointId}` | Disable an endpoint |
| `GET` | `/v1/webhooks/{endpointId}/deliveries` | List endpoint deliveries |
| `GET` | `/v1/webhooks/{endpointId}/deliveries/{deliveryId}/attempts` | List delivery attempts |
| `POST` | `/v1/webhooks/{endpointId}/deliveries/{deliveryId}/replay` | Replay a `DEAD` delivery |

Create an endpoint:

```http
POST /v1/webhooks
X-Tenant-Id: demo-tenant
Content-Type: application/json

{"url":"https://hooks.example.com/tallyhook","eventTypes":["ledger.transaction.posted"]}
```

The `201 Created` response includes the generated endpoint secret exactly once:

```json
{
  "endpoint": {
    "id": "generated-uuid",
    "url": "https://hooks.example.com/tallyhook",
    "eventTypes": ["ledger.transaction.posted"],
    "enabled": true,
    "createdAt": "2026-01-01T00:00:00Z",
    "updatedAt": "2026-01-01T00:00:00Z"
  },
  "secret": "generated-secret"
}
```

Store this secret securely. It is encrypted with AES-256-GCM in PostgreSQL and
is never returned by list or update operations. Configure
`TALLYHOOK_WEBHOOK_ENCRYPTION_KEY` with a base64-encoded random 32-byte key.
Changing this key without re-encrypting stored endpoint secrets makes those
secrets unreadable; keep the key stable and back it up securely.

## Delivery request and signature

The request body is the original UTF-8 ledger event envelope. The service sends
these headers and does not follow redirects:

| Header | Value |
| --- | --- |
| `X-Tallyhook-Event-Id` | Stable UUID of the ledger event |
| `X-Tallyhook-Timestamp` | Unix timestamp in seconds |
| `X-Tallyhook-Signature` | `t=<timestamp>,v1=<lowercase-hex-HMAC>` |

Compute the signature over the exact raw body bytes:

```text
HMAC-SHA256(secret, ASCII(timestamp + ".") || raw_body)
```

Compare signatures in constant time and reject stale timestamps according to
the receiver's replay-protection policy. Retries reuse the event ID and body,
but receive a fresh timestamp and signature.

## Delivery lifecycle and recovery

PostgreSQL is authoritative for delivery status and attempt history. The
scheduler claims due records with `FOR UPDATE SKIP LOCKED`, writes a lease, and
then publishes a small delivery reference to durable RabbitMQ. Workers
atomically consume a lease before sending the request. A lost RabbitMQ publish,
duplicate queue message, or worker crash is recovered when its lease expires;
stale queue references cannot start a second concurrent attempt. Kafka offsets
are acknowledged only after the matching delivery inserts commit. Transient
database errors are retried without acknowledging the Kafka offset. Malformed
event envelopes are logged and discarded so a poison record cannot block its
partition.

Statuses are `PENDING`, `IN_PROGRESS`, `DELIVERED`, and `DEAD`. Any `2xx`
response is success; other response codes and connection failures are retried.
Retries use capped exponential backoff with jitter. After
`TALLYHOOK_WEBHOOKS_MAX_ATTEMPTS`, a failed delivery becomes `DEAD` and stops
automatic retries. Replay resets the delivery retry counter while retaining
the recorded attempt history.

Delivery is at least once: a receiver can process a request even if Tallyhook
crashes before persisting its response. Consumers should deduplicate using
`X-Tallyhook-Event-Id`. Ordering between deliveries is not guaranteed. Each
worker handles a bounded HTTP operation independently, so a slow or unavailable
destination does not synchronously block Kafka ingestion or other queued work.

## SSRF and network behavior

Destinations must use HTTPS and cannot include URL credentials or fragments.
The service rejects loopback, private, link-local, multicast, and reserved
addresses at endpoint creation/update and immediately before every connection.
It connects directly to one of the checked IP addresses, while retaining TLS
hostname verification and SNI, preventing DNS rebinding between the check and
connection. Redirects are not followed. Connect and read timeouts are bounded
and configurable.

For isolated tests only, private destinations can be permitted by setting
`TALLYHOOK_WEBHOOK_ALLOW_PRIVATE_ADDRESSES=true` with the `test` or `local`
Spring profile. Never enable this override in a deployed environment.

## Configuration and metrics

The corresponding environment variable names and local examples are listed in
[.env.example](../.env.example). Important settings include:

| Variable | Default | Purpose |
| --- | --- | --- |
| `TALLYHOOK_WEBHOOKS_ENABLED` | `true` | Enable consumer, scheduler, and workers |
| `TALLYHOOK_WEBHOOKS_TOPIC` | `tallyhook.ledger.events` | Kafka source topic |
| `TALLYHOOK_WEBHOOKS_QUEUE` | `tallyhook.webhooks.deliveries` | Durable RabbitMQ work queue |
| `TALLYHOOK_WEBHOOKS_POLL_INTERVAL` | `500ms` | Due-delivery scan interval |
| `TALLYHOOK_WEBHOOKS_BATCH_SIZE` | `50` | Maximum deliveries claimed per scan |
| `TALLYHOOK_WEBHOOKS_MAX_ATTEMPTS` | `10` | Attempts before `DEAD` |
| `TALLYHOOK_WEBHOOKS_BASE_BACKOFF` | `1s` | Initial retry delay |
| `TALLYHOOK_WEBHOOKS_MAX_BACKOFF` | `5m` | Retry delay cap |
| `TALLYHOOK_WEBHOOKS_BACKOFF_JITTER` | `0.2` | Relative retry jitter |
| `TALLYHOOK_WEBHOOKS_CLAIM_LEASE` | `1m` | Recovery window after a process crash |
| `TALLYHOOK_WEBHOOKS_CONNECT_TIMEOUT` | `2s` | TCP connect timeout |
| `TALLYHOOK_WEBHOOKS_READ_TIMEOUT` | `3s` | TLS/HTTP response timeout |
| `TALLYHOOK_WEBHOOK_ENCRYPTION_KEY` | unset | Base64-encoded 32-byte AES key; required to create/send |
| `TALLYHOOK_WEBHOOK_ALLOW_PRIVATE_ADDRESSES` | `false` | Test/local profile only |

Prometheus metrics include consumed/invalid event counters, enqueued work,
enqueue failures, HTTP attempts, successful/dead deliveries, and current
pending/dead delivery gauges. The provisioned Grafana dashboard includes
pending, dead-letter, and delivery-rate panels.

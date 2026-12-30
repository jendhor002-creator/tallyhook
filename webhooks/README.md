# Webhook delivery module

The `webhooks` module owns tenant-scoped webhook subscriptions, event
deduplication, PostgreSQL delivery state, leased RabbitMQ work, signed HTTPS
requests, retries, and delivery metrics. It does not depend on the `api`
module; the API imports `WebhooksConfiguration`.

Endpoints require a stable `TALLYHOOK_WEBHOOK_ENCRYPTION_KEY` for AES-GCM
secret encryption. The module uses public HTTPS destinations only and does not
guarantee delivery ordering. See [docs/webhooks.md](../docs/webhooks.md) for
the API, signature format, security controls, recovery behavior, and settings.

// This file registers webhook processing counters and durable queue gauges.
package io.tallyhook.webhooks

import io.micrometer.core.instrument.Counter
import io.micrometer.core.instrument.MeterRegistry
import org.springframework.jdbc.core.simple.JdbcClient
import org.springframework.stereotype.Component

@Component
class WebhookMetrics(
    registry: MeterRegistry,
    jdbc: JdbcClient,
) {
    val eventsConsumed: Counter = registry.counter("tallyhook.webhooks.events.consumed")
    val deliveriesEnqueued: Counter = registry.counter("tallyhook.webhooks.deliveries.enqueued")
    val enqueueFailures: Counter = registry.counter("tallyhook.webhooks.enqueue.failures")
    val attempts: Counter = registry.counter("tallyhook.webhooks.delivery.attempts")
    val failures: Counter = registry.counter("tallyhook.webhooks.delivery.failures")
    val delivered: Counter = registry.counter("tallyhook.webhooks.deliveries.succeeded")
    val dead: Counter = registry.counter("tallyhook.webhooks.deliveries.dead")
    val invalidEvents: Counter = registry.counter("tallyhook.webhooks.events.invalid")

    init {
        registry.gauge("tallyhook.webhooks.deliveries.pending", jdbc) {
            it
                .sql("SELECT COUNT(*) FROM webhook_deliveries WHERE status IN ('PENDING', 'IN_PROGRESS')")
                .query(Long::class.java)
                .single()
                .toDouble()
        }
        registry.gauge("tallyhook.webhooks.deliveries.dead.current", jdbc) {
            it
                .sql("SELECT COUNT(*) FROM webhook_deliveries WHERE status = 'DEAD'")
                .query(Long::class.java)
                .single()
                .toDouble()
        }
    }
}

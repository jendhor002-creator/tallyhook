// This file binds webhook ingestion, retry, lease, and network timeout settings.
package io.tallyhook.webhooks

import org.springframework.boot.context.properties.ConfigurationProperties
import java.time.Duration

@ConfigurationProperties("tallyhook.webhooks")
@Suppress("MagicNumber")
data class WebhookProperties(
    val enabled: Boolean = true,
    val topic: String = "tallyhook.ledger.events",
    val queue: String = "tallyhook.webhooks.deliveries",
    val pollInterval: Duration = Duration.ofMillis(500),
    val batchSize: Int = 50,
    val maxAttempts: Int = 10,
    val baseBackoff: Duration = Duration.ofSeconds(1),
    val maxBackoff: Duration = Duration.ofMinutes(5),
    val backoffJitter: Double = 0.2,
    val claimLease: Duration = Duration.ofMinutes(1),
    val connectTimeout: Duration = Duration.ofSeconds(2),
    val readTimeout: Duration = Duration.ofSeconds(3),
    val encryptionKey: String = "",
    val allowPrivateAddresses: Boolean = false,
    val listenerConcurrency: Int = 4,
) {
    init {
        require(batchSize > 0)
        require(maxAttempts > 0)
        require(listenerConcurrency > 0)
        require(backoffJitter in 0.0..1.0)
        require(!claimLease.isNegative && !claimLease.isZero)
        require(!connectTimeout.isNegative && !connectTimeout.isZero)
        require(!readTimeout.isNegative && !readTimeout.isZero)
        require(claimLease > connectTimeout + readTimeout) {
            "Webhook claim lease must exceed the combined connect and read timeouts."
        }
    }
}

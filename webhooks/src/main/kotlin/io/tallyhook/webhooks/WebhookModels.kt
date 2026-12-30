// This file defines webhook API payloads and persisted delivery representations.
package io.tallyhook.webhooks

import jakarta.validation.constraints.NotBlank
import jakarta.validation.constraints.NotEmpty
import jakarta.validation.constraints.Size
import java.time.Instant
import java.util.UUID

data class CreateWebhookRequest(
    @field:NotBlank
    @field:Size(max = 2048)
    val url: String,
    @field:NotEmpty
    val eventTypes: Set<@NotBlank String>,
)

data class UpdateWebhookRequest(
    @field:NotBlank
    @field:Size(max = 2048)
    val url: String,
    @field:NotEmpty
    val eventTypes: Set<@NotBlank String>,
    @field:Size(min = 16, max = 256)
    val secret: String? = null,
)

data class WebhookEndpointResponse(
    val id: UUID,
    val url: String,
    val eventTypes: Set<String>,
    val enabled: Boolean,
    val createdAt: Instant,
    val updatedAt: Instant,
)

data class CreatedWebhookResponse(
    val endpoint: WebhookEndpointResponse,
    val secret: String,
)

data class WebhookDeliveryResponse(
    val id: UUID,
    val endpointId: UUID,
    val eventId: UUID,
    val eventType: String,
    val status: String,
    val attempts: Int,
    val createdAt: Instant,
    val deliveredAt: Instant?,
    val nextAttemptAt: Instant,
    val lastError: String?,
)

data class WebhookAttemptResponse(
    val attemptNumber: Int,
    val startedAt: Instant,
    val completedAt: Instant?,
    val responseStatus: Int?,
    val error: String?,
)

data class StoredWebhookEndpoint(
    val id: UUID,
    val tenantId: String,
    val url: String,
    val encryptedSecret: String,
)

data class ClaimedWebhookDelivery(
    val id: UUID,
    val endpointId: UUID,
    val eventId: UUID,
    val eventType: String,
    val body: String,
    val attempts: Int,
    val leaseToken: UUID,
)

data class WebhookDeliveryMessage(
    val deliveryId: UUID,
    val leaseToken: UUID,
)

data class StartedWebhookAttempt(
    val number: Int,
    val eventId: UUID,
    val endpoint: StoredWebhookEndpoint,
    val body: String,
)

data class WebhookAttemptOutcome(
    val responseStatus: Int?,
    val error: String?,
    val delay: java.time.Duration,
    val maxAttempts: Int,
)

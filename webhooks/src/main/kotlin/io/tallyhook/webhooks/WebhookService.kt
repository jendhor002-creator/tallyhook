// This file validates and orchestrates tenant-scoped webhook management operations.
package io.tallyhook.webhooks

import org.springframework.http.HttpStatus
import org.springframework.stereotype.Service
import org.springframework.web.server.ResponseStatusException
import java.util.UUID

@Service
@Suppress("MagicNumber", "TooManyFunctions")
class WebhookService(
    private val store: WebhookStore,
    private val crypto: WebhookCrypto,
    private val urlPolicy: WebhookUrlPolicy,
) {
    fun create(
        tenantId: String,
        request: CreateWebhookRequest,
    ): CreatedWebhookResponse {
        requireTenant(tenantId)
        validateTypes(request.eventTypes)
        val url = validateUrl(request.url)
        val secret = crypto.newSecret()
        val endpoint = store.insertEndpoint(tenantId, url, request.eventTypes, crypto.encrypt(secret))
        return CreatedWebhookResponse(endpoint, secret)
    }

    fun list(tenantId: String): List<WebhookEndpointResponse> {
        requireTenant(tenantId)
        return store.listEndpoints(tenantId)
    }

    fun update(
        tenantId: String,
        endpointId: UUID,
        request: UpdateWebhookRequest,
    ): WebhookEndpointResponse {
        requireTenant(tenantId)
        validateTypes(request.eventTypes)
        val url = validateUrl(request.url)
        val encryptedSecret = request.secret?.let(crypto::encrypt)
        return store.updateEndpoint(tenantId, endpointId, url, request.eventTypes, encryptedSecret)
            ?: notFound()
    }

    fun disable(
        tenantId: String,
        endpointId: UUID,
    ) {
        requireTenant(tenantId)
        if (!store.disableEndpoint(tenantId, endpointId)) {
            notFound()
        }
    }

    fun deliveries(
        tenantId: String,
        endpointId: UUID,
    ): List<WebhookDeliveryResponse> {
        requireTenant(tenantId)
        if (!store.endpointExists(tenantId, endpointId)) notFound()
        return store.listDeliveries(tenantId, endpointId)
    }

    fun attempts(
        tenantId: String,
        endpointId: UUID,
        deliveryId: UUID,
    ): List<WebhookAttemptResponse> {
        requireTenant(tenantId)
        val attempts = store.listAttempts(tenantId, endpointId, deliveryId)
        if (!store.deliveryExists(tenantId, endpointId, deliveryId)) notFound()
        return attempts
    }

    fun replay(
        tenantId: String,
        endpointId: UUID,
        deliveryId: UUID,
    ) {
        requireTenant(tenantId)
        if (!store.replay(tenantId, endpointId, deliveryId)) {
            notFound()
        }
    }

    private fun validateTypes(eventTypes: Set<String>) {
        if (eventTypes.isEmpty() || eventTypes.any { it.isBlank() || it.length > 255 }) {
            throw ResponseStatusException(HttpStatus.BAD_REQUEST, "At least one valid event type is required.")
        }
    }

    private fun requireTenant(tenantId: String) {
        if (tenantId.isBlank() || tenantId.length > 255) {
            throw ResponseStatusException(HttpStatus.BAD_REQUEST, "X-Tenant-Id is invalid.")
        }
    }

    private fun validateUrl(value: String): String =
        try {
            urlPolicy.validate(value).toASCIIString()
        } catch (exception: IllegalArgumentException) {
            throw ResponseStatusException(HttpStatus.BAD_REQUEST, exception.message, exception)
        }

    private fun notFound(): Nothing = throw ResponseStatusException(HttpStatus.NOT_FOUND)
}

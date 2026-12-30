// This file exposes tenant-scoped webhook endpoint and delivery management routes.
package io.tallyhook.webhooks

import jakarta.validation.Valid
import org.springframework.http.ResponseEntity
import org.springframework.web.bind.annotation.DeleteMapping
import org.springframework.web.bind.annotation.GetMapping
import org.springframework.web.bind.annotation.PathVariable
import org.springframework.web.bind.annotation.PostMapping
import org.springframework.web.bind.annotation.PutMapping
import org.springframework.web.bind.annotation.RequestBody
import org.springframework.web.bind.annotation.RequestHeader
import org.springframework.web.bind.annotation.RequestMapping
import org.springframework.web.bind.annotation.RestController
import java.net.URI
import java.util.UUID

@RestController
@RequestMapping("/v1/webhooks")
class WebhookController(
    private val service: WebhookService,
) {
    @PostMapping
    fun create(
        @RequestHeader("X-Tenant-Id") tenantId: String,
        @Valid @RequestBody request: CreateWebhookRequest,
    ): ResponseEntity<CreatedWebhookResponse> {
        val result = service.create(tenantId, request)
        return ResponseEntity.created(URI.create("/v1/webhooks/${result.endpoint.id}")).body(result)
    }

    @GetMapping
    fun list(
        @RequestHeader("X-Tenant-Id") tenantId: String,
    ): List<WebhookEndpointResponse> = service.list(tenantId)

    @PutMapping("/{endpointId}")
    fun update(
        @RequestHeader("X-Tenant-Id") tenantId: String,
        @PathVariable endpointId: UUID,
        @Valid @RequestBody request: UpdateWebhookRequest,
    ): WebhookEndpointResponse = service.update(tenantId, endpointId, request)

    @DeleteMapping("/{endpointId}")
    fun disable(
        @RequestHeader("X-Tenant-Id") tenantId: String,
        @PathVariable endpointId: UUID,
    ): ResponseEntity<Void> {
        service.disable(tenantId, endpointId)
        return ResponseEntity.noContent().build()
    }

    @GetMapping("/{endpointId}/deliveries")
    fun deliveries(
        @RequestHeader("X-Tenant-Id") tenantId: String,
        @PathVariable endpointId: UUID,
    ): List<WebhookDeliveryResponse> = service.deliveries(tenantId, endpointId)

    @GetMapping("/{endpointId}/deliveries/{deliveryId}/attempts")
    fun attempts(
        @RequestHeader("X-Tenant-Id") tenantId: String,
        @PathVariable endpointId: UUID,
        @PathVariable deliveryId: UUID,
    ): List<WebhookAttemptResponse> = service.attempts(tenantId, endpointId, deliveryId)

    @PostMapping("/{endpointId}/deliveries/{deliveryId}/replay")
    fun replay(
        @RequestHeader("X-Tenant-Id") tenantId: String,
        @PathVariable endpointId: UUID,
        @PathVariable deliveryId: UUID,
    ): ResponseEntity<Void> {
        service.replay(tenantId, endpointId, deliveryId)
        return ResponseEntity.accepted().build()
    }
}

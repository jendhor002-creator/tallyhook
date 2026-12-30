// This file persists tenant-scoped endpoints, event deduplication, delivery leases, and attempts.
package io.tallyhook.webhooks

import com.fasterxml.jackson.databind.ObjectMapper
import org.springframework.jdbc.core.simple.JdbcClient
import org.springframework.stereotype.Repository
import org.springframework.transaction.annotation.Transactional
import java.sql.ResultSet
import java.time.Duration
import java.util.UUID

@Repository
@Suppress("TooManyFunctions", "MagicNumber")
class WebhookStore(
    private val jdbc: JdbcClient,
    private val objectMapper: ObjectMapper,
) {
    fun insertEndpoint(
        tenantId: String,
        url: String,
        eventTypes: Set<String>,
        encryptedSecret: String,
    ): WebhookEndpointResponse {
        val endpointId = UUID.randomUUID()
        return jdbc
            .sql(
                """
                INSERT INTO webhook_endpoints (id, tenant_id, url, event_types, encrypted_secret)
                VALUES (:id, :tenantId, :url, CAST(:eventTypes AS JSONB), :encryptedSecret)
                RETURNING id, url, event_types::TEXT AS event_types, enabled, created_at, updated_at
                """.trimIndent(),
            ).param("id", endpointId)
            .param("tenantId", tenantId)
            .param("url", url)
            .param("eventTypes", objectMapper.writeValueAsString(eventTypes))
            .param("encryptedSecret", encryptedSecret)
            .query { rs, _ -> mapEndpoint(rs) }
            .single()
    }

    fun listEndpoints(tenantId: String): List<WebhookEndpointResponse> =
        jdbc
            .sql(
                """
                SELECT id, url, event_types::TEXT AS event_types, enabled, created_at, updated_at
                FROM webhook_endpoints WHERE tenant_id = :tenantId ORDER BY created_at DESC
                """.trimIndent(),
            ).param("tenantId", tenantId)
            .query { rs, _ -> mapEndpoint(rs) }
            .list()

    fun updateEndpoint(
        tenantId: String,
        endpointId: UUID,
        url: String,
        eventTypes: Set<String>,
        encryptedSecret: String?,
    ): WebhookEndpointResponse? =
        jdbc
            .sql(
                """
                UPDATE webhook_endpoints
                SET url = :url, event_types = CAST(:eventTypes AS JSONB),
                    encrypted_secret = COALESCE(:encryptedSecret, encrypted_secret),
                    updated_at = now()
                WHERE tenant_id = :tenantId AND id = :endpointId
                RETURNING id, url, event_types::TEXT AS event_types, enabled, created_at, updated_at
                """.trimIndent(),
            ).param("tenantId", tenantId)
            .param("endpointId", endpointId)
            .param("url", url)
            .param("eventTypes", objectMapper.writeValueAsString(eventTypes))
            .param("encryptedSecret", encryptedSecret)
            .query { rs, _ -> mapEndpoint(rs) }
            .list()
            .firstOrNull()

    fun disableEndpoint(
        tenantId: String,
        endpointId: UUID,
    ): Boolean =
        jdbc
            .sql(
                """
                UPDATE webhook_endpoints SET enabled = FALSE, updated_at = now()
                WHERE tenant_id = :tenantId AND id = :endpointId AND enabled
                """.trimIndent(),
            ).param("tenantId", tenantId)
            .param("endpointId", endpointId)
            .update() == 1

    fun endpointExists(
        tenantId: String,
        endpointId: UUID,
    ): Boolean =
        jdbc
            .sql("SELECT EXISTS (SELECT 1 FROM webhook_endpoints WHERE tenant_id = :tenantId AND id = :endpointId)")
            .param("tenantId", tenantId)
            .param("endpointId", endpointId)
            .query(Boolean::class.java)
            .single()

    fun deliveryExists(
        tenantId: String,
        endpointId: UUID,
        deliveryId: UUID,
    ): Boolean =
        jdbc
            .sql(
                """
                SELECT EXISTS (
                    SELECT 1 FROM webhook_deliveries
                    WHERE tenant_id = :tenantId AND endpoint_id = :endpointId AND id = :deliveryId
                )
                """.trimIndent(),
            ).param("tenantId", tenantId)
            .param("endpointId", endpointId)
            .param("deliveryId", deliveryId)
            .query(Boolean::class.java)
            .single()

    @Transactional
    fun recordEvent(
        eventId: UUID,
        tenantId: String,
        eventType: String,
        rawBody: String,
    ): Int =
        jdbc
            .sql(
                """
                INSERT INTO webhook_deliveries
                    (id, endpoint_id, tenant_id, event_id, event_type, event_body)
                SELECT gen_random_uuid(), endpoint.id, endpoint.tenant_id, :eventId, :eventType, :rawBody
                FROM webhook_endpoints endpoint
                WHERE endpoint.tenant_id = :tenantId AND endpoint.enabled
                  AND endpoint.event_types ? :eventType
                ON CONFLICT (endpoint_id, event_id) DO NOTHING
                """.trimIndent(),
            ).param("eventId", eventId)
            .param("eventType", eventType)
            .param("rawBody", rawBody)
            .param("tenantId", tenantId)
            .update()

    fun listDeliveries(
        tenantId: String,
        endpointId: UUID,
    ): List<WebhookDeliveryResponse> =
        jdbc
            .sql(
                """
                SELECT id, endpoint_id, event_id, event_type, status, attempts, created_at,
                       delivered_at, next_attempt_at, last_error
                FROM webhook_deliveries
                WHERE tenant_id = :tenantId AND endpoint_id = :endpointId
                ORDER BY created_at DESC
                """.trimIndent(),
            ).param("tenantId", tenantId)
            .param("endpointId", endpointId)
            .query { rs, _ -> mapDelivery(rs) }
            .list()

    fun listAttempts(
        tenantId: String,
        endpointId: UUID,
        deliveryId: UUID,
    ): List<WebhookAttemptResponse> =
        jdbc
            .sql(
                """
                SELECT attempt.attempt_number, attempt.started_at, attempt.completed_at,
                       attempt.response_status, attempt.error
                FROM webhook_delivery_attempts attempt
                JOIN webhook_deliveries delivery ON delivery.id = attempt.delivery_id
                WHERE delivery.tenant_id = :tenantId
                  AND delivery.endpoint_id = :endpointId AND delivery.id = :deliveryId
                ORDER BY attempt.id
                """.trimIndent(),
            ).param("tenantId", tenantId)
            .param("endpointId", endpointId)
            .param("deliveryId", deliveryId)
            .query { rs, _ ->
                WebhookAttemptResponse(
                    attemptNumber = rs.getInt("attempt_number"),
                    startedAt = rs.getTimestamp("started_at").toInstant(),
                    completedAt = rs.getTimestamp("completed_at")?.toInstant(),
                    responseStatus = rs.getInt("response_status").let { if (rs.wasNull()) null else it },
                    error = rs.getString("error"),
                )
            }.list()

    fun replay(
        tenantId: String,
        endpointId: UUID,
        deliveryId: UUID,
    ): Boolean =
        jdbc
            .sql(
                """
                UPDATE webhook_deliveries
                SET status = 'PENDING', attempts = 0, next_attempt_at = now(), last_error = NULL,
                    lease_token = NULL, lease_until = NULL, lease_started_at = NULL
                WHERE tenant_id = :tenantId AND endpoint_id = :endpointId AND id = :deliveryId
                  AND status = 'DEAD'
                """.trimIndent(),
            ).param("tenantId", tenantId)
            .param("endpointId", endpointId)
            .param("deliveryId", deliveryId)
            .update() == 1

    @Transactional
    fun claimDueBatch(
        batchSize: Int,
        maxAttempts: Int,
        lease: Duration,
    ): List<ClaimedWebhookDelivery> {
        completeExpiredAttempts()
        markExhaustedExpiredDeliveries(maxAttempts)
        val token = UUID.randomUUID()
        return claimDueRows(batchSize, maxAttempts, lease, token)
    }

    private fun completeExpiredAttempts() {
        jdbc
            .sql(
                """
                UPDATE webhook_delivery_attempts attempt
                SET completed_at = now(), error = 'Delivery lease expired before the attempt completed.'
                WHERE attempt.id IN (
                    SELECT latest.id
                    FROM webhook_delivery_attempts latest
                    JOIN webhook_deliveries delivery ON delivery.id = latest.delivery_id
                    WHERE delivery.status = 'IN_PROGRESS' AND delivery.lease_until < now()
                      AND delivery.lease_started_at IS NOT NULL AND latest.completed_at IS NULL
                      AND latest.id = (
                          SELECT MAX(open_attempt.id)
                          FROM webhook_delivery_attempts open_attempt
                          WHERE open_attempt.delivery_id = delivery.id AND open_attempt.completed_at IS NULL
                      )
                )
                """.trimIndent(),
            ).update()
    }

    private fun markExhaustedExpiredDeliveries(maxAttempts: Int) {
        jdbc
            .sql(
                """
                UPDATE webhook_deliveries
                SET status = 'DEAD', last_error = COALESCE(last_error, 'Delivery lease expired after maximum attempts.'),
                    lease_token = NULL, lease_until = NULL, lease_started_at = NULL
                WHERE status = 'IN_PROGRESS' AND attempts >= :maxAttempts AND lease_until < now()
                """.trimIndent(),
            ).param("maxAttempts", maxAttempts)
            .update()
    }

    private fun claimDueRows(
        batchSize: Int,
        maxAttempts: Int,
        lease: Duration,
        token: UUID,
    ): List<ClaimedWebhookDelivery> =
        jdbc
            .sql(
                """
                WITH due AS (
                    SELECT id FROM webhook_deliveries
                    WHERE attempts < :maxAttempts AND next_attempt_at <= now()
                      AND (status = 'PENDING' OR
                           (status = 'IN_PROGRESS' AND lease_until < now()))
                    ORDER BY next_attempt_at, created_at
                    FOR UPDATE SKIP LOCKED LIMIT :batchSize
                )
                UPDATE webhook_deliveries delivery
                SET status = 'IN_PROGRESS', lease_token = :leaseToken,
                    lease_until = now() + (:leaseMillis * INTERVAL '1 millisecond'),
                    lease_started_at = NULL
                FROM due
                WHERE delivery.id = due.id
                RETURNING delivery.id, delivery.endpoint_id, delivery.event_id, delivery.event_type,
                          delivery.event_body, delivery.attempts, delivery.lease_token
                """.trimIndent(),
            ).param("maxAttempts", maxAttempts)
            .param("batchSize", batchSize)
            .param("leaseToken", token)
            .param("leaseMillis", lease.toMillis())
            .query { rs, _ ->
                ClaimedWebhookDelivery(
                    id = rs.getObject("id", UUID::class.java),
                    endpointId = rs.getObject("endpoint_id", UUID::class.java),
                    eventId = rs.getObject("event_id", UUID::class.java),
                    eventType = rs.getString("event_type"),
                    body = rs.getString("event_body"),
                    attempts = rs.getInt("attempts"),
                    leaseToken = rs.getObject("lease_token", UUID::class.java),
                )
            }.list()

    @Transactional
    fun startAttempt(message: WebhookDeliveryMessage): StartedWebhookAttempt? {
        val record =
            jdbc
                .sql(
                    """
                    UPDATE webhook_deliveries delivery
                    SET attempts = attempts + 1, lease_started_at = now()
                    FROM webhook_endpoints endpoint
                    WHERE delivery.id = :deliveryId AND delivery.lease_token = :leaseToken
                      AND delivery.status = 'IN_PROGRESS' AND delivery.lease_started_at IS NULL
                      AND endpoint.id = delivery.endpoint_id
                    RETURNING delivery.attempts, delivery.event_id, delivery.event_body, endpoint.id AS endpoint_id,
                              endpoint.tenant_id, endpoint.url, endpoint.encrypted_secret
                    """.trimIndent(),
                ).param("deliveryId", message.deliveryId)
                .param("leaseToken", message.leaseToken)
                .query { rs, _ ->
                    StartedWebhookAttempt(
                        number = rs.getInt("attempts"),
                        eventId = rs.getObject("event_id", UUID::class.java),
                        endpoint =
                            StoredWebhookEndpoint(
                                id = rs.getObject("endpoint_id", UUID::class.java),
                                tenantId = rs.getString("tenant_id"),
                                url = rs.getString("url"),
                                encryptedSecret = rs.getString("encrypted_secret"),
                            ),
                        body = rs.getString("event_body"),
                    )
                }.list()
                .firstOrNull() ?: return null
        jdbc
            .sql(
                """
                INSERT INTO webhook_delivery_attempts (delivery_id, attempt_number)
                VALUES (:deliveryId, :attemptNumber)
                """.trimIndent(),
            ).param("deliveryId", message.deliveryId)
            .param("attemptNumber", record.number)
            .update()
        return record
    }

    @Transactional
    fun completeAttempt(
        message: WebhookDeliveryMessage,
        attemptNumber: Int,
        outcome: WebhookAttemptOutcome,
    ): Boolean {
        val delivered = outcome.responseStatus in SUCCESS_STATUS_MIN..SUCCESS_STATUS_MAX
        val dead = !delivered && attemptNumber >= outcome.maxAttempts
        val status =
            if (delivered) {
                "DELIVERED"
            } else if (dead) {
                "DEAD"
            } else {
                "PENDING"
            }
        val updated =
            jdbc
                .sql(
                    """
                    UPDATE webhook_deliveries
                    SET status = :status, delivered_at = CASE WHEN :delivered THEN now() ELSE NULL END,
                        next_attempt_at = CASE WHEN :delivered OR :dead THEN next_attempt_at
                            ELSE now() + (:delayMillis * INTERVAL '1 millisecond') END,
                        last_error = :error, lease_token = NULL, lease_until = NULL, lease_started_at = NULL
                    WHERE id = :deliveryId AND lease_token = :leaseToken AND status = 'IN_PROGRESS'
                    """.trimIndent(),
                ).param("status", status)
                .param("delivered", delivered)
                .param("dead", dead)
                .param("delayMillis", outcome.delay.toMillis())
                .param("error", outcome.error?.take(MAX_ERROR_LENGTH))
                .param("deliveryId", message.deliveryId)
                .param("leaseToken", message.leaseToken)
                .update() == 1
        if (updated) {
            jdbc
                .sql(
                    """
                    UPDATE webhook_delivery_attempts
                    SET completed_at = now(), response_status = :responseStatus, error = :error
                    WHERE id = (
                        SELECT id FROM webhook_delivery_attempts
                        WHERE delivery_id = :deliveryId AND attempt_number = :attemptNumber
                        ORDER BY id DESC LIMIT 1
                    )
                    """.trimIndent(),
                ).param("responseStatus", outcome.responseStatus)
                .param("error", outcome.error?.take(MAX_ERROR_LENGTH))
                .param("deliveryId", message.deliveryId)
                .param("attemptNumber", attemptNumber)
                .update()
        }
        return updated
    }

    private fun mapEndpoint(rs: ResultSet): WebhookEndpointResponse =
        WebhookEndpointResponse(
            id = rs.getObject("id", UUID::class.java),
            url = rs.getString("url"),
            eventTypes = objectMapper.readValue(rs.getString("event_types"), Array<String>::class.java).toSet(),
            enabled = rs.getBoolean("enabled"),
            createdAt = rs.getTimestamp("created_at").toInstant(),
            updatedAt = rs.getTimestamp("updated_at").toInstant(),
        )

    private fun mapDelivery(rs: ResultSet): WebhookDeliveryResponse =
        WebhookDeliveryResponse(
            id = rs.getObject("id", UUID::class.java),
            endpointId = rs.getObject("endpoint_id", UUID::class.java),
            eventId = rs.getObject("event_id", UUID::class.java),
            eventType = rs.getString("event_type"),
            status = rs.getString("status"),
            attempts = rs.getInt("attempts"),
            createdAt = rs.getTimestamp("created_at").toInstant(),
            deliveredAt = rs.getTimestamp("delivered_at")?.toInstant(),
            nextAttemptAt = rs.getTimestamp("next_attempt_at").toInstant(),
            lastError = rs.getString("last_error"),
        )

    private companion object {
        const val SUCCESS_STATUS_MIN = 200
        const val SUCCESS_STATUS_MAX = 299
        const val MAX_ERROR_LENGTH = 2_000
    }
}

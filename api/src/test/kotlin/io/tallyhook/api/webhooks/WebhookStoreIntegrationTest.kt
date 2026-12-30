// This test verifies webhook idempotency, tenant isolation, retry exhaustion, and lease recovery in PostgreSQL.
package io.tallyhook.api.webhooks

import com.fasterxml.jackson.databind.ObjectMapper
import io.tallyhook.webhooks.WebhookAttemptOutcome
import io.tallyhook.webhooks.WebhookCrypto
import io.tallyhook.webhooks.WebhookDeliveryMessage
import io.tallyhook.webhooks.WebhookProperties
import io.tallyhook.webhooks.WebhookService
import io.tallyhook.webhooks.WebhookStore
import io.tallyhook.webhooks.WebhookUrlPolicy
import org.flywaydb.core.Flyway
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertNotEquals
import org.junit.jupiter.api.Assertions.assertNotNull
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import org.springframework.jdbc.core.simple.JdbcClient
import org.springframework.jdbc.datasource.DriverManagerDataSource
import org.springframework.web.server.ResponseStatusException
import org.testcontainers.containers.PostgreSQLContainer
import org.testcontainers.junit.jupiter.Container
import org.testcontainers.junit.jupiter.Testcontainers
import java.time.Duration
import java.util.Base64
import java.util.UUID

@Testcontainers(disabledWithoutDocker = true)
class WebhookStoreIntegrationTest {
    private lateinit var jdbc: JdbcClient
    private lateinit var store: WebhookStore
    private lateinit var service: WebhookService

    @BeforeEach
    fun prepareDatabase() {
        val dataSource =
            DriverManagerDataSource(postgres.jdbcUrl, postgres.username, postgres.password)
                .apply { setDriverClassName("org.postgresql.Driver") }
        Flyway
            .configure()
            .dataSource(dataSource)
            .locations("classpath:db/migration")
            .load()
            .migrate()
        jdbc = JdbcClient.create(dataSource)
        store = WebhookStore(jdbc, ObjectMapper())
        val properties =
            WebhookProperties(
                encryptionKey = Base64.getEncoder().encodeToString(ByteArray(32) { it.toByte() }),
                claimLease = Duration.ofSeconds(2),
                connectTimeout = Duration.ofMillis(50),
                readTimeout = Duration.ofMillis(50),
            )
        service = WebhookService(store, WebhookCrypto(properties), WebhookUrlPolicy(properties))
        jdbc.sql("TRUNCATE webhook_delivery_attempts, webhook_deliveries, webhook_endpoints CASCADE").update()
    }

    @Test
    fun `duplicate Kafka events create one delivery and endpoint lookups remain tenant scoped`() {
        val endpoint = endpoint("tenant-a")
        val eventId = UUID.randomUUID()
        val raw = event(eventId, "tenant-a")

        assertEquals(1, store.recordEvent(eventId, "tenant-a", "ledger.transaction.posted", raw))
        assertEquals(0, store.recordEvent(eventId, "tenant-a", "ledger.transaction.posted", raw))
        assertEquals(1, store.listDeliveries("tenant-a", endpoint.id).size)
        assertThrows(ResponseStatusException::class.java) {
            service.deliveries("tenant-b", endpoint.id)
        }
    }

    @Test
    fun `retries dead letter at the configured maximum and allows replay`() {
        val endpoint = endpoint("tenant-retry")
        val eventId = UUID.randomUUID()
        store.recordEvent(eventId, "tenant-retry", "ledger.transaction.posted", event(eventId, "tenant-retry"))
        var claim = store.claimDueBatch(1, 2, Duration.ofSeconds(2)).single()

        repeat(2) { index ->
            val message = WebhookDeliveryMessage(claim.id, claim.leaseToken)
            val attempt = store.startAttempt(message)!!
            assertEquals(index + 1, attempt.number)
            store.completeAttempt(
                message,
                attempt.number,
                WebhookAttemptOutcome(503, "unavailable", Duration.ZERO, 2),
            )
            if (index == 0) claim = store.claimDueBatch(1, 2, Duration.ofSeconds(2)).single()
        }

        val dead = store.listDeliveries("tenant-retry", endpoint.id).single()
        assertEquals("DEAD", dead.status)
        assertEquals(2, dead.attempts)
        assertEquals(2, store.listAttempts("tenant-retry", endpoint.id, dead.id).size)
        assertThrows(ResponseStatusException::class.java) {
            service.replay("another-tenant", endpoint.id, dead.id)
        }
        service.replay("tenant-retry", endpoint.id, dead.id)
        assertEquals("PENDING", store.listDeliveries("tenant-retry", endpoint.id).single().status)
    }

    @Test
    fun `expired claims are safely reclaimed after dispatcher or worker crashes`() {
        val endpoint = endpoint("tenant-crash")
        val eventId = UUID.randomUUID()
        store.recordEvent(eventId, "tenant-crash", "ledger.transaction.posted", event(eventId, "tenant-crash"))
        val lease = Duration.ofMillis(40)
        val firstClaim = store.claimDueBatch(1, 3, lease).single()
        Thread.sleep(120)

        val reclaimed = store.claimDueBatch(1, 3, lease).single()
        assertNotEquals(firstClaim.leaseToken, reclaimed.leaseToken)
        val firstAttempt =
            store.startAttempt(WebhookDeliveryMessage(reclaimed.id, reclaimed.leaseToken))!!
        Thread.sleep(120)

        val recoveredAfterWorkerCrash = store.claimDueBatch(1, 3, lease).single()
        assertNotEquals(reclaimed.leaseToken, recoveredAfterWorkerCrash.leaseToken)
        val retry =
            store.startAttempt(
                WebhookDeliveryMessage(recoveredAfterWorkerCrash.id, recoveredAfterWorkerCrash.leaseToken),
            )
        assertEquals(2, retry?.number)
        assertTrue(firstAttempt.number < retry!!.number)
        val history = store.listAttempts("tenant-crash", endpoint.id, reclaimed.id)
        assertEquals(2, history.size)
        assertNotNull(history.first().completedAt)
        assertTrue(history.first().error!!.contains("lease expired"))
        assertNull(history.last().completedAt)
    }

    private fun endpoint(tenant: String) =
        store.insertEndpoint(
            tenantId = tenant,
            url = "https://example.invalid/webhook",
            eventTypes = setOf("ledger.transaction.posted"),
            encryptedSecret = "encrypted",
        )

    private fun event(
        eventId: UUID,
        tenantId: String,
    ): String =
        ObjectMapper().writeValueAsString(
            mapOf(
                "eventId" to eventId,
                "eventType" to "ledger.transaction.posted",
                "tenantId" to tenantId,
                "schemaVersion" to 1,
            ),
        )

    companion object {
        @Container
        @JvmStatic
        val postgres = PostgreSQLContainer<Nothing>("postgres:16-alpine")
    }
}

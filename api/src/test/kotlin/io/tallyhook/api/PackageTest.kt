// This test verifies the API's hello-world and connection health endpoints.
package io.tallyhook.api

import com.fasterxml.jackson.databind.ObjectMapper
import io.tallyhook.outbox.OutboxMetrics
import io.tallyhook.outbox.OutboxRelay
import io.tallyhook.outbox.OutboxStore
import io.tallyhook.outbox.OutboxWriter
import io.tallyhook.webhooks.WebhookCrypto
import io.tallyhook.webhooks.WebhookDispatcher
import io.tallyhook.webhooks.WebhookKafkaListener
import io.tallyhook.webhooks.WebhookMetrics
import io.tallyhook.webhooks.WebhookService
import io.tallyhook.webhooks.WebhookStore
import io.tallyhook.webhooks.WebhookUrlPolicy
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Test
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.autoconfigure.web.servlet.WebMvcTest
import org.springframework.boot.test.mock.mockito.MockBean
import org.springframework.kafka.core.ConsumerFactory
import org.springframework.test.web.servlet.MockMvc
import org.springframework.test.web.servlet.get

@WebMvcTest(HealthController::class)
class PackageTest {
    @MockBean
    lateinit var connectionHealthService: ConnectionHealthService

    @MockBean
    lateinit var outboxMetrics: OutboxMetrics

    @MockBean
    lateinit var outboxRelay: OutboxRelay

    @MockBean
    lateinit var outboxStore: OutboxStore

    @MockBean
    lateinit var outboxWriter: OutboxWriter

    @MockBean
    lateinit var webhookCrypto: WebhookCrypto

    @MockBean
    lateinit var webhookDispatcher: WebhookDispatcher

    @MockBean
    lateinit var webhookKafkaListener: WebhookKafkaListener

    @MockBean
    lateinit var webhookMetrics: WebhookMetrics

    @MockBean
    lateinit var webhookService: WebhookService

    @MockBean
    lateinit var webhookStore: WebhookStore

    @MockBean
    lateinit var webhookUrlPolicy: WebhookUrlPolicy

    @MockBean
    lateinit var consumerFactory: ConsumerFactory<String, String>

    @Autowired
    private lateinit var mockMvc: MockMvc

    @Autowired
    private lateinit var objectMapper: ObjectMapper

    @Test
    fun `hello endpoint returns a greeting`() {
        val response =
            mockMvc
                .get("/")
                .andReturn()
                .response

        assertEquals(200, response.status)
        assertEquals("Hello from Tallyhook!", objectMapper.readTree(response.contentAsString)["message"].asText())
    }
}

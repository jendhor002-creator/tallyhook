// This file creates durable webhook deliveries before acknowledging consumed ledger events.
package io.tallyhook.webhooks

import com.fasterxml.jackson.core.JsonProcessingException
import com.fasterxml.jackson.databind.ObjectMapper
import org.slf4j.LoggerFactory
import org.springframework.kafka.annotation.KafkaListener
import org.springframework.kafka.support.Acknowledgment
import org.springframework.stereotype.Component
import java.util.UUID

@Component
class WebhookKafkaListener(
    private val objectMapper: ObjectMapper,
    private val store: WebhookStore,
    private val metrics: WebhookMetrics,
) {
    @KafkaListener(
        topics = ["\${tallyhook.webhooks.topic:tallyhook.ledger.events}"],
        containerFactory = "webhookKafkaListenerContainerFactory",
        autoStartup = "\${tallyhook.webhooks.enabled:true}",
    )
    fun onEvent(
        rawBody: String,
        acknowledgment: Acknowledgment,
    ) {
        try {
            val event = objectMapper.readTree(rawBody)
            val eventId = UUID.fromString(event.path("eventId").asText())
            val tenantId = event.path("tenantId").asText()
            val eventType = event.path("eventType").asText()
            require(tenantId.isNotBlank() && eventType.isNotBlank()) { "Ledger event envelope is incomplete." }
            store.recordEvent(eventId, tenantId, eventType, rawBody)
            metrics.eventsConsumed.increment()
        } catch (exception: JsonProcessingException) {
            rejectMalformed(rawBody, exception)
        } catch (exception: IllegalArgumentException) {
            rejectMalformed(rawBody, exception)
        }
        acknowledgment.acknowledge()
    }

    private fun rejectMalformed(
        rawBody: String,
        exception: Exception,
    ) {
        logger.warn("Discarding malformed ledger event ({} chars): {}", rawBody.length, exception.message)
        metrics.invalidEvents.increment()
    }

    private companion object {
        val logger = LoggerFactory.getLogger(WebhookKafkaListener::class.java)
    }
}

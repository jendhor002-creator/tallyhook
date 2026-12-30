// This file imports webhook infrastructure and configures manual-ack Kafka and durable RabbitMQ.
package io.tallyhook.webhooks

import jakarta.annotation.PostConstruct
import org.springframework.amqp.core.Queue
import org.springframework.amqp.core.QueueBuilder
import org.springframework.boot.context.properties.EnableConfigurationProperties
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import org.springframework.context.annotation.Import
import org.springframework.core.env.Environment
import org.springframework.kafka.annotation.EnableKafka
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory
import org.springframework.kafka.core.ConsumerFactory
import org.springframework.kafka.listener.ContainerProperties
import org.springframework.kafka.listener.DefaultErrorHandler
import org.springframework.scheduling.annotation.EnableScheduling
import org.springframework.util.backoff.FixedBackOff

@Configuration
@EnableKafka
@EnableScheduling
@EnableConfigurationProperties(WebhookProperties::class)
@Import(
    WebhookController::class,
    WebhookCrypto::class,
    WebhookDispatcher::class,
    WebhookKafkaListener::class,
    WebhookMetrics::class,
    WebhookService::class,
    WebhookStore::class,
    WebhookUrlPolicy::class,
)
class WebhooksConfiguration(
    private val properties: WebhookProperties,
    private val environment: Environment,
) {
    @Bean
    fun webhookDeliveryQueue(properties: WebhookProperties): Queue = QueueBuilder.durable(properties.queue).build()

    @Bean
    fun webhookKafkaListenerContainerFactory(
        consumerFactory: ConsumerFactory<String, String>,
        properties: WebhookProperties,
    ): ConcurrentKafkaListenerContainerFactory<String, String> =
        ConcurrentKafkaListenerContainerFactory<String, String>().apply {
            setConsumerFactory(consumerFactory)
            setConcurrency(properties.listenerConcurrency)
            containerProperties.ackMode = ContainerProperties.AckMode.MANUAL
            setCommonErrorHandler(
                DefaultErrorHandler(FixedBackOff(DATABASE_RETRY_INTERVAL_MS, FixedBackOff.UNLIMITED_ATTEMPTS)).apply {
                    setAckAfterHandle(false)
                    setCommitRecovered(false)
                },
            )
        }

    @PostConstruct
    fun validatePrivateAddressOverride() {
        if (properties.allowPrivateAddresses) {
            require(environment.activeProfiles.any { it == "local" || it == "test" }) {
                "Private webhook address override is permitted only with the local or test profile."
            }
        }
    }

    private companion object {
        const val DATABASE_RETRY_INTERVAL_MS = 1_000L
    }
}

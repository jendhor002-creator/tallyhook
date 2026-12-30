// This file leases due deliveries into RabbitMQ and performs bounded HTTPS sends in workers.
package io.tallyhook.webhooks

import com.fasterxml.jackson.core.JsonProcessingException
import com.fasterxml.jackson.databind.ObjectMapper
import org.slf4j.LoggerFactory
import org.springframework.amqp.AmqpException
import org.springframework.amqp.rabbit.annotation.RabbitListener
import org.springframework.amqp.rabbit.core.RabbitTemplate
import org.springframework.scheduling.annotation.Scheduled
import org.springframework.stereotype.Component
import java.io.BufferedReader
import java.io.IOException
import java.io.InputStreamReader
import java.io.OutputStream
import java.net.InetSocketAddress
import java.net.Socket
import java.nio.charset.StandardCharsets
import java.security.GeneralSecurityException
import javax.net.ssl.SNIHostName
import javax.net.ssl.SSLSocket
import javax.net.ssl.SSLSocketFactory

@Component
@Suppress("LongParameterList")
class WebhookDispatcher(
    private val store: WebhookStore,
    private val rabbitTemplate: RabbitTemplate,
    private val properties: WebhookProperties,
    private val objectMapper: ObjectMapper,
    private val metrics: WebhookMetrics,
    private val crypto: WebhookCrypto,
    private val urlPolicy: WebhookUrlPolicy,
) {
    @Scheduled(fixedDelayString = "\${tallyhook.webhooks.poll-interval:500ms}")
    fun dispatchDue() {
        if (!properties.enabled) return
        val deliveries = store.claimDueBatch(properties.batchSize, properties.maxAttempts, properties.claimLease)
        deliveries.forEach { delivery ->
            try {
                val message = WebhookDeliveryMessage(delivery.id, delivery.leaseToken)
                rabbitTemplate.convertAndSend(properties.queue, objectMapper.writeValueAsString(message))
                metrics.deliveriesEnqueued.increment()
            } catch (exception: AmqpException) {
                metrics.enqueueFailures.increment()
                logger.warn(
                    "Could not enqueue webhook delivery {}; it will be reclaimed after its lease.",
                    delivery.id,
                    exception,
                )
            } catch (exception: JsonProcessingException) {
                throw IllegalStateException("Could not serialize webhook delivery ${delivery.id}.", exception)
            }
        }
    }

    @RabbitListener(
        queues = ["\${tallyhook.webhooks.queue:tallyhook.webhooks.deliveries}"],
        concurrency = "\${tallyhook.webhooks.listener-concurrency:4}",
        autoStartup = "\${tallyhook.webhooks.enabled:true}",
    )
    @Suppress("CyclomaticComplexMethod")
    fun deliver(serialized: String) {
        val message =
            try {
                objectMapper.readValue(serialized, WebhookDeliveryMessage::class.java)
            } catch (exception: JsonProcessingException) {
                throw IllegalArgumentException("Invalid webhook queue message.", exception)
            }
        val attempt = store.startAttempt(message) ?: return
        metrics.attempts.increment()
        var responseStatus: Int? = null
        var error: String? = null
        try {
            responseStatus = send(attempt.endpoint.url, attempt.endpoint, attempt.eventId, attempt.body)
            if (responseStatus !in SUCCESS_STATUS_MIN..SUCCESS_STATUS_MAX) {
                error = "Endpoint returned HTTP $responseStatus."
            }
        } catch (exception: IOException) {
            error = exception.message ?: exception.javaClass.simpleName
        } catch (exception: GeneralSecurityException) {
            error = exception.message ?: exception.javaClass.simpleName
        } catch (exception: IllegalArgumentException) {
            error = exception.message ?: exception.javaClass.simpleName
        } catch (exception: IllegalStateException) {
            error = exception.message ?: exception.javaClass.simpleName
        }
        val outcome =
            WebhookAttemptOutcome(
                responseStatus = responseStatus,
                error = error,
                delay = backoff.afterFailure(attempt.number),
                maxAttempts = properties.maxAttempts,
            )
        val completed = store.completeAttempt(message, attempt.number, outcome)
        if (!completed) return
        if (error == null) {
            metrics.delivered.increment()
        } else {
            metrics.failures.increment()
            if (attempt.number >= properties.maxAttempts) metrics.dead.increment()
            logger.warn("Webhook delivery {} attempt {} failed: {}", message.deliveryId, attempt.number, error)
        }
    }

    private fun send(
        url: String,
        endpoint: StoredWebhookEndpoint,
        eventId: java.util.UUID,
        body: String,
    ): Int {
        val uri = urlPolicy.validate(url)
        val hostName = requireNotNull(uri.host) { "Webhook destination must have a host." }
        val addresses = urlPolicy.resolveAndValidate(hostName)
        val port = if (uri.port == -1) HTTPS_PORT else uri.port
        val host = hostName.removePrefix("[").removeSuffix("]")
        Socket().use { rawSocket ->
            rawSocket.connect(
                InetSocketAddress(addresses.first(), port),
                properties.connectTimeout.toMillis().toInt(),
            )
            rawSocket.soTimeout = properties.readTimeout.toMillis().toInt()
            val sslSocket =
                (SSLSocketFactory.getDefault() as SSLSocketFactory)
                    .createSocket(rawSocket, host, port, true) as SSLSocket
            sslSocket.use { socket ->
                socket.soTimeout = properties.readTimeout.toMillis().toInt()
                val sslParameters = socket.sslParameters
                sslParameters.endpointIdentificationAlgorithm = "HTTPS"
                if (!host.contains(':') && host.any { it.isLetter() }) {
                    sslParameters.serverNames = listOf(SNIHostName(host))
                }
                socket.sslParameters = sslParameters
                socket.startHandshake()
                val rawBytes = body.toByteArray(StandardCharsets.UTF_8)
                val timestamp =
                    java.time.Instant
                        .now()
                        .epochSecond
                val secret = crypto.decrypt(endpoint.encryptedSecret)
                val signature = crypto.signature(secret, timestamp, rawBytes)
                val target = (uri.rawPath.ifEmpty { "/" }) + uri.rawQuery?.let { "?$it" }.orEmpty()
                val displayHost = if (host.contains(':')) "[$host]" else host
                val hostHeader = if (port == HTTPS_PORT) displayHost else "$displayHost:$port"
                val headers =
                    buildString {
                        append("POST $target HTTP/1.1\r\n")
                        append("Host: $hostHeader\r\n")
                        append("Content-Type: application/json\r\n")
                        append("Content-Length: ${rawBytes.size}\r\n")
                        append("Connection: close\r\n")
                        append("X-Tallyhook-Event-Id: $eventId\r\n")
                        append("X-Tallyhook-Timestamp: $timestamp\r\n")
                        append("X-Tallyhook-Signature: t=$timestamp,v1=$signature\r\n\r\n")
                    }.toByteArray(StandardCharsets.UTF_8)
                val output: OutputStream = socket.outputStream
                output.write(headers)
                output.write(rawBytes)
                output.flush()
                val statusLine =
                    BufferedReader(InputStreamReader(socket.inputStream, StandardCharsets.US_ASCII))
                        .readLine()
                return statusLine?.split(' ')?.getOrNull(1)?.toIntOrNull()
                    ?: throw IOException("Webhook endpoint returned an invalid HTTP status line.")
            }
        }
    }

    private val backoff by lazy {
        WebhookBackoff(properties.baseBackoff, properties.maxBackoff, properties.backoffJitter)
    }

    private companion object {
        const val SUCCESS_STATUS_MIN = 200
        const val SUCCESS_STATUS_MAX = 299
        const val HTTPS_PORT = 443
        val logger = LoggerFactory.getLogger(WebhookDispatcher::class.java)
    }
}

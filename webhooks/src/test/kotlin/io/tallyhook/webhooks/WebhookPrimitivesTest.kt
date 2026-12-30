// This test verifies webhook backoff, encrypted-secret storage, HMAC signatures, and URL restrictions.
package io.tallyhook.webhooks

import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertNotEquals
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import java.time.Duration
import java.util.Base64

class WebhookPrimitivesTest {
    @Test
    fun `backoff grows exponentially and applies a maximum`() {
        val backoff = WebhookBackoff(Duration.ofSeconds(1), Duration.ofSeconds(10), 0.0) { 0.5 }

        assertEquals(Duration.ofSeconds(1), backoff.afterFailure(1))
        assertEquals(Duration.ofSeconds(8), backoff.afterFailure(4))
        assertEquals(Duration.ofSeconds(10), backoff.afterFailure(5))
    }

    @Test
    fun `encryption uses fresh nonces and round trips secrets`() {
        val crypto = crypto()
        val secret = crypto.newSecret()

        val first = crypto.encrypt(secret)
        val second = crypto.encrypt(secret)

        assertNotEquals(first, second)
        assertEquals(secret, crypto.decrypt(first))
        assertEquals(43, secret.length)
    }

    @Test
    fun `signature covers the timestamp and exact raw body`() {
        val signature = crypto().signature("secret", 1, """{"x":1}""".toByteArray())

        assertEquals("84c3c2a09a161f09c8532e3a984210f2a811510d5fc9de8981533915bcfb7831", signature)
    }

    @Test
    fun `URL policy requires HTTPS and rejects local and private destinations`() {
        val policy = WebhookUrlPolicy(WebhookProperties())

        assertThrows(IllegalArgumentException::class.java) { policy.validate("http://example.org/hook") }
        assertThrows(IllegalArgumentException::class.java) { policy.validate("https://127.0.0.1/hook") }
        assertThrows(IllegalArgumentException::class.java) { policy.validate("https://localhost/hook") }
        assertThrows(IllegalArgumentException::class.java) { policy.validate("https://[::1]/hook") }
    }

    @Test
    fun `private address override permits loopback for local tests`() {
        val policy = WebhookUrlPolicy(WebhookProperties(allowPrivateAddresses = true))

        assertTrue(policy.validate("https://127.0.0.1/hook").host.contains("127.0.0.1"))
    }

    private fun crypto(): WebhookCrypto =
        WebhookCrypto(
            WebhookProperties(
                encryptionKey = Base64.getEncoder().encodeToString(ByteArray(32) { it.toByte() }),
            ),
        )
}

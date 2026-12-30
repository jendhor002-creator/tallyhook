// This file encrypts endpoint secrets at rest and signs raw delivery bodies.
package io.tallyhook.webhooks

import org.springframework.stereotype.Component
import java.nio.ByteBuffer
import java.nio.charset.StandardCharsets
import java.security.SecureRandom
import java.util.Base64
import javax.crypto.Cipher
import javax.crypto.Mac
import javax.crypto.spec.GCMParameterSpec
import javax.crypto.spec.SecretKeySpec

@Component
@Suppress("MagicNumber")
class WebhookCrypto(
    private val properties: WebhookProperties,
) {
    fun newSecret(): String {
        val bytes = ByteArray(32)
        SecureRandom().nextBytes(bytes)
        return Base64.getUrlEncoder().withoutPadding().encodeToString(bytes)
    }

    fun encrypt(secret: String): String {
        val nonce = ByteArray(NONCE_LENGTH)
        SecureRandom().nextBytes(nonce)
        val cipher = Cipher.getInstance("AES/GCM/NoPadding")
        cipher.init(Cipher.ENCRYPT_MODE, key(), GCMParameterSpec(TAG_BITS, nonce))
        val encrypted = cipher.doFinal(secret.toByteArray(StandardCharsets.UTF_8))
        return Base64
            .getEncoder()
            .encodeToString(
                ByteBuffer
                    .allocate(nonce.size + encrypted.size)
                    .put(nonce)
                    .put(encrypted)
                    .array(),
            )
    }

    fun decrypt(encryptedSecret: String): String {
        val payload = Base64.getDecoder().decode(encryptedSecret)
        require(payload.size > NONCE_LENGTH) { "Encrypted webhook secret is malformed." }
        val buffer = ByteBuffer.wrap(payload)
        val nonce = ByteArray(NONCE_LENGTH).also(buffer::get)
        val ciphertext = ByteArray(buffer.remaining()).also(buffer::get)
        val cipher = Cipher.getInstance("AES/GCM/NoPadding")
        cipher.init(Cipher.DECRYPT_MODE, key(), GCMParameterSpec(TAG_BITS, nonce))
        return String(cipher.doFinal(ciphertext), StandardCharsets.UTF_8)
    }

    fun signature(
        secret: String,
        timestamp: Long,
        rawBody: ByteArray,
    ): String {
        val mac = Mac.getInstance("HmacSHA256")
        mac.init(SecretKeySpec(secret.toByteArray(StandardCharsets.UTF_8), "HmacSHA256"))
        mac.update("$timestamp.".toByteArray(StandardCharsets.UTF_8))
        return mac.doFinal(rawBody).joinToString("") { "%02x".format(it) }
    }

    private fun key(): SecretKeySpec {
        val decoded =
            try {
                Base64.getDecoder().decode(properties.encryptionKey)
            } catch (exception: IllegalArgumentException) {
                throw IllegalStateException(
                    "TALLYHOOK_WEBHOOK_ENCRYPTION_KEY must be base64-encoded 32-byte key material.",
                    exception,
                )
            }
        require(decoded.size == KEY_LENGTH) {
            "TALLYHOOK_WEBHOOK_ENCRYPTION_KEY must decode to exactly 32 bytes."
        }
        return SecretKeySpec(decoded, "AES")
    }

    private companion object {
        const val KEY_LENGTH = 32
        const val NONCE_LENGTH = 12
        const val TAG_BITS = 128
    }
}

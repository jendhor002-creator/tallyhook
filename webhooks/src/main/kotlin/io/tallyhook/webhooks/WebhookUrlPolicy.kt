// This file restricts endpoints to public HTTPS addresses and blocks unsafe network ranges.
package io.tallyhook.webhooks

import org.springframework.stereotype.Component
import java.net.Inet4Address
import java.net.Inet6Address
import java.net.InetAddress
import java.net.URI
import java.net.URISyntaxException
import java.net.UnknownHostException

@Component
@Suppress("MagicNumber")
class WebhookUrlPolicy(
    private val properties: WebhookProperties,
) {
    fun validate(value: String): URI {
        val uri =
            try {
                URI(value)
            } catch (exception: URISyntaxException) {
                throw IllegalArgumentException("Webhook URL must be a valid HTTPS URL.", exception)
            }
        require(uri.scheme.equals("https", ignoreCase = true)) { "Webhook URL must use HTTPS." }
        require(uri.host != null && uri.userInfo == null && uri.fragment == null) {
            "Webhook URL must have a host and cannot include credentials or a fragment."
        }
        require(uri.port == -1 || uri.port in 1..65535) { "Webhook URL port is invalid." }
        validateAddresses(resolve(normalizeHost(uri.host)))
        return uri
    }

    fun resolveAndValidate(host: String): List<InetAddress> {
        val addresses =
            try {
                resolve(host)
            } catch (exception: UnknownHostException) {
                throw IllegalArgumentException("Webhook host could not be resolved.", exception)
            }
        validateAddresses(addresses)
        return addresses
    }

    private fun resolve(host: String): List<InetAddress> = InetAddress.getAllByName(normalizeHost(host)).toList()

    private fun normalizeHost(host: String): String = host.removePrefix("[").removeSuffix("]")

    private fun validateAddresses(addresses: List<InetAddress>) {
        require(addresses.isNotEmpty()) { "Webhook host resolved to no addresses." }
        if (properties.allowPrivateAddresses) {
            return
        }
        require(addresses.none(::isBlocked)) { "Webhook URL resolves to a private, loopback, or reserved address." }
    }

    private fun isBlocked(address: InetAddress): Boolean =
        hasNonPublicFlags(address) ||
            when (address) {
                is Inet4Address -> isBlockedIpv4(address.address)
                is Inet6Address -> isBlockedIpv6(address.address)
                else -> true
            }

    @Suppress("ComplexCondition")
    private fun hasNonPublicFlags(address: InetAddress): Boolean =
        address.isAnyLocalAddress ||
            address.isLoopbackAddress ||
            address.isLinkLocalAddress ||
            address.isSiteLocalAddress ||
            address.isMulticastAddress

    private fun isBlockedIpv4(address: ByteArray): Boolean =
        blockedIpv4Prefixes.any { prefix -> matchesPrefix(address, prefix.network, prefix.length) }

    private fun isBlockedIpv6(address: ByteArray): Boolean {
        val globalUnicast = (address[0].toInt() and 0xe0) == 0x20
        val nonPublicPrefix =
            matchesPrefix(address, byteArrayOf(0x20, 0x01, 0x0d, 0xb8.toByte()), 32) ||
                matchesPrefix(address, byteArrayOf(0x20, 0x01, 0x00), 23) ||
                matchesPrefix(address, byteArrayOf(0x20, 0x02), 16)
        return !globalUnicast || nonPublicPrefix
    }

    private fun matchesPrefix(
        address: ByteArray,
        network: ByteArray,
        prefixLength: Int,
    ): Boolean {
        val completeBytes = prefixLength / BITS_PER_BYTE
        val fullBytesMatch = (0 until completeBytes).all { address[it] == network[it] }
        val remainingBits = prefixLength % BITS_PER_BYTE
        val partialByteMatches =
            remainingBits == 0 ||
                run {
                    val mask = (0xff shl (BITS_PER_BYTE - remainingBits)).toByte()
                    (address[completeBytes].toInt() and mask.toInt()) ==
                        (network[completeBytes].toInt() and mask.toInt())
                }
        return fullBytesMatch && partialByteMatches
    }

    private data class NetworkPrefix(
        val network: ByteArray,
        val length: Int,
    )

    private companion object {
        const val BITS_PER_BYTE = 8
        val blockedIpv4Prefixes =
            listOf(
                NetworkPrefix(byteArrayOf(0, 0, 0, 0), 8),
                NetworkPrefix(byteArrayOf(10, 0, 0, 0), 8),
                NetworkPrefix(byteArrayOf(100, 64, 0, 0), 10),
                NetworkPrefix(byteArrayOf(127, 0, 0, 0), 8),
                NetworkPrefix(byteArrayOf(169.toByte(), 254.toByte(), 0, 0), 16),
                NetworkPrefix(byteArrayOf(172.toByte(), 16, 0, 0), 12),
                NetworkPrefix(byteArrayOf(192.toByte(), 0, 0, 0), 24),
                NetworkPrefix(byteArrayOf(192.toByte(), 0, 2, 0), 24),
                NetworkPrefix(byteArrayOf(192.toByte(), 88.toByte(), 99, 0), 24),
                NetworkPrefix(byteArrayOf(192.toByte(), 168.toByte(), 0, 0), 16),
                NetworkPrefix(byteArrayOf(198.toByte(), 18, 0, 0), 15),
                NetworkPrefix(byteArrayOf(198.toByte(), 51, 100, 0), 24),
                NetworkPrefix(byteArrayOf(203.toByte(), 0, 113, 0), 24),
                NetworkPrefix(byteArrayOf(224.toByte(), 0, 0, 0), 4),
                NetworkPrefix(byteArrayOf(240.toByte(), 0, 0, 0), 4),
            )
    }
}

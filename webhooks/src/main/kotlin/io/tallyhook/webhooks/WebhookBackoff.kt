// This file calculates capped exponential retry delays with bounded random jitter.
package io.tallyhook.webhooks

import java.time.Duration
import kotlin.math.min
import kotlin.random.Random

@Suppress("MagicNumber")
class WebhookBackoff(
    private val base: Duration,
    private val maximum: Duration,
    private val jitter: Double,
    private val random: () -> Double = { Random.nextDouble() },
) {
    init {
        require(!base.isNegative && !maximum.isNegative)
        require(jitter in 0.0..1.0)
    }

    fun afterFailure(attempt: Int): Duration {
        require(attempt > 0)
        val exponent = (attempt - 1).coerceAtMost(62)
        val unbounded =
            try {
                Math.multiplyExact(base.toNanos(), 1L shl exponent)
            } catch (_: ArithmeticException) {
                Long.MAX_VALUE
            }
        val capped = min(unbounded, maximum.toNanos())
        val factor = 1.0 - jitter + 2.0 * jitter * random()
        return Duration.ofNanos(min((capped * factor).toLong().coerceAtLeast(0), maximum.toNanos()))
    }
}

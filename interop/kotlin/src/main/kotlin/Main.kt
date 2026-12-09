package church.interop

import com.sorinirmies.arrow.resiliencekit.CircuitBreakerConfig
import com.sorinirmies.arrow.resiliencekit.DistributedCircuitBreaker
import com.sorinirmies.arrow.resiliencekit.DistributedRateLimiter
import com.sorinirmies.arrow.resiliencekit.redis.RedisSharedStateStore
import io.lettuce.core.RedisClient
import kotlinx.coroutines.runBlocking
import kotlin.system.exitProcess
import kotlin.time.Duration.Companion.seconds

/**
 * Commands (the Rust example `interop` takes the same ones and prints the same words):
 *   rl-acquire <key> <max> <times>      try to take <times> requests from a 60 s budget of <max>; prints true/false, comma separated
 *   breaker-fail <key> <threshold> <n>  make <n> calls that fail through a breaker (threshold failures open it, 60 s reset); prints nothing
 *   breaker-state <key>                 prints Closed, Open or HalfOpen
 * The Redis address is in CHURCH_REDIS_URL. The default key prefix is used, like the Rust store's default.
 */
fun main(args: Array<String>) = runBlocking {
    val url = System.getenv("CHURCH_REDIS_URL") ?: error("CHURCH_REDIS_URL is not set")
    val client = RedisClient.create(url)
    val connection = client.connect()
    val store = RedisSharedStateStore(connection.async())
    try {
        when (args.getOrNull(0)) {
            "rl-acquire" -> {
                val limiter = DistributedRateLimiter(store, args[1], args[2].toInt(), 60.seconds)
                println((1..args[3].toInt()).map { limiter.tryAcquire() }.joinToString(","))
            }
            "breaker-fail" -> {
                val breaker = DistributedCircuitBreaker(store, args[1], CircuitBreakerConfig(failureThreshold = args[2].toInt(), resetTimeout = 60.seconds))
                repeat(args[3].toInt()) {
                    try {
                        breaker.execute<Unit> { error("boom") }
                    } catch (_: Exception) {
                    }
                }
            }
            "breaker-state" -> {
                val breaker = DistributedCircuitBreaker(store, args[1], CircuitBreakerConfig(resetTimeout = 60.seconds))
                println(breaker.currentState())
            }
            else -> {
                System.err.println("unknown command: ${args.toList()}")
                exitProcess(2)
            }
        }
    } finally {
        connection.close()
        client.shutdown()
    }
}

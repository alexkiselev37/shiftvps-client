package fr.husi.shiftvps

import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.combine
import kotlinx.coroutines.flow.distinctUntilChanged
import kotlinx.coroutines.flow.collectLatest
import java.io.IOException
import javax.net.ssl.SSLException

internal data class ClientNetwork(val revision: Long = 0, val available: Boolean? = null)

private const val NETWORK_SETTLE_MS = 4_000L

/** Cancel old probes immediately. Only the latest stable network may restart health checks. */
internal suspend fun watchRecoveryNetwork(
    connected: Flow<Boolean>,
    network: Flow<ClientNetwork>,
    recover: suspend (ClientNetwork) -> Unit,
) {
    combine(connected.distinctUntilChanged(), network) { active, link ->
        link.takeIf { active && it.available != false }
    }.distinctUntilChanged().collectLatest { link ->
        if (link == null) return@collectLatest
        delay(NETWORK_SETTLE_MS)
        recover(link)
    }
}

internal fun transientFeedFailure(error: Exception): Boolean = when (error) {
    is ClientApiException -> error.status in setOf(408, 500, 502, 503, 504)
    is SSLException -> false
    is IOException -> true
    else -> false
}

/** One bounded series per outage. A new network wakes even an exhausted series. */
internal suspend fun retryFeedWhenOnline(
    pending: Flow<Boolean>,
    network: Flow<ClientNetwork>,
    refresh: suspend () -> Unit,
) {
    combine(pending, network) { failed, link ->
        link.takeIf { failed && it.available != false }
    }.distinctUntilChanged().collectLatest { link ->
        if (link == null) return@collectLatest
        for (pause in listOf(5_000L, 25_000L, 90_000L)) {
            delay(pause)
            refresh()
        }
    }
}

internal fun nextHealthCheckMillis(failures: Int): Long = when (failures) {
    0 -> 30_000L
    1 -> 10_000L
    2 -> 20_000L
    3 -> 40_000L
    else -> 60_000L
}

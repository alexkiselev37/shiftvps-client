package fr.husi.shiftvps

import fr.husi.bg.ServiceState
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.collectLatest
import kotlinx.coroutines.flow.combine
import kotlinx.coroutines.flow.distinctUntilChanged
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.withTimeoutOrNull
import kotlinx.coroutines.yield
import java.io.IOException
import javax.net.ssl.SSLException
import kotlin.time.TimeMark
import kotlin.time.TimeSource

internal data class ClientNetwork(val revision: Long = 0, val available: Boolean? = null)

private const val NETWORK_SETTLE_MS = 4_000L
private const val HANDOVER_SURVEY_DELAY_MS = 6_000L
private const val HANDOVER_SURVEY_GAP_MS = 60_000L
private const val HANDOVER_SURVEY_LIMIT_MS = 12_000L
private val FEED_RETRY_WINDOWS_MS = listOf(NETWORK_SETTLE_MS..5_000L, 20_000L..25_000L, 72_000L..90_000L)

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

/** A feed rotation can coincide with a handover. Only retry work invalidated by a new link. */
internal suspend fun reconcileOnStableLink(
    network: StateFlow<ClientNetwork>,
    attempt: suspend (ClientNetwork) -> Boolean,
) {
    val initial = network.value
    while (true) {
        val link = network.first { it.available != false }
        if (link != initial) delay(NETWORK_SETTLE_MS)
        if (link != network.value) continue
        if (attempt(link) || link == network.value) return
    }
}

private fun ShiftVpsUiState.readyForHandoverSurvey(): Boolean =
    signedIn && accessState == ShiftVpsAccessState.Active && servers.isNotEmpty() &&
        !networkUnavailable && !loading && !refreshing && !probing && !speedChecking && preparingServerId == null &&
        when (serviceState) {
            ServiceState.Idle, ServiceState.Stopped -> true
            ServiceState.Connected -> connectionHealth == ShiftVpsConnectionHealth.Verified
            ServiceState.Connecting, ServiceState.Stopping -> false
        }

/** Re-measure once after a physical handover. Let feed retries and the active path check run first. */
internal suspend fun watchHandoverSurveys(
    network: StateFlow<ClientNetwork>,
    state: StateFlow<ShiftVpsUiState>,
    needsSurvey: () -> Boolean,
    clock: TimeSource = TimeSource.Monotonic,
    survey: suspend () -> Unit,
) {
    var previous: ClientNetwork? = null
    var lastSurvey: TimeMark? = null
    network.collectLatest { link ->
        val handover = previous?.available != null && link.available == true
        previous = link
        if (link.available == null) lastSurvey = null
        if (!handover) return@collectLatest
        val cooldown = lastSurvey?.let { HANDOVER_SURVEY_GAP_MS - it.elapsedNow().inWholeMilliseconds } ?: 0L
        delay(maxOf(HANDOVER_SURVEY_DELAY_MS, cooldown))
        // A stalled tunnel waits for a state change without polling or starting standalone probes.
        state.first { !it.signedIn || it.accessState == ShiftVpsAccessState.Inactive || it.readyForHandoverSurvey() }
        yield() // A just-completed refresh may start its own survey on this dispatcher.
        if (network.value != link || !state.value.readyForHandoverSurvey() || !needsSurvey()) return@collectLatest
        lastSurvey = clock.markNow()
        withTimeoutOrNull(HANDOVER_SURVEY_LIMIT_MS) { survey() }
    }
}

internal fun transientFeedFailure(error: Exception): Boolean = when (error) {
    is ClientApiException -> error.status in setOf(408, 500, 502, 503, 504)
    is SSLException -> false
    is IOException -> true
    else -> false
}

/** Spread a carrier-wide recovery across the final fifth of each pause, without delaying the last retry. */
internal suspend fun retryFeedWhenOnline(
    pending: StateFlow<Boolean>,
    network: StateFlow<ClientNetwork>,
    chooseDelay: (LongRange) -> Long = { it.random() },
    refresh: suspend () -> Unit,
) {
    combine(pending, network) { failed, link ->
        link.takeIf { failed && it.available != false }
    }.distinctUntilChanged().collectLatest { link ->
        if (link == null) return@collectLatest
        for (window in FEED_RETRY_WINDOWS_MS) {
            delay(chooseDelay(window))
            // A timer may resume before collectLatest sees a simultaneous handover or successful sync.
            if (!pending.value || network.value != link) return@collectLatest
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
